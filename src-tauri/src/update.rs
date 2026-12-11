//! Actualizador atómico y seguro.
//!
//! Flujo: manifiesto → descarga → **SHA-256 verificado antes de extraer** → extracción sin
//! *zip-slip* a un directorio de staging → swap de archivos. Si un archivo destino está bloqueado
//! en Windows (por ejemplo un `.exe` en ejecución) se escribe `<archivo>.pending` y el swap se
//! reintenta en el siguiente arranque. Tras completar el swap se ejecuta un *healthcheck*; si
//! falla, se restauran las copias de seguridad y se elimina lo instalado.

use crate::clock;
use crate::error::{AppError, Result};
use crate::hash::{is_sha256_hex, sha256_hex};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{Cursor, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use zip::ZipArchive;

/// Tamaño máximo del paquete descargado (256 MiB).
pub const MAX_PACKAGE_BYTES: u64 = 256 * 1024 * 1024;
/// Tamaño máximo de un archivo extraído (128 MiB).
pub const MAX_FILE_BYTES: u64 = 128 * 1024 * 1024;
/// Tamaño máximo total extraído (512 MiB).
pub const MAX_EXTRACTED_BYTES: u64 = 512 * 1024 * 1024;
/// Número máximo de entradas del paquete.
pub const MAX_ENTRIES: usize = 10_000;
/// Directorio de trabajo interno del actualizador (nunca forma parte del paquete).
pub const WORK_DIR: &str = ".syncshell";

/// Manifiesto publicado junto al paquete.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateManifest {
    pub version: String,
    pub url: String,
    pub sha256: String,
    #[serde(default)]
    pub size: Option<u64>,
    #[serde(default = "default_entry")]
    pub entry: String,
    #[serde(default)]
    pub notes: Option<String>,
    #[serde(default)]
    pub published_at: Option<String>,
}

fn default_entry() -> String {
    if cfg!(windows) {
        "syncshell.exe".to_owned()
    } else {
        "syncshell".to_owned()
    }
}

impl UpdateManifest {
    /// Valida campos y normaliza el SHA-256 a minúsculas.
    pub fn validate(mut self) -> Result<Self> {
        semver::Version::parse(&self.version)
            .map_err(|error| AppError::Package(format!("versión inválida: {error}")))?;
        if !is_sha256_hex(&self.sha256) {
            return Err(AppError::Package(
                "sha256 debe ser hexadecimal de 64 caracteres".to_owned(),
            ));
        }
        self.sha256 = self.sha256.to_ascii_lowercase();
        if !(self.url.starts_with("http://") || self.url.starts_with("https://")) {
            return Err(AppError::Package(
                "la URL del paquete debe usar http o https".to_owned(),
            ));
        }
        if let Some(size) = self.size {
            if size == 0 || size > MAX_PACKAGE_BYTES {
                return Err(AppError::Package(format!(
                    "tamaño de paquete fuera de rango: {size}"
                )));
            }
        }
        safe_relative_path(&self.entry)?;
        Ok(self)
    }
}

/// Opciones de instalación. El healthcheck es inyectable para poder probar el rollback.
pub struct InstallOptions {
    pub healthcheck: HealthCheck,
}

/// Verificación arbitraria invocable desde el healthcheck.
pub type HealthChecker = Arc<dyn Fn(&Path) -> Result<()> + Send + Sync>;

/// Estrategia de verificación posterior a la instalación.
pub enum HealthCheck {
    /// El archivo `entry` existe y no está vacío (verificación mínima del paquete).
    FilePresent { entry: String },
    /// Ejecuta un programa relativo al directorio de instalación y comprueba su salida.
    Command {
        program: String,
        args: Vec<String>,
        expected_stdout: Option<String>,
        timeout: Duration,
    },
    /// Verificación arbitraria (pruebas y extensiones).
    Custom(HealthChecker),
}

impl HealthCheck {
    pub fn file_present(entry: impl Into<String>) -> Self {
        Self::FilePresent {
            entry: entry.into(),
        }
    }
}

impl Clone for HealthCheck {
    fn clone(&self) -> Self {
        match self {
            Self::FilePresent { entry } => Self::FilePresent {
                entry: entry.clone(),
            },
            Self::Command {
                program,
                args,
                expected_stdout,
                timeout,
            } => Self::Command {
                program: program.clone(),
                args: args.clone(),
                expected_stdout: expected_stdout.clone(),
                timeout: *timeout,
            },
            Self::Custom(check) => Self::Custom(Arc::clone(check)),
        }
    }
}

/// Informe de instalación o de finalización de swaps pendientes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstallReport {
    pub version: String,
    pub installed: Vec<String>,
    pub pending: Vec<String>,
    /// `true` si el healthcheck se aplazó porque quedan swaps pendientes.
    pub deferred: bool,
    /// `true` si el healthcheck se ejecutó y pasó.
    pub healthcheck_passed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PendingJournal {
    version: String,
    previous_version: Option<String>,
    /// Archivos cuyo destino ya contiene la versión nueva.
    replaced: Vec<String>,
    /// Archivos con copia `<destino>.pending` pendientes de swap.
    pending: Vec<String>,
    entry: String,
    created_at: i64,
}

enum SwapOutcome {
    Replaced,
    Pending,
}

/// Valida una ruta extraída del zip. Rechaza rutas absolutas, unidades de Windows, barras
/// invertidas, componentes `.`/`..`, nombres vacíos y el directorio de trabajo interno.
pub fn safe_relative_path(name: &str) -> Result<PathBuf> {
    if name.is_empty() {
        return Err(AppError::Package("entrada zip con nombre vacío".to_owned()));
    }
    if name.contains('\0') || name.chars().any(char::is_control) {
        return Err(AppError::Package(format!(
            "nombre zip con caracteres de control: {name:?}"
        )));
    }
    if name.contains('\\') {
        return Err(AppError::Package(format!(
            "nombre zip con barra invertida: {name:?}"
        )));
    }
    if name.starts_with('/') {
        return Err(AppError::Package(format!(
            "ruta absoluta en el zip: {name:?}"
        )));
    }
    let bytes = name.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return Err(AppError::Package(format!(
            "unidad de Windows en el zip: {name:?}"
        )));
    }

    let trimmed = name.strip_suffix('/').unwrap_or(name);
    if trimmed.is_empty() {
        return Err(AppError::Package(format!("ruta vacía en el zip: {name:?}")));
    }
    let mut relative = PathBuf::new();
    for component in trimmed.split('/') {
        if component.is_empty() || component == "." || component == ".." {
            return Err(AppError::Package(format!(
                "componente de ruta insegura en el zip: {name:?}"
            )));
        }
        if component.contains(':') {
            return Err(AppError::Package(format!(
                "dos puntos en el nombre de archivo: {name:?}"
            )));
        }
        if component.len() > 255 {
            return Err(AppError::Package(format!(
                "nombre de archivo demasiado largo: {name:?}"
            )));
        }
        relative.push(component);
    }
    if relative.iter().next() == Some(std::ffi::OsStr::new(WORK_DIR)) {
        return Err(AppError::Package(format!(
            "el paquete intenta escribir en {WORK_DIR}: {name:?}"
        )));
    }
    Ok(relative)
}

/// SHA-256 de `bytes` comparado con el valor esperado (en cualquier caso).
pub fn verify_sha256(bytes: &[u8], expected: &str) -> Result<()> {
    let actual = sha256_hex(bytes);
    if actual.eq_ignore_ascii_case(expected.trim()) {
        Ok(())
    } else {
        Err(AppError::Integrity(format!(
            "SHA-256 esperado {expected}, obtenido {actual}"
        )))
    }
}

/// Compara versiones semánticas.
pub fn is_newer(manifest: &UpdateManifest, current_version: &str) -> Result<bool> {
    let candidate = semver::Version::parse(&manifest.version)
        .map_err(|error| AppError::Package(format!("versión de manifiesto inválida: {error}")))?;
    let current = semver::Version::parse(current_version)
        .map_err(|error| AppError::Invalid(format!("versión local inválida: {error}")))?;
    Ok(candidate > current)
}

/// Descarga el manifiesto (máximo 1 MiB) y lo valida.
pub fn fetch_manifest(url: &str) -> Result<UpdateManifest> {
    let bytes = http_get(url, 1024 * 1024)?;
    parse_manifest(&bytes)
}

/// Consulta si hay una versión más nueva que `current_version`.
pub fn check_update(manifest_url: &str, current_version: &str) -> Result<Option<UpdateManifest>> {
    let manifest = fetch_manifest(manifest_url)?;
    Ok(if is_newer(&manifest, current_version)? {
        Some(manifest)
    } else {
        None
    })
}

/// Parsea y valida un manifiesto en memoria.
pub fn parse_manifest(bytes: &[u8]) -> Result<UpdateManifest> {
    let manifest: UpdateManifest = serde_json::from_slice(bytes)?;
    manifest.validate()
}

/// Descarga el paquete respetando el límite de tamaño.
pub fn download_package(url: &str, expected_size: Option<u64>) -> Result<Vec<u8>> {
    let limit = match expected_size {
        Some(size) if size > MAX_PACKAGE_BYTES => {
            return Err(AppError::Package(format!(
                "tamaño anunciado demasiado grande: {size}"
            )))
        }
        Some(size) => size.max(1),
        None => MAX_PACKAGE_BYTES,
    };
    let bytes = http_get(url, limit)?;
    if let Some(size) = expected_size {
        if bytes.len() as u64 != size {
            return Err(AppError::Package(format!(
                "tamaño descargado {} distinto del anunciado {size}",
                bytes.len()
            )));
        }
    }
    Ok(bytes)
}

fn http_get(url: &str, limit: u64) -> Result<Vec<u8>> {
    let client = reqwest::blocking::Client::builder()
        .user_agent(concat!("SyncShell/", env!("CARGO_PKG_VERSION")))
        .timeout(Duration::from_secs(60))
        .build()?;
    let mut response = client.get(url).send()?;
    if !response.status().is_success() {
        return Err(AppError::Package(format!(
            "HTTP {} al descargar {url}",
            response.status()
        )));
    }
    if let Some(length) = response.content_length() {
        if length > limit {
            return Err(AppError::Package(format!(
                "respuesta de {length} bytes supera el límite {limit}"
            )));
        }
    }
    let mut bytes = Vec::new();
    response.by_ref().take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err(AppError::Package(format!(
            "respuesta supera el límite de {limit} bytes"
        )));
    }
    Ok(bytes)
}

/// Extrae un zip a `dest` validando cada entrada. Devuelve las rutas relativas extraídas.
pub fn extract_secure(zip_bytes: &[u8], dest: &Path) -> Result<Vec<PathBuf>> {
    fs::create_dir_all(dest)?;
    let mut archive = ZipArchive::new(Cursor::new(zip_bytes))?;
    if archive.len() > MAX_ENTRIES {
        return Err(AppError::Package(format!(
            "el zip contiene {} entradas (máximo {MAX_ENTRIES})",
            archive.len()
        )));
    }

    let mut seen = HashSet::new();
    let mut files = Vec::new();
    let mut total: u64 = 0;

    for index in 0..archive.len() {
        let mut entry = archive.by_index(index)?;
        let name = entry.name()?.into_owned();
        let relative = safe_relative_path(&name)?;

        if entry.is_dir() {
            fs::create_dir_all(dest.join(relative))?;
            continue;
        }

        if let Some(mode) = entry.unix_mode() {
            if mode & 0o170000 == 0o120000 {
                return Err(AppError::Package(format!(
                    "el zip contiene un enlace simbólico: {name:?}"
                )));
            }
        }
        if !seen.insert(relative.clone()) {
            return Err(AppError::Package(format!(
                "entrada duplicada en el zip: {name:?}"
            )));
        }
        if entry.size() > MAX_FILE_BYTES {
            return Err(AppError::Package(format!(
                "archivo demasiado grande en el zip: {name:?}"
            )));
        }

        let target = dest.join(&relative);
        if !target.starts_with(dest) {
            return Err(AppError::Package(format!(
                "ruta fuera del destino: {name:?}"
            )));
        }
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&target)?;
        let written = std::io::copy(&mut entry.by_ref().take(MAX_FILE_BYTES + 1), &mut output)?;
        if written > MAX_FILE_BYTES {
            return Err(AppError::Package(format!(
                "archivo excede el límite al extraer: {name:?}"
            )));
        }
        total += written;
        if total > MAX_EXTRACTED_BYTES {
            return Err(AppError::Package(
                "el contenido extraído excede el límite total".to_owned(),
            ));
        }
        files.push(relative);
    }

    if files.is_empty() {
        return Err(AppError::Package(
            "el paquete no contiene archivos".to_owned(),
        ));
    }
    files.sort();
    Ok(files)
}

/// Instala un paquete verificado. El hash se comprueba **antes** de crear el staging o extraer.
pub fn install_package(
    install_dir: &Path,
    zip_bytes: &[u8],
    manifest: &UpdateManifest,
    options: InstallOptions,
) -> Result<InstallReport> {
    verify_sha256(zip_bytes, &manifest.sha256)?;
    if let Some(size) = manifest.size {
        if size != zip_bytes.len() as u64 {
            return Err(AppError::Package(format!(
                "tamaño del paquete {} distinto del anunciado {size}",
                zip_bytes.len()
            )));
        }
    }
    let manifest = manifest.clone().validate()?;
    fs::create_dir_all(install_dir)?;

    let staging = staging_dir(install_dir, &manifest.version);
    let _ = fs::remove_dir_all(&staging);
    fs::create_dir_all(&staging)?;

    let extracted = match extract_secure(zip_bytes, &staging) {
        Ok(files) => files,
        Err(error) => {
            let _ = fs::remove_dir_all(&staging);
            return Err(error);
        }
    };

    let previous_version = current_version(install_dir);
    let backups = backups_dir(install_dir, &manifest.version);
    let _ = fs::remove_dir_all(&backups);
    fs::create_dir_all(&backups)?;

    let mut replaced = Vec::new();
    let mut pending = Vec::new();
    let mut failure = None;
    for relative in &extracted {
        match install_one(install_dir, &staging, &backups, relative) {
            Ok(SwapOutcome::Replaced) => replaced.push(path_to_portable(relative)),
            Ok(SwapOutcome::Pending) => pending.push(path_to_portable(relative)),
            Err(error) => {
                failure = Some(error);
                break;
            }
        }
    }
    let _ = fs::remove_dir_all(&staging);
    replaced.sort();
    pending.sort();

    let journal = PendingJournal {
        version: manifest.version.clone(),
        previous_version,
        replaced: replaced.clone(),
        pending: pending.clone(),
        entry: manifest.entry.clone(),
        created_at: clock::now_millis(),
    };

    if let Some(error) = failure {
        // Un error a mitad del swap no debe dejar una instalación mezclada.
        rollback(install_dir, &journal)?;
        return Err(error);
    }

    if !pending.is_empty() {
        write_journal(install_dir, &journal)?;
        return Ok(InstallReport {
            version: manifest.version,
            installed: replaced,
            pending,
            deferred: true,
            healthcheck_passed: false,
        });
    }

    if let Err(error) = run_healthcheck(install_dir, &options.healthcheck) {
        rollback(install_dir, &journal)?;
        return Err(error);
    }

    write_current_version(install_dir, &manifest.version)?;
    cleanup_after_success(install_dir, &journal);
    Ok(InstallReport {
        version: manifest.version,
        installed: replaced,
        pending: Vec::new(),
        deferred: false,
        healthcheck_passed: true,
    })
}

fn install_one(
    install_dir: &Path,
    staging: &Path,
    backups: &Path,
    relative: &Path,
) -> Result<SwapOutcome> {
    let source = staging.join(relative);
    let target = install_dir.join(relative);
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut backup_ready = true;
    if target.exists() {
        let backup = backups.join(relative);
        if let Some(parent) = backup.parent() {
            fs::create_dir_all(parent)?;
        }
        if !backup.exists() && fs::copy(&target, &backup).is_err() {
            // El destino está bloqueado (típico `.exe` en ejecución en Windows): no se puede
            // leer para respaldarlo, así que se deja intacto y el swap se aplaza.
            backup_ready = false;
        }
    }
    if !backup_ready {
        fs::copy(&source, pending_path(&target))?;
        return Ok(SwapOutcome::Pending);
    }

    match fs::rename(&source, &target) {
        Ok(()) => Ok(SwapOutcome::Replaced),
        Err(_) => {
            fs::copy(&source, pending_path(&target))?;
            Ok(SwapOutcome::Pending)
        }
    }
}

/// Completa en el arranque los swaps `.pending` que quedaron de una instalación anterior.
///
/// Devuelve `None` si no hay journal pendiente. Si todavía hay archivos bloqueados, conserva el
/// journal y devuelve un informe con `deferred = true`. Al completar el último swap ejecuta el
/// healthcheck y, si falla, restaura la versión anterior.
pub fn finish_pending_swaps(
    install_dir: &Path,
    healthcheck: Option<&HealthCheck>,
) -> Result<Option<InstallReport>> {
    let Some(mut journal) = read_journal(install_dir)? else {
        return Ok(None);
    };

    let backups = backups_dir(install_dir, &journal.version);
    let mut completed = Vec::new();
    let mut remaining = Vec::new();

    for relative in &journal.pending {
        let target = install_dir.join(relative.replace('/', std::path::MAIN_SEPARATOR_STR));
        let pending_file = pending_path(&target);
        if !pending_file.exists() {
            completed.push(relative.clone());
            continue;
        }
        if target.exists() {
            let backup = backups.join(relative.replace('/', std::path::MAIN_SEPARATOR_STR));
            if !backup.exists() {
                if let Some(parent) = backup.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::copy(&target, &backup)?;
            }
        }
        match fs::rename(&pending_file, &target) {
            Ok(()) => completed.push(relative.clone()),
            Err(_) => remaining.push(relative.clone()),
        }
    }

    if !remaining.is_empty() {
        completed.sort();
        journal.replaced.extend(completed.iter().cloned());
        journal.replaced.sort();
        journal.pending = remaining.clone();
        write_journal(install_dir, &journal)?;
        return Ok(Some(InstallReport {
            version: journal.version,
            installed: completed,
            pending: remaining,
            deferred: true,
            healthcheck_passed: false,
        }));
    }

    journal.replaced.extend(completed);
    journal.replaced.sort();
    journal.replaced.dedup();
    journal.pending.clear();
    let healthcheck = match healthcheck {
        Some(healthcheck) => healthcheck.clone(),
        None => HealthCheck::file_present(journal.entry.clone()),
    };
    if let Err(error) = run_healthcheck(install_dir, &healthcheck) {
        rollback(install_dir, &journal)?;
        return Err(error);
    }

    write_current_version(install_dir, &journal.version)?;
    cleanup_after_success(install_dir, &journal);
    Ok(Some(InstallReport {
        version: journal.version,
        installed: journal.replaced,
        pending: Vec::new(),
        deferred: false,
        healthcheck_passed: true,
    }))
}

/// `true` si existe un journal de swaps pendientes.
pub fn has_pending_swaps(install_dir: &Path) -> bool {
    journal_path(install_dir).exists()
}

/// Versión instalada actualmente, si se conoce.
pub fn current_version(install_dir: &Path) -> Option<String> {
    fs::read_to_string(current_version_path(install_dir))
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn run_healthcheck(install_dir: &Path, healthcheck: &HealthCheck) -> Result<()> {
    match healthcheck {
        HealthCheck::FilePresent { entry } => {
            let relative = safe_relative_path(entry)?;
            let target = install_dir.join(relative);
            match fs::metadata(&target) {
                Ok(metadata) if metadata.is_file() && metadata.len() > 0 => Ok(()),
                Ok(_) => Err(AppError::HealthCheck(format!(
                    "{} no es un archivo válido",
                    target.display()
                ))),
                Err(error) => Err(AppError::HealthCheck(format!(
                    "no se encontró {}: {error}",
                    target.display()
                ))),
            }
        }
        HealthCheck::Command {
            program,
            args,
            expected_stdout,
            timeout,
        } => {
            let program_path = if Path::new(program).is_absolute() {
                PathBuf::from(program)
            } else {
                install_dir.join(safe_relative_path(program)?)
            };
            let mut child = Command::new(&program_path)
                .args(args)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .map_err(|error| {
                    AppError::HealthCheck(format!(
                        "no se pudo ejecutar {}: {error}",
                        program_path.display()
                    ))
                })?;
            let deadline = Instant::now() + *timeout;
            loop {
                match child.try_wait()? {
                    Some(status) => {
                        if !status.success() {
                            return Err(AppError::HealthCheck(format!(
                                "el comando terminó con {status}"
                            )));
                        }
                        break;
                    }
                    None if Instant::now() >= deadline => {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(AppError::HealthCheck(
                            "el healthcheck excedió el tiempo límite".to_owned(),
                        ));
                    }
                    None => std::thread::sleep(Duration::from_millis(25)),
                }
            }
            if let Some(expected) = expected_stdout {
                let mut stdout = String::new();
                if let Some(mut pipe) = child.stdout.take() {
                    pipe.read_to_string(&mut stdout)?;
                }
                if !stdout.contains(expected) {
                    return Err(AppError::HealthCheck(format!(
                        "la salida del healthcheck no contiene {expected:?}"
                    )));
                }
            }
            Ok(())
        }
        HealthCheck::Custom(check) => check(install_dir),
    }
}

fn rollback(install_dir: &Path, journal: &PendingJournal) -> Result<()> {
    let backups = backups_dir(install_dir, &journal.version);
    // Solo se restauran los destinos que realmente recibieron la versión nueva.
    for relative in &journal.replaced {
        let portable = relative.replace('/', std::path::MAIN_SEPARATOR_STR);
        let target = install_dir.join(&portable);
        let backup = backups.join(&portable);
        if backup.exists() {
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::copy(&backup, &target)?;
        } else if target.exists() {
            // Archivo nuevo sin versión previa: se elimina.
            fs::remove_file(&target)?;
        }
        let _ = fs::remove_file(pending_path(&target));
    }
    // Los pendientes nunca tocaron el destino: basta con descartar la copia `.pending`.
    for relative in &journal.pending {
        let portable = relative.replace('/', std::path::MAIN_SEPARATOR_STR);
        let target = install_dir.join(&portable);
        let _ = fs::remove_file(pending_path(&target));
    }
    match &journal.previous_version {
        Some(previous) if !previous.is_empty() => write_current_version(install_dir, previous)?,
        _ => {
            let _ = fs::remove_file(current_version_path(install_dir));
        }
    }
    let _ = fs::remove_file(journal_path(install_dir));
    let _ = fs::remove_dir_all(&backups);
    Ok(())
}

fn cleanup_after_success(install_dir: &Path, journal: &PendingJournal) {
    let _ = fs::remove_dir_all(backups_dir(install_dir, &journal.version));
    let _ = fs::remove_file(journal_path(install_dir));
    let _ = fs::remove_dir_all(staging_dir(install_dir, &journal.version));
}

fn read_journal(install_dir: &Path) -> Result<Option<PendingJournal>> {
    match fs::read(journal_path(install_dir)) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn write_journal(install_dir: &Path, journal: &PendingJournal) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(journal)?;
    atomic_write(&journal_path(install_dir), &bytes)
}

fn write_current_version(install_dir: &Path, version: &str) -> Result<()> {
    atomic_write(&current_version_path(install_dir), version.as_bytes())
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let temp = path.with_extension("tmp");
    {
        let mut file = File::create(&temp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    fs::rename(&temp, path)?;
    Ok(())
}

fn work_dir(install_dir: &Path) -> PathBuf {
    install_dir.join(WORK_DIR)
}

fn staging_dir(install_dir: &Path, version: &str) -> PathBuf {
    work_dir(install_dir).join("staging").join(version)
}

fn backups_dir(install_dir: &Path, version: &str) -> PathBuf {
    work_dir(install_dir).join("backups").join(version)
}

fn journal_path(install_dir: &Path) -> PathBuf {
    work_dir(install_dir).join("pending.json")
}

fn current_version_path(install_dir: &Path) -> PathBuf {
    work_dir(install_dir).join("current-version")
}

fn pending_path(target: &Path) -> PathBuf {
    let mut name = target.as_os_str().to_owned();
    name.push(".pending");
    PathBuf::from(name)
}

fn path_to_portable(path: &Path) -> String {
    path.components()
        .map(|component| component.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

#[cfg(test)]
mod tests {
    use super::{
        current_version, extract_secure, finish_pending_swaps, has_pending_swaps, install_package,
        is_newer, parse_manifest, safe_relative_path, verify_sha256, HealthCheck, InstallOptions,
        UpdateManifest,
    };
    use crate::error::AppError;
    use crate::hash::sha256_hex;
    use serde_json::json;
    use std::fs;
    use std::io::{Cursor, Write};
    use std::sync::Arc;
    use tempfile::TempDir;
    use zip::write::SimpleFileOptions;
    use zip::{CompressionMethod, ZipWriter};

    fn zip_with(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut buffer = Cursor::new(Vec::new());
        {
            let mut writer = ZipWriter::new(&mut buffer);
            let options =
                SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
            for (name, content) in entries {
                writer.start_file(*name, options).unwrap();
                writer.write_all(content).unwrap();
            }
            writer.finish().unwrap();
        }
        buffer.into_inner()
    }

    fn manifest_for(version: &str, zip: &[u8]) -> UpdateManifest {
        UpdateManifest {
            version: version.to_owned(),
            url: "https://example.invalid/package.zip".to_owned(),
            sha256: sha256_hex(zip),
            size: Some(zip.len() as u64),
            entry: "app.txt".to_owned(),
            notes: None,
            published_at: None,
        }
    }

    fn install(entries: &[(&str, &[u8])], version: &str) -> (TempDir, UpdateManifest, Vec<u8>) {
        let dir = TempDir::new().unwrap();
        let zip = zip_with(entries);
        let manifest = manifest_for(version, &zip);
        (dir, manifest, zip)
    }

    #[test]
    fn rejects_traversal_absolute_and_windows_paths() {
        for name in [
            "../evil.txt",
            "sub/../../evil.txt",
            "/etc/evil.txt",
            "C:/evil.txt",
            "C:\\evil.txt",
            "..\\evil.txt",
            "\\\\server\\share\\evil.txt",
            "a\\b.txt",
            ".syncshell/pending.json",
            "./relative.txt",
            "sub//empty.txt",
            "",
        ] {
            assert!(
                safe_relative_path(name).is_err(),
                "debió rechazarse: {name:?}"
            );
        }
        assert_eq!(
            safe_relative_path("dir/file.txt").unwrap(),
            std::path::Path::new("dir").join("file.txt")
        );
        assert_eq!(
            safe_relative_path("dir/").unwrap(),
            std::path::Path::new("dir")
        );
    }

    #[test]
    fn zip_slip_payloads_are_rejected_without_writing_outside() {
        let root = TempDir::new().unwrap();
        let dest = root.path().join("install");
        for name in [
            "../evil.txt",
            "C:\\evil.txt",
            "/absolute.txt",
            "a\\b.txt",
            "sub/../../evil.txt",
        ] {
            let zip = zip_with(&[(name, b"owned")]);
            let result = extract_secure(&zip, &dest);
            assert!(
                matches!(result, Err(AppError::Package(_))),
                "debió rechazarse {name:?}: {result:?}"
            );
            assert!(
                !root.path().join("evil.txt").exists(),
                "se escribió fuera del destino con {name:?}"
            );
            assert!(!root.path().join("absolute.txt").exists());
            let _ = fs::remove_dir_all(&dest);
        }
    }

    #[test]
    fn sha256_is_checked_before_extracting() {
        let (dir, mut manifest, zip) = install(&[("app.txt", b"v1")], "1.0.0");
        manifest.sha256 = "0".repeat(64);
        let result = install_package(
            dir.path(),
            &zip,
            &manifest,
            InstallOptions {
                healthcheck: HealthCheck::file_present("app.txt"),
            },
        );
        assert!(matches!(result, Err(AppError::Integrity(_))));
        assert!(
            !dir.path().join("app.txt").exists(),
            "no debe extraerse con hash inválido"
        );
        assert!(!dir.path().join(".syncshell").join("staging").exists());
    }

    #[test]
    fn installs_and_runs_healthcheck() {
        let (dir, manifest, zip) = install(&[("app.txt", b"v1"), ("dir/data.bin", b"x")], "1.0.0");
        let report = install_package(
            dir.path(),
            &zip,
            &manifest,
            InstallOptions {
                healthcheck: HealthCheck::file_present("app.txt"),
            },
        )
        .unwrap();
        assert!(report.healthcheck_passed);
        assert!(!report.deferred);
        assert_eq!(
            report.installed,
            vec!["app.txt".to_owned(), "dir/data.bin".to_owned()]
        );
        assert_eq!(fs::read(dir.path().join("app.txt")).unwrap(), b"v1");
        assert_eq!(fs::read(dir.path().join("dir/data.bin")).unwrap(), b"x");
        assert_eq!(current_version(dir.path()).as_deref(), Some("1.0.0"));
        assert!(!has_pending_swaps(dir.path()));
    }

    #[test]
    fn failed_healthcheck_rolls_back_to_previous_version() {
        let (dir, manifest_v1, zip_v1) = install(&[("app.txt", b"v1")], "1.0.0");
        install_package(
            dir.path(),
            &zip_v1,
            &manifest_v1,
            InstallOptions {
                healthcheck: HealthCheck::file_present("app.txt"),
            },
        )
        .unwrap();

        let zip_v2 = zip_with(&[("app.txt", b"v2")]);
        let manifest_v2 = manifest_for("2.0.0", &zip_v2);
        let result = install_package(
            dir.path(),
            &zip_v2,
            &manifest_v2,
            InstallOptions {
                healthcheck: HealthCheck::Custom(Arc::new(|_| {
                    Err(AppError::HealthCheck("roto".to_owned()))
                })),
            },
        );
        assert!(matches!(result, Err(AppError::HealthCheck(_))));
        assert_eq!(fs::read(dir.path().join("app.txt")).unwrap(), b"v1");
        assert_eq!(current_version(dir.path()).as_deref(), Some("1.0.0"));
        assert!(!has_pending_swaps(dir.path()));
    }

    #[test]
    fn mid_commit_io_error_rolls_back_replaced_files() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("a.txt"), b"v1").unwrap();
        // Un archivo normal con el mismo nombre que un directorio del paquete fuerza un error
        // de E/S a mitad del swap.
        fs::write(dir.path().join("dir"), b"soy un archivo").unwrap();

        let zip = zip_with(&[("a.txt", b"v2"), ("dir/file.txt", b"nuevo")]);
        let manifest = manifest_for("2.0.0", &zip);
        let result = install_package(
            dir.path(),
            &zip,
            &manifest,
            InstallOptions {
                healthcheck: HealthCheck::file_present("app.txt"),
            },
        );
        assert!(
            result.is_err(),
            "el paquete debe fallar al crear dir/file.txt"
        );
        assert_eq!(fs::read(dir.path().join("a.txt")).unwrap(), b"v1");
        assert!(!dir.path().join("dir/file.txt").exists());
        assert!(!has_pending_swaps(dir.path()));
        assert!(current_version(dir.path()).is_none());
    }

    #[test]
    fn failed_first_install_removes_new_files() {
        let (dir, manifest, zip) = install(&[("app.txt", b"v1")], "1.0.0");
        let result = install_package(
            dir.path(),
            &zip,
            &manifest,
            InstallOptions {
                healthcheck: HealthCheck::Custom(Arc::new(|_| {
                    Err(AppError::HealthCheck("roto".to_owned()))
                })),
            },
        );
        assert!(result.is_err());
        assert!(!dir.path().join("app.txt").exists());
        assert_eq!(current_version(dir.path()), None);
    }

    #[cfg(windows)]
    #[test]
    fn locked_binary_uses_pending_and_next_start_finishes_swap() {
        use std::os::windows::fs::OpenOptionsExt;

        let (dir, manifest_v1, zip_v1) = install(&[("app.txt", b"v1")], "1.0.0");
        install_package(
            dir.path(),
            &zip_v1,
            &manifest_v1,
            InstallOptions {
                healthcheck: HealthCheck::file_present("app.txt"),
            },
        )
        .unwrap();

        let lock = fs::OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(dir.path().join("app.txt"))
            .unwrap();

        let zip_v2 = zip_with(&[("app.txt", b"v2")]);
        let manifest_v2 = manifest_for("2.0.0", &zip_v2);
        let report = install_package(
            dir.path(),
            &zip_v2,
            &manifest_v2,
            InstallOptions {
                healthcheck: HealthCheck::file_present("app.txt"),
            },
        )
        .unwrap();
        assert!(
            report.deferred,
            "debe quedar pendiente con el archivo bloqueado"
        );
        assert_eq!(report.pending, vec!["app.txt".to_owned()]);
        assert!(has_pending_swaps(dir.path()));
        assert_eq!(fs::read(dir.path().join("app.txt.pending")).unwrap(), b"v2");

        drop(lock);
        assert_eq!(fs::read(dir.path().join("app.txt")).unwrap(), b"v1");
        let finished =
            finish_pending_swaps(dir.path(), Some(&HealthCheck::file_present("app.txt")))
                .unwrap()
                .unwrap();
        assert!(!finished.deferred);
        assert!(finished.healthcheck_passed);
        assert_eq!(fs::read(dir.path().join("app.txt")).unwrap(), b"v2");
        assert!(!dir.path().join("app.txt.pending").exists());
        assert_eq!(current_version(dir.path()).as_deref(), Some("2.0.0"));
        assert!(!has_pending_swaps(dir.path()));
    }

    #[cfg(windows)]
    #[test]
    fn pending_swap_rolls_back_when_healthcheck_fails() {
        use std::os::windows::fs::OpenOptionsExt;

        let (dir, manifest_v1, zip_v1) = install(&[("app.txt", b"v1")], "1.0.0");
        install_package(
            dir.path(),
            &zip_v1,
            &manifest_v1,
            InstallOptions {
                healthcheck: HealthCheck::file_present("app.txt"),
            },
        )
        .unwrap();

        let lock = fs::OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(dir.path().join("app.txt"))
            .unwrap();
        let zip_v2 = zip_with(&[("app.txt", b"v2")]);
        let manifest_v2 = manifest_for("2.0.0", &zip_v2);
        install_package(
            dir.path(),
            &zip_v2,
            &manifest_v2,
            InstallOptions {
                healthcheck: HealthCheck::file_present("app.txt"),
            },
        )
        .unwrap();
        drop(lock);

        let result = finish_pending_swaps(
            dir.path(),
            Some(&HealthCheck::Custom(Arc::new(|_| {
                Err(AppError::HealthCheck("falló tras swap".to_owned()))
            }))),
        );
        assert!(matches!(result, Err(AppError::HealthCheck(_))));
        assert_eq!(fs::read(dir.path().join("app.txt")).unwrap(), b"v1");
        assert_eq!(current_version(dir.path()).as_deref(), Some("1.0.0"));
        assert!(!has_pending_swaps(dir.path()));
    }

    #[test]
    fn manifest_validation_and_version_comparison() {
        let zip = zip_with(&[("app.txt", b"v1")]);
        let manifest = manifest_for("1.2.3", &zip);
        assert!(is_newer(&manifest, "1.2.2").unwrap());
        assert!(!is_newer(&manifest, "1.2.3").unwrap());
        assert!(!is_newer(&manifest, "2.0.0").unwrap());

        let parsed = parse_manifest(
            serde_json::to_string(&json!({
                "version": "1.2.3",
                "url": "https://example.invalid/p.zip",
                "sha256": manifest.sha256,
                "entry": "app.txt"
            }))
            .unwrap()
            .as_bytes(),
        )
        .unwrap();
        assert_eq!(parsed.version, "1.2.3");

        let bad = parse_manifest(br#"{"version":"nope","url":"https://x/y","sha256":"abc"}"#);
        assert!(matches!(bad, Err(AppError::Package(_))));
        let bad_scheme = parse_manifest(
            br#"{"version":"1.0.0","url":"file:///etc/passwd","sha256":"0000000000000000000000000000000000000000000000000000000000000000"}"#,
        );
        assert!(matches!(bad_scheme, Err(AppError::Package(_))));
    }

    #[test]
    fn hash_verification_is_case_insensitive() {
        let zip = zip_with(&[("app.txt", b"v1")]);
        verify_sha256(&zip, &sha256_hex(&zip).to_uppercase()).unwrap();
        assert!(matches!(
            verify_sha256(&zip, &"0".repeat(64)),
            Err(AppError::Integrity(_))
        ));
    }

    #[test]
    fn missing_journal_is_reported_as_none() {
        let dir = TempDir::new().unwrap();
        assert!(
            finish_pending_swaps(dir.path(), Some(&HealthCheck::file_present("app.txt")))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn fetches_manifest_and_package_over_http() {
        use std::io::{Read as _, Write as _};
        use std::net::TcpListener;

        let zip = zip_with(&[("app.txt", b"v9")]);
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = server.local_addr().unwrap();
        let mut manifest = manifest_for("9.0.0", &zip);
        manifest.url = format!("http://{addr}/package.zip");
        let manifest_body = serde_json::to_vec(&manifest).unwrap();
        let handle = std::thread::spawn(move || {
            for body in [manifest_body, zip] {
                let (mut socket, _) = server.accept().unwrap();
                let mut request = [0u8; 4096];
                let _ = socket.read(&mut request);
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/octet-stream\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .unwrap();
                socket.write_all(&body).unwrap();
            }
        });

        let manifest_url = format!("http://{addr}/manifest.json");
        let candidate = super::check_update(&manifest_url, "1.0.0")
            .unwrap()
            .unwrap();
        assert_eq!(candidate.version, "9.0.0");

        let bytes = super::download_package(&candidate.url, candidate.size).unwrap();
        let dir = TempDir::new().unwrap();
        let report = install_package(
            dir.path(),
            &bytes,
            &candidate,
            InstallOptions {
                healthcheck: HealthCheck::file_present("app.txt"),
            },
        )
        .unwrap();
        assert!(report.healthcheck_passed);
        assert_eq!(fs::read(dir.path().join("app.txt")).unwrap(), b"v9");
        handle.join().unwrap();
    }
}

//! Estado de la aplicación y operaciones que respaldan los comandos IPC.
//!
//! Se mantiene independiente de Tauri: recibe un `JobSink` y puede construirse en pruebas con un
//! recolector de eventos en lugar de un `AppHandle`.

use crate::clock;
use crate::db::{Operation, OutboxStatus, Store};
use crate::error::{AppError, Result};
use crate::jobs::{EnqueueResult, JobHandler, JobQueue, JobSink, JobSnapshot};
use crate::sync::{self, SyncClient};
use crate::update::{self, HealthCheck, InstallOptions, InstallReport, UpdateManifest};
use serde::Serialize;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

/// Configuración resuelta al arrancar (variables de entorno o rutas de la app).
#[derive(Debug, Clone)]
pub struct Settings {
    pub data_dir: PathBuf,
    pub install_dir: PathBuf,
    pub sync_url: Option<String>,
    pub manifest_url: Option<String>,
}

impl Settings {
    pub fn new(
        data_dir: impl Into<PathBuf>,
        install_dir: impl Into<PathBuf>,
        sync_url: Option<String>,
        manifest_url: Option<String>,
    ) -> Self {
        Self {
            data_dir: data_dir.into(),
            install_dir: install_dir.into(),
            sync_url,
            manifest_url,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseStatus {
    pub path: String,
    pub journal_mode: String,
    pub wal: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OutboxSummary {
    pub pending: u32,
    pub failed: u32,
    pub synced: u32,
    pub last_cursor: i64,
    pub local_records: u32,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NetworkStatus {
    pub online: bool,
    pub server: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateStatus {
    pub current_version: String,
    pub candidate_version: Option<String>,
    pub pending_swap: bool,
}

/// Estado completo que consume el panel.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StatusPayload {
    pub version: String,
    pub database: DatabaseStatus,
    pub outbox: OutboxSummary,
    pub network: NetworkStatus,
    pub update: UpdateStatus,
    pub jobs: Vec<JobSnapshot>,
    pub queue_stopped: bool,
}

/// Resultado de encolar una sincronización manual.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EnqueueSyncResult {
    pub job_id: u64,
    pub duplicate_job: bool,
    pub idempotency_key: String,
}

/// Resultado de comprobar actualizaciones.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateCheckResult {
    pub available: bool,
    pub current_version: String,
    pub version: Option<String>,
    pub notes: Option<String>,
    pub size: Option<u64>,
    pub published_at: Option<String>,
}

/// Núcleo de la aplicación: base local, cola, cliente de sync y candidato de actualización.
pub struct AppState {
    pub store: Store,
    pub queue: JobQueue,
    pub settings: Settings,
    client: Option<SyncClient>,
    candidate: Mutex<Option<UpdateManifest>>,
    version: String,
}

impl AppState {
    pub fn new(settings: Settings, sink: JobSink) -> Result<Self> {
        let store = Store::open(settings.data_dir.join("syncshell.db"))?;
        let client = match settings.sync_url.as_deref() {
            Some(url) if !url.trim().is_empty() => Some(SyncClient::new(url)?),
            _ => None,
        };

        let handler_store = store.clone();
        let handler_client = client.clone();
        let handler: JobHandler = Arc::new(move |spec, report| match spec.kind.as_str() {
            "sync_push" => {
                report(5);
                let client = handler_client.as_ref().ok_or(AppError::Offline)?;
                sync::push_pending(&handler_store, client, 100)?;
                report(60);
                sync::pull_apply(&handler_store, client, 100, 50)?;
                report(100);
                Ok(())
            }
            other => Err(AppError::Invalid(format!(
                "tipo de trabajo desconocido: {other}"
            ))),
        });

        Ok(Self {
            store,
            queue: JobQueue::start(handler, sink),
            settings,
            client,
            candidate: Mutex::new(None),
            version: env!("CARGO_PKG_VERSION").to_owned(),
        })
    }

    pub fn version(&self) -> &str {
        &self.version
    }

    /// Ejecuta la finalización de swaps pendientes de una actualización anterior.
    pub fn finish_startup(&self) -> Result<Option<InstallReport>> {
        update::finish_pending_swaps(&self.settings.install_dir, None)
    }

    /// Foto completa del estado para el panel.
    pub fn status(&self) -> StatusPayload {
        let journal_mode = self
            .store
            .journal_mode()
            .unwrap_or_else(|_| "desconocido".to_owned());
        let wal = journal_mode.eq_ignore_ascii_case("wal");
        let pending = self.store.count(OutboxStatus::Pending).unwrap_or(0);
        let failed = self.store.count(OutboxStatus::Failed).unwrap_or(0);
        let synced = self.store.count(OutboxStatus::Synced).unwrap_or(0);
        let last_cursor = self.store.max_synced_cursor().unwrap_or(0);
        let local_records = self.store.local_record_count().unwrap_or(0);
        let online = self
            .client
            .as_ref()
            .map(SyncClient::health)
            .unwrap_or(false);
        let candidate_version = self
            .candidate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map(|manifest| manifest.version.clone());

        StatusPayload {
            version: self.version.clone(),
            database: DatabaseStatus {
                path: self.store.path().display().to_string(),
                journal_mode: journal_mode.clone(),
                wal,
            },
            outbox: OutboxSummary {
                pending,
                failed,
                synced,
                last_cursor,
                local_records,
            },
            network: NetworkStatus {
                online,
                server: self
                    .client
                    .as_ref()
                    .map(|client| client.base_url().to_owned()),
            },
            update: UpdateStatus {
                current_version: update::current_version(&self.settings.install_dir)
                    .unwrap_or_else(|| self.version.clone()),
                candidate_version,
                pending_swap: update::has_pending_swaps(&self.settings.install_dir),
            },
            jobs: self.queue.jobs(),
            queue_stopped: self.queue.is_stopped(),
        }
    }

    /// Registra un cambio local de ejemplo y encola el trabajo de sincronización.
    pub fn enqueue_sync(&self) -> Result<EnqueueSyncResult> {
        let record_id = Uuid::new_v4().to_string();
        let payload = serde_json::json!({
            "record_id": record_id,
            "note": "sincronización manual",
            "source": "panel",
            "queued_at": clock::to_iso8601(clock::now_millis()),
        })
        .to_string();
        let outcome = self.store.enqueue("note", Operation::Upsert, &payload)?;
        let EnqueueResult { id, duplicate } = self.queue.try_enqueue_unique(
            "sync_push",
            serde_json::json!({ "outbox_key": outcome.event.idempotency_key }),
            "sync_push",
        )?;
        Ok(EnqueueSyncResult {
            job_id: id,
            duplicate_job: duplicate,
            idempotency_key: outcome.event.idempotency_key,
        })
    }

    /// Consulta el manifiesto remoto y conserva el candidato si es más nuevo.
    pub fn check_update(&self) -> Result<UpdateCheckResult> {
        let manifest_url = self
            .settings
            .manifest_url
            .as_deref()
            .filter(|url| !url.trim().is_empty())
            .ok_or_else(|| {
                AppError::Invalid("SYNCSHELL_MANIFEST_URL no está configurada".to_owned())
            })?;
        let candidate = update::check_update(manifest_url, &self.version)?;
        let mut slot = self
            .candidate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *slot = candidate.clone();
        Ok(match candidate {
            Some(manifest) => UpdateCheckResult {
                available: true,
                current_version: self.version.clone(),
                version: Some(manifest.version),
                notes: manifest.notes,
                size: manifest.size,
                published_at: manifest.published_at,
            },
            None => UpdateCheckResult {
                available: false,
                current_version: self.version.clone(),
                version: None,
                notes: None,
                size: None,
                published_at: None,
            },
        })
    }

    /// Descarga y aplica el candidato comprobado. Si falla, el candidato se conserva para reintentar.
    pub fn apply_update(&self) -> Result<InstallReport> {
        let manifest = {
            let slot = self
                .candidate
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            slot.clone().ok_or(AppError::NoUpdateCandidate)?
        };
        let outcome = (|| {
            let bytes = update::download_package(&manifest.url, manifest.size)?;
            let options = InstallOptions {
                healthcheck: HealthCheck::file_present(manifest.entry.clone()),
            };
            update::install_package(&self.settings.install_dir, &bytes, &manifest, options)
        })();

        if outcome.is_err() {
            let mut slot = self
                .candidate
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if slot.is_none() {
                *slot = Some(manifest);
            }
        }
        outcome
    }

    /// Detiene la cola (cierre ordenado).
    pub fn shutdown(&self) {
        self.queue.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::{AppState, Settings};
    use crate::db::OutboxStatus;
    use crate::error::AppError;
    use crate::jobs::{JobEvent, JobSink, JobStatus};
    use crate::update::UpdateManifest;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tempfile::TempDir;

    fn state(settings: Settings) -> (TempDir, AppState, Arc<Mutex<Vec<JobEvent>>>) {
        let events = Arc::new(Mutex::new(Vec::new()));
        let sink_events = Arc::clone(&events);
        let sink: JobSink = Arc::new(move |event| sink_events.lock().unwrap().push(event));
        let dir = TempDir::new().unwrap();
        let state = AppState::new(settings, sink).unwrap();
        (dir, state, events)
    }

    fn settings(dir: &TempDir) -> Settings {
        Settings::new(
            dir.path().join("data"),
            dir.path().join("install"),
            None,
            None,
        )
    }

    #[test]
    fn status_reports_wal_and_empty_outbox() {
        let dir = TempDir::new().unwrap();
        let (_dir, state, _events) = state(settings(&dir));
        let status = state.status();
        assert!(
            status.database.wal,
            "journal: {}",
            status.database.journal_mode
        );
        assert_eq!(status.outbox.pending, 0);
        assert!(!status.network.online);
        assert_eq!(status.version, env!("CARGO_PKG_VERSION"));
        assert!(!status.queue_stopped);
        state.shutdown();
    }

    #[test]
    fn offline_sync_job_fails_but_keeps_the_outbox_event() {
        let dir = TempDir::new().unwrap();
        let (_dir, state, events) = state(settings(&dir));
        let result = state.enqueue_sync().unwrap();
        assert!(!result.duplicate_job);
        assert!(state.queue.wait_until_idle(Duration::from_secs(5)));
        assert_eq!(state.store.count(OutboxStatus::Pending).unwrap(), 1);
        let job = state.queue.snapshot(result.job_id).unwrap();
        assert_eq!(job.status, JobStatus::Failed);
        assert!(job.error.unwrap().contains("sin conexión"));
        assert!(events
            .lock()
            .unwrap()
            .iter()
            .any(|event| matches!(event, JobEvent::Failed { .. })));
        assert_eq!(state.status().outbox.pending, 1);
        state.shutdown();
    }

    #[test]
    fn sync_job_pushes_and_pulls_against_a_server() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let handle = std::thread::spawn(move || {
            let responses = [
                r#"{"accepted":1,"duplicates":0,"cursor":1}"#,
                r#"{"events":[{"idempotency_key":"remote-1","entity":"note","operation":"upsert","payload":{"record_id":"r1","v":"remoto"},"created_at":5,"cursor":2}],"cursor":2,"has_more":false}"#,
            ];
            for body in responses {
                let (mut socket, _) = listener.accept().unwrap();
                let request = read_request(&mut socket);
                recorded.lock().unwrap().push(request);
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
        });
        let dir = TempDir::new().unwrap();
        let mut config = settings(&dir);
        config.sync_url = Some(format!("http://{addr}"));
        let (_dir, state, _events) = state(config);
        let result = state.enqueue_sync().unwrap();
        assert!(state.queue.wait_until_idle(Duration::from_secs(10)));
        let job = state.queue.snapshot(result.job_id).unwrap();
        assert_eq!(job.status, JobStatus::Succeeded, "error: {:?}", job.error);
        assert_eq!(state.store.count(OutboxStatus::Synced).unwrap(), 1);
        assert_eq!(state.store.local_record_count().unwrap(), 1);
        assert_eq!(state.store.cursor("remote").unwrap(), 2);
        let requests = requests.lock().unwrap().join("\n");
        assert!(requests.contains("/v1/sync/push"), "{requests}");
        assert!(requests.contains("/v1/sync/pull?since=0"), "{requests}");
        state.shutdown();
        handle.join().unwrap();
    }

    #[test]
    fn update_check_requires_manifest_url_and_stores_candidate() {
        let dir = TempDir::new().unwrap();
        let (_dir, no_url, _events) = state(settings(&dir));
        assert!(matches!(no_url.check_update(), Err(AppError::Invalid(_))));
        no_url.shutdown();

        let zip_hash = "a".repeat(64);
        let manifest = UpdateManifest {
            version: "9.9.9".to_owned(),
            url: "https://example.invalid/package.zip".to_owned(),
            sha256: zip_hash,
            size: Some(10),
            entry: "syncshell.exe".to_owned(),
            notes: Some("mejoras".to_owned()),
            published_at: None,
        };
        let body = serde_json::to_string(&manifest).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let _ = read_request(&mut socket);
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        });

        let dir2 = TempDir::new().unwrap();
        let mut config = settings(&dir2);
        config.manifest_url = Some(format!("http://{addr}/manifest.json"));
        let (_dir2, state, _events) = state(config);
        let result = state.check_update().unwrap();
        assert!(result.available);
        assert_eq!(result.version.as_deref(), Some("9.9.9"));
        assert_eq!(
            state.status().update.candidate_version.as_deref(),
            Some("9.9.9")
        );
        state.shutdown();
        handle.join().unwrap();
    }

    #[test]
    fn apply_without_candidate_is_rejected() {
        let dir = TempDir::new().unwrap();
        let (_dir, state, _events) = state(settings(&dir));
        assert!(matches!(
            state.apply_update(),
            Err(AppError::NoUpdateCandidate)
        ));
        state.shutdown();
    }

    fn read_request(socket: &mut std::net::TcpStream) -> String {
        let mut data = Vec::new();
        let mut buffer = [0u8; 4096];
        loop {
            let read = socket.read(&mut buffer).unwrap();
            if read == 0 {
                break;
            }
            data.extend_from_slice(&buffer[..read]);
            let text = String::from_utf8_lossy(&data);
            if let Some(headers_end) = text.find("\r\n\r\n") {
                let content_length = text[..headers_end]
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())?
                    })
                    .unwrap_or(0);
                if data.len() >= headers_end + 4 + content_length {
                    break;
                }
            }
        }
        String::from_utf8_lossy(&data).into_owned()
    }
}

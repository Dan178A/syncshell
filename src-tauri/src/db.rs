//! Almacenamiento local: SQLite en modo WAL con outbox idempotente.
//!
//! Cada cambio local se registra en `sync_outbox` con una `idempotency_key` (UUID v4). Reenviar un
//! evento con la misma clave y el mismo contenido es una operación nula; la misma clave con otro
//! contenido se rechaza con `IdempotencyConflict`. El cursor remoto solo avanza (`MAX`), de modo
//! que una respuesta atrasada nunca hace retroceder el estado.

use crate::clock;
use crate::error::{AppError, Result};
use crate::hash::sha256_hex;
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use uuid::Uuid;

/// Operación transportada por un evento del outbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Upsert,
    Delete,
}

impl Operation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Upsert => "upsert",
            Self::Delete => "delete",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        match value {
            "upsert" => Ok(Self::Upsert),
            "delete" => Ok(Self::Delete),
            other => Err(AppError::Storage(format!("operación desconocida: {other}"))),
        }
    }
}

/// Ciclo de vida de un evento local.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutboxStatus {
    Pending,
    InFlight,
    Synced,
    Failed,
}

impl OutboxStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::InFlight => "in_flight",
            Self::Synced => "synced",
            Self::Failed => "failed",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        match value {
            "pending" => Ok(Self::Pending),
            "in_flight" => Ok(Self::InFlight),
            "synced" => Ok(Self::Synced),
            "failed" => Ok(Self::Failed),
            other => Err(AppError::Storage(format!("estado desconocido: {other}"))),
        }
    }
}

/// Evento tal como vive en `sync_outbox`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutboxEvent {
    pub id: i64,
    pub idempotency_key: String,
    pub entity: String,
    pub operation: Operation,
    pub payload: String,
    pub payload_hash: String,
    pub status: OutboxStatus,
    pub attempts: u32,
    pub remote_cursor: Option<i64>,
    pub last_error: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

/// Resultado de encolar: indica si la clave ya existía con el mismo contenido.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnqueueOutcome {
    pub event: OutboxEvent,
    pub duplicate: bool,
}

/// Evento que llega desde el servidor para aplicarse localmente.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteEvent {
    pub idempotency_key: String,
    pub entity: String,
    pub operation: Operation,
    pub payload: String,
    pub created_at: i64,
    #[serde(default)]
    pub cursor: i64,
}

/// Resultado de aplicar un evento remoto.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedRemote {
    pub applied: bool,
    pub cursor: i64,
}

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS sync_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    idempotency_key TEXT NOT NULL UNIQUE,
    entity TEXT NOT NULL,
    operation TEXT NOT NULL CHECK (operation IN ('upsert', 'delete')),
    payload TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'in_flight', 'synced', 'failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    remote_cursor INTEGER,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sync_outbox_status ON sync_outbox(status, created_at, id);
CREATE TABLE IF NOT EXISTS sync_cursor (
    scope TEXT PRIMARY KEY,
    cursor INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS applied_remote (
    idempotency_key TEXT PRIMARY KEY,
    remote_cursor INTEGER NOT NULL,
    applied_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS local_records (
    entity TEXT NOT NULL,
    record_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    remote_cursor INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (entity, record_id)
);
"#;

/// Acceso compartido a la base local (clonable entre hilos).
#[derive(Clone)]
pub struct Store {
    inner: Arc<Mutex<Connection>>,
    path: PathBuf,
}

impl Store {
    /// Abre (o crea) la base en `path`, activa WAL y aplica el esquema.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let connection = Connection::open(&path)?;
        Self::configure(connection, path, true)
    }

    /// Base en memoria para pruebas y para la vista previa del panel.
    pub fn open_in_memory() -> Result<Self> {
        let connection = Connection::open_in_memory()?;
        Self::configure(connection, PathBuf::from(":memory:"), false)
    }

    fn configure(connection: Connection, path: PathBuf, require_wal: bool) -> Result<Self> {
        connection.busy_timeout(Duration::from_secs(5))?;
        let mode: String = connection.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
        if require_wal && !mode.eq_ignore_ascii_case("wal") {
            return Err(AppError::Storage(format!(
                "no se pudo activar el journal WAL (modo: {mode})"
            )));
        }
        connection.execute_batch("PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;")?;
        connection.execute_batch(SCHEMA)?;
        let store = Self {
            inner: Arc::new(Mutex::new(connection)),
            path,
        };
        // Un cierre abrupto puede dejar eventos `in_flight`: vuelven a la cola al arrancar.
        store.reset_in_flight()?;
        Ok(store)
    }

    /// Ruta del archivo de base de datos (`:memory:` en pruebas).
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Modo de journal activo (se espera `wal` para bases en disco).
    pub fn journal_mode(&self) -> Result<String> {
        let connection = self.connection()?;
        Ok(connection.query_row("PRAGMA journal_mode", [], |row| row.get(0))?)
    }

    fn connection(&self) -> Result<MutexGuard<'_, Connection>> {
        self.inner
            .lock()
            .map_err(|_| AppError::Storage("mutex de base de datos envenenado".to_owned()))
    }

    /// Encola un cambio local generando una clave UUID v4.
    pub fn enqueue(
        &self,
        entity: &str,
        operation: Operation,
        payload: &str,
    ) -> Result<EnqueueOutcome> {
        self.enqueue_with_key(&Uuid::new_v4().to_string(), entity, operation, payload)
    }

    /// Encola con una clave explícita (útil para reintentos y pruebas deterministas).
    pub fn enqueue_with_key(
        &self,
        idempotency_key: &str,
        entity: &str,
        operation: Operation,
        payload: &str,
    ) -> Result<EnqueueOutcome> {
        validate_key(idempotency_key)?;
        if entity.trim().is_empty() {
            return Err(AppError::Invalid(
                "la entidad del evento no puede estar vacía".to_owned(),
            ));
        }
        serde_json::from_str::<serde_json::Value>(payload)
            .map_err(|error| AppError::Invalid(format!("payload no es JSON válido: {error}")))?;

        let payload_hash = sha256_hex(payload.as_bytes());
        let now = clock::now_millis();
        let mut connection = self.connection()?;
        let transaction = connection.transaction()?;
        let insert = transaction.execute(
            "INSERT INTO sync_outbox
                (idempotency_key, entity, operation, payload, payload_hash, status, attempts, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, 'pending', 0, ?6, ?6)",
            params![idempotency_key, entity, operation.as_str(), payload, payload_hash, now],
        );

        match insert {
            Ok(_) => {
                let id = transaction.last_insert_rowid();
                let event = transaction.query_row(
                    "SELECT * FROM sync_outbox WHERE id = ?1",
                    params![id],
                    row_to_event,
                )?;
                transaction.commit()?;
                Ok(EnqueueOutcome {
                    event,
                    duplicate: false,
                })
            }
            Err(error) if is_unique_violation(&error) => {
                let existing = transaction
                    .query_row(
                        "SELECT * FROM sync_outbox WHERE idempotency_key = ?1",
                        params![idempotency_key],
                        row_to_event,
                    )
                    .optional()?;
                transaction.commit()?;
                match existing {
                    Some(event) if event.payload_hash == payload_hash => Ok(EnqueueOutcome {
                        event,
                        duplicate: true,
                    }),
                    Some(_) => Err(AppError::IdempotencyConflict {
                        key: idempotency_key.to_owned(),
                    }),
                    None => Err(AppError::Storage(
                        "conflicto de clave sin evento asociado".to_owned(),
                    )),
                }
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Número de eventos en un estado dado.
    pub fn count(&self, status: OutboxStatus) -> Result<u32> {
        let connection = self.connection()?;
        let count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM sync_outbox WHERE status = ?1",
            params![status.as_str()],
            |row| row.get(0),
        )?;
        Ok(count as u32)
    }

    /// Eventos pendientes en orden de creación (FIFO).
    pub fn pending(&self, limit: usize) -> Result<Vec<OutboxEvent>> {
        self.list(OutboxStatus::Pending, limit)
    }

    /// Eventos en un estado, en orden de creación.
    pub fn list(&self, status: OutboxStatus, limit: usize) -> Result<Vec<OutboxEvent>> {
        let connection = self.connection()?;
        let mut statement = connection.prepare(
            "SELECT * FROM sync_outbox WHERE status = ?1 ORDER BY created_at ASC, id ASC LIMIT ?2",
        )?;
        let rows = statement.query_map(params![status.as_str(), limit as i64], row_to_event)?;
        let mut events = Vec::new();
        for row in rows {
            events.push(row?);
        }
        Ok(events)
    }

    /// Marca un lote como en vuelo para que un reinicio lo recupere si no termina.
    pub fn mark_in_flight(&self, keys: &[String]) -> Result<()> {
        self.update_many(
            keys,
            "UPDATE sync_outbox SET status = 'in_flight', updated_at = ?1 WHERE idempotency_key = ?2 AND status = 'pending'",
        )
    }

    /// Marca un evento como sincronizado e incorpora el cursor remoto.
    pub fn mark_synced(&self, key: &str, remote_cursor: i64) -> Result<bool> {
        let now = clock::now_millis();
        let connection = self.connection()?;
        let changed = connection.execute(
            "UPDATE sync_outbox
             SET status = 'synced', remote_cursor = ?1, attempts = attempts + 1, last_error = NULL, updated_at = ?2
             WHERE idempotency_key = ?3",
            params![remote_cursor, now, key],
        )?;
        Ok(changed > 0)
    }

    /// Marca un evento como fallido y conserva el motivo para el panel.
    pub fn mark_failed(&self, key: &str, error: &str) -> Result<bool> {
        let now = clock::now_millis();
        let connection = self.connection()?;
        let changed = connection.execute(
            "UPDATE sync_outbox
             SET status = 'failed', attempts = attempts + 1, last_error = ?1, updated_at = ?2
             WHERE idempotency_key = ?3",
            params![error, now, key],
        )?;
        Ok(changed > 0)
    }

    /// Devuelve los eventos fallidos a pendientes (reintento manual).
    pub fn requeue_failed(&self) -> Result<u32> {
        let connection = self.connection()?;
        let changed = connection.execute(
            "UPDATE sync_outbox SET status = 'pending', last_error = NULL, updated_at = ?1 WHERE status = 'failed'",
            params![clock::now_millis()],
        )?;
        Ok(changed as u32)
    }

    fn reset_in_flight(&self) -> Result<()> {
        let connection = self.connection()?;
        connection.execute(
            "UPDATE sync_outbox SET status = 'pending', updated_at = ?1 WHERE status = 'in_flight'",
            params![clock::now_millis()],
        )?;
        Ok(())
    }

    fn update_many(&self, keys: &[String], sql: &str) -> Result<()> {
        let now = clock::now_millis();
        let mut connection = self.connection()?;
        let transaction = connection.transaction()?;
        for key in keys {
            transaction.execute(sql, params![now, key])?;
        }
        transaction.commit()?;
        Ok(())
    }

    /// Mayor cursor confirmado por el servidor en el outbox (0 si aún no hay ninguno).
    pub fn max_synced_cursor(&self) -> Result<i64> {
        let connection = self.connection()?;
        let cursor: Option<i64> = connection.query_row(
            "SELECT MAX(remote_cursor) FROM sync_outbox WHERE status = 'synced'",
            [],
            |row| row.get(0),
        )?;
        Ok(cursor.unwrap_or(0))
    }

    /// Cursor remoto actual para un ámbito (0 si nunca se sincronizó).
    pub fn cursor(&self, scope: &str) -> Result<i64> {
        let connection = self.connection()?;
        let cursor = connection
            .query_row(
                "SELECT cursor FROM sync_cursor WHERE scope = ?1",
                params![scope],
                |row| row.get(0),
            )
            .optional()?;
        Ok(cursor.unwrap_or(0))
    }

    /// Aplica un evento remoto de forma idempotente. El cursor nunca retrocede.
    pub fn apply_remote(&self, event: &RemoteEvent) -> Result<AppliedRemote> {
        validate_key(&event.idempotency_key)?;
        if event.entity.trim().is_empty() {
            return Err(AppError::Invalid(
                "la entidad del evento remoto está vacía".to_owned(),
            ));
        }
        let now = clock::now_millis();
        let mut connection = self.connection()?;
        let transaction = connection.transaction()?;

        let inserted = transaction.execute(
            "INSERT OR IGNORE INTO applied_remote (idempotency_key, remote_cursor, applied_at) VALUES (?1, ?2, ?3)",
            params![event.idempotency_key, event.cursor, now],
        )?;

        if inserted == 1 {
            let record_id = record_id_of(event);
            match event.operation {
                Operation::Upsert => {
                    transaction.execute(
                        "INSERT INTO local_records (entity, record_id, payload, remote_cursor, updated_at)
                         VALUES (?1, ?2, ?3, ?4, ?5)
                         ON CONFLICT(entity, record_id) DO UPDATE SET
                            payload = excluded.payload,
                            remote_cursor = excluded.remote_cursor,
                            updated_at = excluded.updated_at",
                        params![event.entity, record_id, event.payload, event.cursor, now],
                    )?;
                }
                Operation::Delete => {
                    transaction.execute(
                        "DELETE FROM local_records WHERE entity = ?1 AND record_id = ?2",
                        params![event.entity, record_id],
                    )?;
                }
            }
        }

        // `MAX` en SQLite con dos argumentos no existe: se usa una comparación explícita.
        transaction.execute(
            "INSERT INTO sync_cursor (scope, cursor, updated_at) VALUES ('remote', ?1, ?2)
             ON CONFLICT(scope) DO UPDATE SET
                cursor = CASE WHEN excluded.cursor > sync_cursor.cursor THEN excluded.cursor ELSE sync_cursor.cursor END,
                updated_at = excluded.updated_at",
            params![event.cursor.max(0), now],
        )?;

        let cursor = transaction.query_row(
            "SELECT cursor FROM sync_cursor WHERE scope = 'remote'",
            [],
            |row| row.get(0),
        )?;
        transaction.commit()?;
        Ok(AppliedRemote {
            applied: inserted == 1,
            cursor,
        })
    }

    /// Número de registros locales aplicados desde el servidor.
    pub fn local_record_count(&self) -> Result<u32> {
        let connection = self.connection()?;
        let count: i64 =
            connection.query_row("SELECT COUNT(*) FROM local_records", [], |row| row.get(0))?;
        Ok(count as u32)
    }
}

fn validate_key(key: &str) -> Result<()> {
    if key.trim().is_empty() {
        return Err(AppError::Invalid(
            "la clave de idempotencia no puede estar vacía".to_owned(),
        ));
    }
    if key.len() > 128 {
        return Err(AppError::Invalid(
            "la clave de idempotencia supera 128 caracteres".to_owned(),
        ));
    }
    Ok(())
}

fn is_unique_violation(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(failure, _)
            if failure.code == rusqlite::ErrorCode::ConstraintViolation
    )
}

fn record_id_of(event: &RemoteEvent) -> String {
    serde_json::from_str::<serde_json::Value>(&event.payload)
        .ok()
        .and_then(|value| {
            value
                .get("record_id")
                .and_then(|id| id.as_str())
                .map(str::to_owned)
        })
        .unwrap_or_else(|| event.idempotency_key.clone())
}

fn row_to_event(row: &Row<'_>) -> rusqlite::Result<OutboxEvent> {
    let operation: String = row.get("operation")?;
    let status: String = row.get("status")?;
    Ok(OutboxEvent {
        id: row.get("id")?,
        idempotency_key: row.get("idempotency_key")?,
        entity: row.get("entity")?,
        operation: Operation::parse(&operation).map_err(to_sql_error)?,
        payload: row.get("payload")?,
        payload_hash: row.get("payload_hash")?,
        status: OutboxStatus::parse(&status).map_err(to_sql_error)?,
        attempts: row.get::<_, i64>("attempts")? as u32,
        remote_cursor: row.get("remote_cursor")?,
        last_error: row.get("last_error")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

fn to_sql_error(error: AppError) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
}

#[cfg(test)]
mod tests {
    use super::{Operation, OutboxStatus, RemoteEvent, Store};
    use crate::error::AppError;
    use std::sync::Arc;
    use tempfile::TempDir;

    fn store() -> (TempDir, Store) {
        let dir = TempDir::new().unwrap();
        let store = Store::open(dir.path().join("data").join("syncshell.db")).unwrap();
        (dir, store)
    }

    #[test]
    fn wal_is_enabled_and_survives_reopen() {
        let (dir, store) = store();
        assert_eq!(store.journal_mode().unwrap().to_lowercase(), "wal");
        let path = store.path().to_path_buf();
        drop(store);
        let reopened = Store::open(&path).unwrap();
        assert_eq!(reopened.journal_mode().unwrap().to_lowercase(), "wal");
        drop(reopened);
        assert!(dir.path().join("data").join("syncshell.db").exists());
    }

    #[test]
    fn enqueue_is_idempotent_and_detects_conflicts() {
        let (_dir, store) = store();
        let payload = r#"{"record_id":"r1","value":1}"#;
        let first = store
            .enqueue_with_key("key-1", "note", Operation::Upsert, payload)
            .unwrap();
        assert!(!first.duplicate);
        assert_eq!(first.event.idempotency_key, "key-1");
        assert_eq!(store.count(OutboxStatus::Pending).unwrap(), 1);

        let replay = store
            .enqueue_with_key("key-1", "note", Operation::Upsert, payload)
            .unwrap();
        assert!(replay.duplicate);
        assert_eq!(replay.event.id, first.event.id);
        assert_eq!(store.count(OutboxStatus::Pending).unwrap(), 1);

        let conflict = store.enqueue_with_key(
            "key-1",
            "note",
            Operation::Upsert,
            r#"{"record_id":"r1","value":2}"#,
        );
        assert!(matches!(conflict, Err(AppError::IdempotencyConflict { key }) if key == "key-1"));
        assert_eq!(store.count(OutboxStatus::Pending).unwrap(), 1);
    }

    #[test]
    fn generated_keys_are_unique_and_payload_must_be_json() {
        let (_dir, store) = store();
        let a = store
            .enqueue("note", Operation::Upsert, r#"{"record_id":"a"}"#)
            .unwrap();
        let b = store
            .enqueue("note", Operation::Upsert, r#"{"record_id":"b"}"#)
            .unwrap();
        assert_ne!(a.event.idempotency_key, b.event.idempotency_key);
        assert_eq!(store.count(OutboxStatus::Pending).unwrap(), 2);
        assert!(matches!(
            store.enqueue("note", Operation::Upsert, "no-json"),
            Err(AppError::Invalid(_))
        ));
    }

    #[test]
    fn synced_events_leave_the_queue_and_keep_cursor() {
        let (_dir, store) = store();
        let event = store
            .enqueue("note", Operation::Upsert, r#"{"record_id":"a"}"#)
            .unwrap();
        store
            .mark_in_flight(std::slice::from_ref(&event.event.idempotency_key))
            .unwrap();
        assert_eq!(store.count(OutboxStatus::InFlight).unwrap(), 1);
        assert!(store.mark_synced(&event.event.idempotency_key, 7).unwrap());
        assert_eq!(store.count(OutboxStatus::Pending).unwrap(), 0);
        assert_eq!(store.count(OutboxStatus::Synced).unwrap(), 1);
        let failed = store
            .enqueue("note", Operation::Delete, r#"{"record_id":"b"}"#)
            .unwrap();
        assert!(store
            .mark_failed(&failed.event.idempotency_key, "sin red")
            .unwrap());
        assert_eq!(store.count(OutboxStatus::Failed).unwrap(), 1);
        assert_eq!(store.requeue_failed().unwrap(), 1);
        assert_eq!(store.count(OutboxStatus::Pending).unwrap(), 1);
    }

    #[test]
    fn in_flight_events_are_recovered_after_reopen() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("syncshell.db");
        let store = Store::open(&path).unwrap();
        let event = store
            .enqueue("note", Operation::Upsert, r#"{"record_id":"a"}"#)
            .unwrap();
        store
            .mark_in_flight(&[event.event.idempotency_key])
            .unwrap();
        assert_eq!(store.count(OutboxStatus::InFlight).unwrap(), 1);
        drop(store);
        let reopened = Store::open(&path).unwrap();
        assert_eq!(reopened.count(OutboxStatus::Pending).unwrap(), 1);
        assert_eq!(reopened.count(OutboxStatus::InFlight).unwrap(), 0);
    }

    #[test]
    fn remote_events_are_applied_once_and_cursor_is_monotonic() {
        let (_dir, store) = store();
        let event = RemoteEvent {
            idempotency_key: "remote-1".to_owned(),
            entity: "note".to_owned(),
            operation: Operation::Upsert,
            payload: r#"{"record_id":"r1","value":"hola"}"#.to_owned(),
            created_at: 1,
            cursor: 5,
        };
        assert!(store.apply_remote(&event).unwrap().applied);
        assert_eq!(store.cursor("remote").unwrap(), 5);
        assert_eq!(store.local_record_count().unwrap(), 1);

        let replay = store.apply_remote(&event).unwrap();
        assert!(!replay.applied);
        assert_eq!(replay.cursor, 5);
        assert_eq!(store.local_record_count().unwrap(), 1);

        // Un evento atrasado no hace retroceder el cursor.
        let older = RemoteEvent {
            cursor: 3,
            idempotency_key: "remote-0".to_owned(),
            ..event.clone()
        };
        store.apply_remote(&older).unwrap();
        assert_eq!(store.cursor("remote").unwrap(), 5);
        assert_eq!(store.local_record_count().unwrap(), 1);
    }

    #[test]
    fn concurrent_enqueues_do_not_lose_events() {
        let (_dir, store) = store();
        let shared = Arc::new(store);
        let mut handles = Vec::new();
        for worker in 0..8 {
            let store = Arc::clone(&shared);
            handles.push(std::thread::spawn(move || {
                for index in 0..10 {
                    store
                        .enqueue(
                            "note",
                            Operation::Upsert,
                            &format!(r#"{{"record_id":"{worker}-{index}"}}"#),
                        )
                        .unwrap();
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        assert_eq!(shared.count(OutboxStatus::Pending).unwrap(), 80);
        let events = shared.pending(100).unwrap();
        assert_eq!(events.len(), 80);
        let keys: std::collections::HashSet<_> =
            events.iter().map(|event| &event.idempotency_key).collect();
        assert_eq!(keys.len(), 80);
    }

    #[test]
    fn operation_and_status_roundtrip() {
        for operation in [Operation::Upsert, Operation::Delete] {
            assert_eq!(Operation::parse(operation.as_str()).unwrap(), operation);
        }
        for status in [
            OutboxStatus::Pending,
            OutboxStatus::InFlight,
            OutboxStatus::Synced,
            OutboxStatus::Failed,
        ] {
            assert_eq!(OutboxStatus::parse(status.as_str()).unwrap(), status);
        }
    }
}

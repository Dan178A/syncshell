//! Cliente del servidor de sincronización.
//!
//! El protocolo es idempotente: cada evento lleva una `idempotency_key` UUID y el servidor asigna
//! un cursor global monótono. Reenviar un lote ya aceptado no duplica datos; el cliente marca el
//! outbox como sincronizado con el cursor confirmado.

use crate::db::{AppliedRemote, Operation, OutboxEvent, RemoteEvent, Store};
use crate::error::{AppError, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;

/// Resultado de empujar el outbox.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PushSummary {
    pub sent: usize,
    pub duplicates: u64,
    pub cursor: i64,
}

/// Resultado de aplicar cambios remotos.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PullSummary {
    pub applied: usize,
    pub duplicates: usize,
    pub cursor: i64,
}

#[derive(Debug, Serialize)]
struct PushRequest {
    client_id: &'static str,
    events: Vec<PushEvent>,
}

#[derive(Debug, Serialize)]
struct PushEvent {
    idempotency_key: String,
    entity: String,
    operation: String,
    payload: Value,
    created_at: i64,
}

#[derive(Debug, Deserialize)]
struct PushResponse {
    #[serde(default)]
    accepted: u64,
    #[serde(default)]
    duplicates: u64,
    #[serde(default)]
    cursor: i64,
}

#[derive(Debug, Deserialize)]
struct PullResponse {
    #[serde(default)]
    events: Vec<PullEvent>,
    #[serde(default)]
    cursor: i64,
    #[serde(default)]
    has_more: bool,
}

#[derive(Debug, Deserialize)]
struct PullEvent {
    idempotency_key: String,
    entity: String,
    operation: Operation,
    payload: Value,
    created_at: i64,
    #[serde(default)]
    cursor: i64,
}

/// Cliente HTTP bloqueante reutilizable por la cola de trabajos.
#[derive(Clone)]
pub struct SyncClient {
    base_url: String,
    http: reqwest::blocking::Client,
}

impl SyncClient {
    /// Crea el cliente validando que la URL use http(s) y sin barra final.
    pub fn new(base_url: impl Into<String>) -> Result<Self> {
        let base_url = base_url.into().trim_end_matches('/').to_owned();
        let parsed = reqwest::Url::parse(&base_url)
            .map_err(|error| AppError::Invalid(format!("URL de sync inválida: {error}")))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(AppError::Invalid(
                "la URL de sync debe usar http o https".to_owned(),
            ));
        }
        let http = reqwest::blocking::Client::builder()
            .user_agent(concat!("SyncShell/", env!("CARGO_PKG_VERSION")))
            .timeout(Duration::from_secs(30))
            .connect_timeout(Duration::from_secs(5))
            .build()?;
        Ok(Self { base_url, http })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Comprobación corta de disponibilidad para el indicador de red.
    pub fn health(&self) -> bool {
        let url = format!("{}/healthz", self.base_url);
        self.http
            .get(url)
            .timeout(Duration::from_millis(600))
            .send()
            .map(|response| response.status().is_success())
            .unwrap_or(false)
    }

    /// Envía un lote de eventos. Reenviar el mismo lote devuelve `duplicates`.
    pub fn push(&self, events: &[OutboxEvent]) -> Result<PushSummary> {
        let events: Vec<PushEvent> = events
            .iter()
            .map(|event| {
                Ok(PushEvent {
                    idempotency_key: event.idempotency_key.clone(),
                    entity: event.entity.clone(),
                    operation: event.operation.as_str().to_owned(),
                    payload: serde_json::from_str(&event.payload)?,
                    created_at: event.created_at,
                })
            })
            .collect::<Result<_>>()?;
        let body = PushRequest {
            client_id: "syncshell-desktop",
            events,
        };

        let response = self
            .http
            .post(format!("{}/v1/sync/push", self.base_url))
            .json(&body)
            .send()?;
        let status = response.status();
        if status == reqwest::StatusCode::CONFLICT {
            let message = response
                .text()
                .unwrap_or_else(|_| "conflicto de idempotencia".to_owned());
            return Err(AppError::SyncProtocol(message));
        }
        if !status.is_success() {
            let message = response.text().unwrap_or_default();
            return Err(AppError::SyncProtocol(format!("HTTP {status}: {message}")));
        }
        let parsed: PushResponse = response.json()?;
        if parsed.accepted + parsed.duplicates != body.events.len() as u64 {
            return Err(AppError::SyncProtocol(format!(
                "respuesta inconsistente: {} eventos enviados, {}+{} confirmados",
                body.events.len(),
                parsed.accepted,
                parsed.duplicates
            )));
        }
        Ok(PushSummary {
            sent: body.events.len(),
            duplicates: parsed.duplicates,
            cursor: parsed.cursor,
        })
    }

    /// Obtiene eventos posteriores a `since`.
    pub fn pull(&self, since: i64, limit: usize) -> Result<(Vec<RemoteEvent>, i64, bool)> {
        let url = format!("{}/v1/sync/pull", self.base_url);
        let response = self
            .http
            .get(url)
            .query(&[("since", since.to_string()), ("limit", limit.to_string())])
            .send()?;
        if !response.status().is_success() {
            let status = response.status();
            let message = response.text().unwrap_or_default();
            return Err(AppError::SyncProtocol(format!("HTTP {status}: {message}")));
        }
        let parsed: PullResponse = response.json()?;
        let mut events = Vec::with_capacity(parsed.events.len());
        for event in parsed.events {
            events.push(RemoteEvent {
                idempotency_key: event.idempotency_key,
                entity: event.entity,
                operation: event.operation,
                payload: serde_json::to_string(&event.payload)?,
                created_at: event.created_at,
                cursor: event.cursor,
            });
        }
        Ok((events, parsed.cursor, parsed.has_more))
    }
}

/// Empuja los eventos pendientes del outbox y actualiza su estado según la respuesta.
pub fn push_pending(store: &Store, client: &SyncClient, limit: usize) -> Result<PushSummary> {
    let events = store.pending(limit)?;
    if events.is_empty() {
        return Ok(PushSummary {
            sent: 0,
            duplicates: 0,
            cursor: store.max_synced_cursor()?,
        });
    }
    let keys: Vec<String> = events
        .iter()
        .map(|event| event.idempotency_key.clone())
        .collect();
    store.mark_in_flight(&keys)?;

    match client.push(&events) {
        Ok(response) => {
            for key in &keys {
                store.mark_synced(key, response.cursor)?;
            }
            Ok(response)
        }
        Err(error) => {
            for key in &keys {
                store.mark_failed(key, &error.to_string())?;
            }
            Err(error)
        }
    }
}

/// Aplica todos los cambios remotos disponibles, página a página.
pub fn pull_apply(
    store: &Store,
    client: &SyncClient,
    page_size: usize,
    max_pages: usize,
) -> Result<PullSummary> {
    let mut cursor = store.cursor("remote")?;
    let mut applied = 0usize;
    let mut duplicates = 0usize;
    let mut pages = 0usize;

    loop {
        pages += 1;
        if pages > max_pages {
            return Err(AppError::SyncProtocol(
                "demasiadas páginas remotas; se detiene la sincronización".to_owned(),
            ));
        }
        let (events, server_cursor, has_more) = client.pull(cursor, page_size)?;
        for event in &events {
            let AppliedRemote {
                applied: was_applied,
                ..
            } = store.apply_remote(event)?;
            if was_applied {
                applied += 1;
            } else {
                duplicates += 1;
            }
        }
        cursor = cursor.max(server_cursor);
        if !has_more || events.is_empty() {
            break;
        }
    }

    Ok(PullSummary {
        applied,
        duplicates,
        cursor,
    })
}

#[cfg(test)]
mod tests {
    use super::{pull_apply, push_pending, SyncClient};
    use crate::db::{Operation, OutboxStatus, Store};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};
    use tempfile::TempDir;

    fn serve(
        responses: Vec<String>,
    ) -> (String, Arc<Mutex<Vec<String>>>, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let handle = std::thread::spawn(move || {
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
        (format!("http://{addr}"), requests, handle)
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

    fn store_with_events(count: usize) -> (TempDir, Store) {
        let dir = TempDir::new().unwrap();
        let store = Store::open(dir.path().join("db.sqlite")).unwrap();
        for index in 0..count {
            store
                .enqueue(
                    "note",
                    Operation::Upsert,
                    &format!(r#"{{"record_id":"r{index}"}}"#),
                )
                .unwrap();
        }
        (dir, store)
    }

    #[test]
    fn push_marks_events_synced_with_server_cursor() {
        let (_dir, store) = store_with_events(2);
        let (base, requests, handle) = serve(vec![
            r#"{"accepted":2,"duplicates":0,"cursor":11}"#.to_owned()
        ]);
        let client = SyncClient::new(base).unwrap();
        let summary = push_pending(&store, &client, 50).unwrap();
        assert_eq!(summary.sent, 2);
        assert_eq!(summary.cursor, 11);
        assert_eq!(store.count(OutboxStatus::Synced).unwrap(), 2);
        assert_eq!(store.count(OutboxStatus::Pending).unwrap(), 0);
        assert_eq!(store.max_synced_cursor().unwrap(), 11);
        let request = requests.lock().unwrap().join("\n");
        assert!(request.contains("POST /v1/sync/push"), "{request}");
        assert!(request.contains("\"idempotency_key\""));
        assert!(request.contains("\"operation\":\"upsert\""));
        handle.join().unwrap();
    }

    #[test]
    fn push_failure_marks_events_failed_with_reason() {
        let (_dir, store) = store_with_events(1);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let _ = read_request(&mut socket);
            socket
                .write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 4\r\nConnection: close\r\n\r\nboom")
                .unwrap();
        });
        let client = SyncClient::new(format!("http://{addr}")).unwrap();
        assert!(push_pending(&store, &client, 50).is_err());
        assert_eq!(store.count(OutboxStatus::Failed).unwrap(), 1);
        let failed = store.list(OutboxStatus::Failed, 10).unwrap();
        assert!(failed[0]
            .last_error
            .as_deref()
            .unwrap_or("")
            .contains("500"));
        handle.join().unwrap();
    }

    #[test]
    fn pull_applies_events_once_and_advances_cursor() {
        let (_dir, store) = store_with_events(0);
        let page = r#"{
            "events": [
                {"idempotency_key":"e1","entity":"note","operation":"upsert","payload":{"record_id":"r1","v":1},"created_at":1,"cursor":7},
                {"idempotency_key":"e2","entity":"note","operation":"upsert","payload":{"record_id":"r2","v":2},"created_at":2,"cursor":8}
            ],
            "cursor": 8,
            "has_more": false
        }"#;
        let (base, requests, handle) = serve(vec![
            page.to_owned(),
            r#"{"events":[],"cursor":8,"has_more":false}"#.to_owned(),
        ]);
        let client = SyncClient::new(base).unwrap();

        let first = pull_apply(&store, &client, 100, 10).unwrap();
        assert_eq!(first.applied, 2);
        assert_eq!(first.cursor, 8);
        assert_eq!(store.local_record_count().unwrap(), 2);
        assert_eq!(store.cursor("remote").unwrap(), 8);

        let second = pull_apply(&store, &client, 100, 10).unwrap();
        assert_eq!(second.applied, 0);
        assert_eq!(second.cursor, 8);
        let requests = requests.lock().unwrap().join("\n");
        assert!(requests.contains("since=0"), "{requests}");
        assert!(requests.contains("since=8"), "{requests}");
        handle.join().unwrap();
    }

    #[test]
    fn invalid_base_url_is_rejected() {
        assert!(SyncClient::new("ftp://example.invalid").is_err());
        assert!(SyncClient::new("no-es-url").is_err());
        assert_eq!(
            SyncClient::new("http://127.0.0.1:8187/")
                .unwrap()
                .base_url(),
            "http://127.0.0.1:8187"
        );
    }
}

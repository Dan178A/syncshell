//! Errores tipados del núcleo.
//!
//! Cada variante lleva un [`AppError::code`] estable que la UI puede distinguir sin parsear el
//! mensaje (por ejemplo `offline`, `integrity` o `conflict`). Al cruzar IPC se serializa como texto.

use serde::{Serialize, Serializer};

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("error de base de datos: {0}")]
    Database(#[from] rusqlite::Error),
    #[error("error de almacenamiento local: {0}")]
    Storage(String),
    #[error("error de entrada/salida: {0}")]
    Io(#[from] std::io::Error),
    #[error("error de formato de datos: {0}")]
    Json(#[from] serde_json::Error),
    #[error("error de red: {0}")]
    Http(#[from] reqwest::Error),
    #[error("archivo zip inválido: {0}")]
    Archive(#[from] zip::result::ZipError),
    #[error("el servidor respondió un error del protocolo de sync: {0}")]
    SyncProtocol(String),
    #[error("sin conexión con el servidor de sync")]
    Offline,
    #[error("la clave de idempotencia {key} ya existe con un contenido distinto")]
    IdempotencyConflict { key: String },
    #[error("paquete de actualización inválido: {0}")]
    Package(String),
    #[error("verificación de integridad falló: {0}")]
    Integrity(String),
    #[error("la verificación posterior a la instalación falló: {0}")]
    HealthCheck(String),
    #[error("hay una actualización en curso: {0}")]
    UpdateInProgress(String),
    #[error("no hay ninguna actualización comprobada y pendiente de aplicar")]
    NoUpdateCandidate,
    #[error("la cola de trabajos está detenida")]
    QueueStopped,
    #[error("{0}")]
    Invalid(String),
}

impl AppError {
    /// Código estable asociado a la variante.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Database(_) => "database",
            Self::Storage(_) => "storage",
            Self::Io(_) => "io",
            Self::Json(_) => "json",
            Self::Http(_) => "network",
            Self::Archive(_) => "archive",
            Self::SyncProtocol(_) => "sync_protocol",
            Self::Offline => "offline",
            Self::IdempotencyConflict { .. } => "conflict",
            Self::Package(_) => "package",
            Self::Integrity(_) => "integrity",
            Self::HealthCheck(_) => "healthcheck",
            Self::UpdateInProgress(_) => "update_in_progress",
            Self::NoUpdateCandidate => "no_update_candidate",
            Self::QueueStopped => "queue_stopped",
            Self::Invalid(_) => "invalid",
        }
    }
}

/// Formato con el que los errores cruzan el IPC hacia la UI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ErrorPayload {
    pub code: String,
    pub message: String,
}

impl From<&AppError> for ErrorPayload {
    fn from(error: &AppError) -> Self {
        Self {
            code: error.code().to_owned(),
            message: error.to_string(),
        }
    }
}

impl From<AppError> for ErrorPayload {
    fn from(error: AppError) -> Self {
        Self::from(&error)
    }
}

impl Serialize for AppError {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

pub type Result<T> = std::result::Result<T, AppError>;

#[cfg(test)]
mod tests {
    use super::{AppError, ErrorPayload};

    #[test]
    fn error_codes_are_stable_and_distinct() {
        let cases: Vec<(AppError, &str)> = vec![
            (AppError::Offline, "offline"),
            (AppError::Integrity("sha".into()), "integrity"),
            (AppError::Package("zip-slip".into()), "package"),
            (AppError::HealthCheck("exit 1".into()), "healthcheck"),
            (
                AppError::IdempotencyConflict { key: "k".into() },
                "conflict",
            ),
            (AppError::QueueStopped, "queue_stopped"),
        ];
        let mut codes = std::collections::HashSet::new();
        for (error, expected) in cases {
            assert_eq!(error.code(), expected);
            assert!(codes.insert(error.code()), "código repetido: {}", expected);
        }
    }

    #[test]
    fn payload_keeps_code_and_message() {
        let payload = ErrorPayload::from(&AppError::IdempotencyConflict { key: "abc".into() });
        assert_eq!(payload.code, "conflict");
        assert!(payload.message.contains("abc"), "{}", payload.message);
        let json = serde_json::to_string(&AppError::Offline).unwrap();
        assert_eq!(json, "\"sin conexión con el servidor de sync\"");
    }
}

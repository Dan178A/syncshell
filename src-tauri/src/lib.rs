//! Punto de entrada de la aplicación de escritorio.
//!
//! La lógica vive en módulos independientes de Tauri (`db`, `jobs`, `update`, `sync`, `service`),
//! de modo que las pruebas no necesitan abrir una ventana ni un WebView.

pub mod clock;
pub mod commands;
pub mod db;
pub mod error;
pub mod hash;
pub mod jobs;
pub mod service;
pub mod sync;
pub mod update;

use jobs::JobSink;
use std::path::PathBuf;
use std::sync::Arc;
use tauri::{Emitter, Manager};

/// Arranca la ventana principal de Tauri.
pub fn run() {
    // `.env` local (nunca versionado); las variables ya presentes en el entorno tienen prioridad.
    let _ = dotenvy::dotenv();
    // El estado del frontend detectado por `build.rs` forma parte del crate para recompilarlo
    // cuando `ui/dist` pasa de vacío a construido.
    let _ = env!("SYNCSHELL_FRONTEND_STATE");

    tauri::Builder::default()
        .setup(|app| {
            let handle = app.handle().clone();
            let settings = build_settings(&handle)?;

            let sink_handle = handle.clone();
            let sink: JobSink = Arc::new(move |event| {
                let _ = sink_handle.emit("job://event", &event);
            });
            let state = service::AppState::new(settings, sink)?;

            match state.finish_startup() {
                Ok(Some(report)) => {
                    let _ = handle.emit("update://event", &report);
                }
                Ok(None) => {}
                Err(error) => {
                    let _ = handle.emit("update://error", error.to_string());
                }
            }

            app.manage(state);
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            commands::get_status,
            commands::enqueue_sync,
            commands::check_update,
            commands::apply_update
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}

fn build_settings(app: &tauri::AppHandle) -> Result<service::Settings, Box<dyn std::error::Error>> {
    let data_dir = match env_value("SYNCSHELL_DATA_DIR") {
        Some(value) => PathBuf::from(value),
        None => app.path().app_data_dir()?,
    };
    let install_dir = match env_value("SYNCSHELL_INSTALL_DIR") {
        Some(value) => PathBuf::from(value),
        None => data_dir.join("install"),
    };
    Ok(service::Settings::new(
        data_dir,
        install_dir,
        env_value("SYNCSHELL_SYNC_URL"),
        env_value("SYNCSHELL_MANIFEST_URL"),
    ))
}

fn env_value(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

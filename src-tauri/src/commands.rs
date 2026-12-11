//! Comandos IPC expuestos a la UI. Son deliberadamente pocos:
//! `get_status`, `enqueue_sync`, `check_update` y `apply_update`.

use crate::error::ErrorPayload;
use crate::service::{AppState, EnqueueSyncResult, StatusPayload, UpdateCheckResult};
use crate::update::InstallReport;
use tauri::State;

/// Estado completo del núcleo (base, outbox, jobs, red y actualización).
#[tauri::command(async)]
pub fn get_status(state: State<'_, AppState>) -> StatusPayload {
    state.status()
}

/// Registra un cambio de demostración y encola el trabajo de sincronización.
#[tauri::command(async)]
pub fn enqueue_sync(state: State<'_, AppState>) -> Result<EnqueueSyncResult, ErrorPayload> {
    state.enqueue_sync().map_err(ErrorPayload::from)
}

/// Consulta el manifiesto configurado y deja listo el candidato.
#[tauri::command(async)]
pub fn check_update(state: State<'_, AppState>) -> Result<UpdateCheckResult, ErrorPayload> {
    state.check_update().map_err(ErrorPayload::from)
}

/// Descarga, verifica e instala el candidato; los swaps bloqueados quedan `.pending`.
#[tauri::command(async)]
pub fn apply_update(state: State<'_, AppState>) -> Result<InstallReport, ErrorPayload> {
    state.apply_update().map_err(ErrorPayload::from)
}

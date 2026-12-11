//! Punto de entrada de la aplicación de escritorio.

/// Arranca la ventana principal de Tauri.
pub fn run() {
    // El estado del frontend detectado por `build.rs` forma parte del crate para recompilarlo
    // cuando `ui/dist` pasa de vacío a construido.
    const _FRONTEND_STATE: &str = env!("SYNCSHELL_FRONTEND_STATE");

    tauri::Builder::default()
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}

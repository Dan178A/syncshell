use std::path::Path;

fn main() {
    // Tauri incrusta el frontend en tiempo de compilación leyendo `build.frontendDist`. En un clon
    // limpio (o en un `cargo test` antes de construir la UI) ese directorio todavía no existe, así
    // que aquí se crea vacío para que el crate compile; el aviso recuerda cómo incrustar la UI real.
    let frontend_dist = Path::new(env!("CARGO_MANIFEST_DIR")).join("../ui/dist");
    let state = if frontend_dist.join("index.html").exists() {
        "built"
    } else {
        if let Err(error) = std::fs::create_dir_all(&frontend_dist) {
            panic!(
                "No se pudo crear el directorio del frontend {}: {error}",
                frontend_dist.display()
            );
        }
        println!(
            "cargo:warning=ui/dist está vacío: la UI no está construida. Ejecuta `pnpm --dir ui build` para incrustarla en el binario."
        );
        "empty"
    };

    println!("cargo:rerun-if-changed=../ui/dist");
    // El estado forma parte del entorno del crate: pasar de vacío a construido recompila la lib.
    println!("cargo:rustc-env=SYNCSHELL_FRONTEND_STATE={state}");

    tauri_build::build()
}

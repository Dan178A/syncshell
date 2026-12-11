// En compilaciones release no se muestra una ventana de consola adicional en Windows.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

fn main() {
    syncshell_lib::run();
}

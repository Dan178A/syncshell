<p align="center">
  <img src="./assets/banner.svg" alt="SyncShell Banner" width="100%" />
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Tauri-2.0_Rust-10B981?style=flat-square&logo=tauri&logoColor=0A0907" alt="Tauri 2" />
  <img src="https://img.shields.io/badge/SQLite-WAL_Outbox-0B1612?style=flat-square&logo=sqlite&logoColor=10B981" alt="SQLite" />
  <img src="https://img.shields.io/badge/Vue-3_TypeScript-0B1612?style=flat-square&logo=vuedotjs&logoColor=10B981" alt="Vue 3" />
  <img src="https://img.shields.io/badge/Go-Sync_Server-0B1612?style=flat-square&logo=go&logoColor=10B981" alt="Go" />
</p>

---

### El problema
Aplicaciones de campo (agro, clínicas rurales, puntos de venta, logística) necesitan operar sin internet estable y actualizarse sin intervención técnica. Levantar múltiples procesos pesados (Python + Node + servidores de BD) en la PC del usuario suele fallar por puertos ocupados o binarios bloqueados.

### Qué resuelve SyncShell
**SyncShell** unifica el runtime local en **un solo binario Tauri 2 (Rust) + SQLite WAL**. Maneja cola de trabajos con progreso, sincronización diferencial por *outbox* cuando vuelve la red y un **actualizador atómico** con verificación SHA-256, protección *zip-slip* y rollback automático.

---

## Arquitectura

```mermaid
flowchart TB
  UI[Vue 3 UI - Panel + App] <-->|Tauri IPC| CORE[Rust Core - Tauri 2]
  CORE --> DB[(SQLite WAL Local)]
  CORE --> JQ[Job Queue + Progreso]
  CORE --> UPD[Atomic Updater: SHA-256 + Zip-Slip Guard + Rollback]
  JQ <-->|HTTPS Deltas| SYNC[Go Sync Server]
  UPD -->|Manifest + Zip| CDN[(Releases / Object Storage)]
```

### Capacidades clave
- **Base embebida sin fricción:** SQLite en modo WAL con cola *outbox* e `idempotency_key` UUID.
- **Actualizaciones seguras:** Validación SHA-256, bloqueo de rutas relativas maliciosas (*zip-slip*) y swap de binarios `.pending` con rollback.
- **Consumo mínimo:** Sin runtimes pesados en segundo plano.

---

## Estructura del proyecto

```text
syncshell/
├─ src-tauri/            # Core Rust: SQLite, job queue y updater atómico
├─ ui/                   # Panel de control y estado en Vue 3 + TypeScript
├─ sync-server/          # Servidor ligero de sincronización en Go
└─ assets/               # Identidad visual
```

## Inicio rápido

```bash
# 1. Ejecutar tests del core Rust
cargo test --workspace

# 2. Iniciar UI Vue 3
cd ui && pnpm install && pnpm dev
```

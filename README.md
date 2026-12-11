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
**SyncShell** unifica el runtime local en **un solo binario Tauri 2 (Rust) + SQLite WAL**. Maneja una cola de trabajos con progreso, sincronización diferencial por *outbox* cuando vuelve la red y un **actualizador atómico** con verificación SHA-256, protección *zip-slip* y rollback automático.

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

### Capacidades implementadas

- **Base embebida sin fricción:** SQLite en modo WAL verificado con `PRAGMA journal_mode`; esquema `sync_outbox` con `idempotency_key` UUID v4 única, estado, intentos y marcas temporales.
- **Outbox idempotente:** reenviar la misma clave con el mismo contenido no duplica; la misma clave con otro contenido devuelve `conflict`. Los eventos `in_flight` se recuperan al reiniciar y los `failed` pueden reencolarse.
- **Cola de trabajos:** ejecución FIFO en un hilo dedicado, estados (`queued`, `running`, `succeeded`, `failed`, `canceled`), progreso monótono 0..100 y eventos `job://event` hacia la UI. Las claves de deduplicación evitan lanzar dos sincronizaciones activas.
- **Actualizador atómico:** manifiesto JSON validado, descarga con límite de tamaño, **SHA-256 comprobado antes de extraer**, extracción sin *zip-slip* (rechaza `..`, rutas absolutas, `C:\`, barras invertidas, enlaces simbólicos y entradas duplicadas), swap `.pending` para binarios bloqueados en Windows y finalización en el siguiente arranque. Si el healthcheck falla se restauran las copias de seguridad.
- **Servidor de sync en Go:** `POST /v1/sync/push` y `GET /v1/sync/pull?since=cursor` con idempotencia por clave, cursor global monótono, orden estable y almacenamiento intercambiable (memoria o JSONL).
- **Panel Vue 3:** estado de base/outbox/red, jobs con progreso en vivo, botones de sincronización y de comprobación/aplicación de actualización. En Tauri usa IPC real; en un navegador usa un puente simulado con la misma interfaz.

---

## Estructura del proyecto

```text
syncshell/
├─ src-tauri/            # Core Rust: SQLite, cola, updater, sync y comandos IPC
│  ├─ src/db.rs          # Esquema WAL + outbox idempotente
│  ├─ src/jobs.rs        # Cola FIFO con progreso y eventos
│  ├─ src/update.rs       # Manifiesto, SHA-256, zip-slip, .pending y rollback
│  ├─ src/sync.rs        # Cliente HTTP del servidor de sync
│  ├─ src/service.rs     # Estado de la app y lógica de los comandos
│  └─ capabilities/      # Capacidad mínima de la ventana
├─ ui/                   # Panel Vue 3 + TypeScript + Vite + Vitest
├─ sync-server/          # Servidor Go con push/pull idempotentes
├─ examples/             # Manifiesto de actualización de ejemplo
└─ assets/               # Identidad visual
```

---

## Requisitos

- Rust **stable** (probado con 1.100) y toolchain MSVC en Windows.
- Node **24** y pnpm **9**.
- Go **1.23+** para el servidor de sync.
- WebView2 en Windows (incluido en Windows 11).

## Inicio rápido

```bash
# 1. Tests del core Rust
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check

# 2. Servidor de sync (puerto 8187; lee variables del proceso, no carga .env)
cd sync-server
export SYNCSHELL_ADDR=:8187            # opcional, el valor por defecto ya es :8187
go test ./... -race
go run .

# 3. Panel Vue en el navegador (puerto 3107, puente simulado)
cd ui
pnpm install
pnpm dev

# 4. App de escritorio con IPC real
cd ui && pnpm build && cd ..
cargo run -p syncshell
```

Para conectar la app con el servidor local, copia `.env.example` a `.env` en la raíz y define `SYNCSHELL_SYNC_URL=http://127.0.0.1:8187`. Sin esa variable el panel funciona offline y los jobs de sync fallan con el código `offline`, conservando el evento en el outbox.

---

## Variables de entorno

| Variable | Ámbito | Descripción |
| --- | --- | --- |
| `SYNCSHELL_SYNC_URL` | App | URL base del servidor de sync (opcional). |
| `SYNCSHELL_MANIFEST_URL` | App | URL del manifiesto de actualizaciones (opcional). |
| `SYNCSHELL_DATA_DIR` | App | Directorio de datos; por defecto el de la app. |
| `SYNCSHELL_INSTALL_DIR` | App | Directorio de instalación de paquetes; por defecto `<data>/install`. |
| `SYNCSHELL_ADDR` | Servidor | Dirección de escucha; por defecto `:8187`. |
| `SYNCSHELL_STORE_FILE` | Servidor | Archivo JSONL opcional; vacío = memoria. |

Ningún valor sensible se versiona: `.env` está ignorado y `.env.example` documenta las claves.

---

## Actualizador atómico

Formato del manifiesto (`examples/manifest.example.json`):

```json
{
  "version": "0.2.0",
  "url": "https://example.com/releases/syncshell-0.2.0.zip",
  "sha256": "0000000000000000000000000000000000000000000000000000000000000000",
  "size": 1048576,
  "entry": "syncshell.exe",
  "notes": "Notas de la versión",
  "published_at": "2026-01-01T00:00:00.000Z"
}
```

Flujo de `apply_update`:

1. Descarga el paquete y comprueba el tamaño anunciado.
2. Verifica el **SHA-256 antes de extraer**; si no coincide devuelve `integrity` sin escribir nada.
3. Extrae a un staging interno validando cada entrada del zip.
4. Reemplaza archivos con `rename` atómico. Si el destino está bloqueado, escribe `<archivo>.pending` y guarda un journal.
5. Ejecuta el healthcheck (`entry` existe y no está vacío). Si falla, restaura las copias de seguridad y elimina lo nuevo.
6. En el siguiente arranque, `finish_pending_swaps` completa los `.pending` y repite el healthcheck; si falla, hace rollback a la versión anterior.

---

## API de sincronización

```http
POST /v1/sync/push
Content-Type: application/json

{
  "client_id": "syncshell-desktop",
  "events": [
    {
      "idempotency_key": "0d7a…",
      "entity": "note",
      "operation": "upsert",
      "payload": { "record_id": "r1", "note": "ejemplo" },
      "created_at": 1767744000000
    }
  ]
}
```

```json
{ "accepted": 1, "duplicates": 0, "cursor": 1 }
```

- Reenviar el mismo lote devuelve `{ "accepted": 0, "duplicates": 1, "cursor": 1 }`.
- La misma clave con otro payload devuelve **409** con `{ "error": { "code": "conflict" } }`.
- `GET /v1/sync/pull?since=1&limit=100` devuelve `{ "events": [...], "cursor": N, "has_more": bool }` en orden de cursor ascendente, sin repetir.
- `GET /healthz` responde `{ "status": "ok" }` y alimenta el indicador de red del panel.

---

## Verificación

```bash
# Rust: 43 tests (WAL, outbox, cola, updater, sync y servicio)
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check

# Go: idempotencia, cursores, concurrencia y persistencia JSONL
cd sync-server
gofmt -l . && go vet ./... && go build ./... && go test ./... -race

# UI: 17 tests de la tienda, el reductor y el puente simulado
cd ui
pnpm lint
pnpm typecheck
pnpm test
pnpm build
```

Cobertura de tests destacada:

- **Rust:** WAL activo tras reabrir; duplicados y conflictos del outbox; recuperación de `in_flight`; 80 envíos concurrentes sin pérdidas; orden FIFO y ejecución única de jobs; progreso monótono; SHA-256 rechazado antes de extraer; zip-slip con `../`, rutas absolutas, `C:\` y barras invertidas sin escrituras fuera del destino; archivo bloqueado en Windows → `.pending` → swap al reiniciar; rollback con healthcheck fallido.
- **Go:** push idempotente, lote con claves repetidas, conflicto atómico, paginación por cursor sin repeticiones, 64 pushes concurrentes y persistencia JSONL tras reabrir.
- **UI:** reducción de eventos (estados, progreso monótono, terminales inmutables), errores normalizados, tienda con suscripción/desuscripción y puente simulado de extremo a extremo.

## Integración continua

`.github/workflows/ci.yml` ejecuta tres jobs en cada push a `main`:

- **Rust** (`windows-latest`): `cargo fmt --check`, `cargo clippy -D warnings` y `cargo test --workspace`.
- **sync-server** (`ubuntu-latest`): `gofmt`, `go vet`, `go build` y `go test -race`.
- **UI** (`ubuntu-latest`): `pnpm install --frozen-lockfile`, lint, typecheck, tests y build.

## Estado

| Área | Estado |
| --- | --- |
| SQLite WAL + outbox idempotente | ✅ implementado y probado |
| Cola de jobs con progreso y eventos | ✅ implementado y probado |
| Actualizador SHA-256 + zip-slip + `.pending` + rollback | ✅ implementado y probado |
| Servidor Go push/pull idempotente | ✅ implementado y probado |
| Panel Vue 3 con IPC real y puente simulado | ✅ implementado y probado |
| CI con lint, typecheck y tests | ✅ configurado |

El healthcheck por defecto comprueba que el ejecutable declarado en `entry` exista y no esté vacío. Para ejecutar el binario y validar su salida se puede usar la variante `HealthCheck::Command` desde el core.

## Licencia

Uso libre como plantilla base. Los datos de ejemplo son sintéticos.

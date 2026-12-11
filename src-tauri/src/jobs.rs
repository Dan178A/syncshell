//! Cola de trabajos asíncrona con orden FIFO, progreso 0..100 y eventos observables.
//!
//! El productor encola; un único hilo trabajador ejecuta un job cada vez en orden de llegada. Cada
//! job se entrega exactamente una vez al manejador. El progreso solo avanza (nunca retrocede) y
//! cada transición emite un [`JobEvent`] que la UI consume. Los jobs con `dedupe_key` activa no se
//! duplican: encolar de nuevo devuelve el identificador existente.

use crate::clock;
use crate::error::{AppError, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// Estado de un trabajo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Queued,
    Running,
    Succeeded,
    Failed,
    Canceled,
}

impl JobStatus {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Canceled)
    }
}

/// Descripción inmutable de un trabajo entregada al manejador.
#[derive(Debug, Clone, PartialEq)]
pub struct JobSpec {
    pub id: u64,
    pub kind: String,
    pub dedupe_key: Option<String>,
    pub payload: Value,
    pub created_at: i64,
}

/// Vista serializable del trabajo para el panel.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobSnapshot {
    pub id: u64,
    pub kind: String,
    pub dedupe_key: Option<String>,
    pub status: JobStatus,
    pub progress: u8,
    pub attempts: u32,
    pub error: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

/// Evento emitido hacia la UI en cada transición.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum JobEvent {
    Queued { job: JobSnapshot },
    Started { id: u64, kind: String },
    Progress { id: u64, progress: u8 },
    Succeeded { id: u64, progress: u8 },
    Failed { id: u64, error: String },
    Canceled { id: u64 },
}

/// Resultado de encolar (indica si se reutilizó un job activo con la misma clave).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnqueueResult {
    pub id: u64,
    pub duplicate: bool,
}

/// Función que ejecuta un job. Recibe un reportero de progreso (0..100).
pub type JobHandler = Arc<dyn Fn(&JobSpec, &dyn Fn(u8)) -> Result<()> + Send + Sync>;
/// Destino de eventos (Tauri o un recolector en pruebas).
pub type JobSink = Arc<dyn Fn(JobEvent) + Send + Sync>;

struct QueueInner {
    state: Mutex<QueueState>,
    changed: Condvar,
    handler: JobHandler,
    sink: JobSink,
}

struct QueueState {
    next_id: u64,
    jobs: BTreeMap<u64, JobSnapshot>,
    payloads: HashMap<u64, Value>,
    pending: VecDeque<u64>,
    active_dedupe: HashMap<String, u64>,
    running: Option<u64>,
    stopped: bool,
}

impl QueueState {
    fn is_idle(&self) -> bool {
        self.pending.is_empty() && self.running.is_none()
    }
}

/// Cola de trabajos con un hilo trabajador propio.
pub struct JobQueue {
    inner: Arc<QueueInner>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl JobQueue {
    /// Crea la cola y arranca el hilo trabajador.
    pub fn start(handler: JobHandler, sink: JobSink) -> Self {
        let inner = Arc::new(QueueInner {
            state: Mutex::new(QueueState {
                next_id: 1,
                jobs: BTreeMap::new(),
                payloads: HashMap::new(),
                pending: VecDeque::new(),
                active_dedupe: HashMap::new(),
                running: None,
                stopped: false,
            }),
            changed: Condvar::new(),
            handler,
            sink,
        });
        let worker_inner = Arc::clone(&inner);
        let worker = thread::Builder::new()
            .name("syncshell-jobs".to_owned())
            .spawn(move || worker_loop(worker_inner))
            .expect("no se pudo arrancar el hilo de la cola de trabajos");
        Self {
            inner,
            worker: Mutex::new(Some(worker)),
        }
    }

    /// Encola un trabajo nuevo.
    pub fn enqueue(&self, kind: impl Into<String>, payload: Value) -> Result<u64> {
        Ok(self.enqueue_inner(kind.into(), payload, None).id)
    }

    /// Encola sin duplicar mientras exista un job activo con la misma `dedupe_key`.
    pub fn enqueue_unique(
        &self,
        kind: impl Into<String>,
        payload: Value,
        dedupe_key: impl Into<String>,
    ) -> Result<EnqueueResult> {
        Ok(self.enqueue_inner(kind.into(), payload, Some(dedupe_key.into())))
    }

    fn enqueue_inner(
        &self,
        kind: String,
        payload: Value,
        dedupe_key: Option<String>,
    ) -> EnqueueResult {
        let mut state = self.lock();
        if state.stopped {
            return EnqueueResult {
                id: 0,
                duplicate: true,
            };
        }
        if let Some(key) = &dedupe_key {
            if let Some(existing) = state.active_dedupe.get(key) {
                return EnqueueResult {
                    id: *existing,
                    duplicate: true,
                };
            }
        }

        let id = state.next_id;
        state.next_id += 1;
        let now = clock::now_millis();
        let snapshot = JobSnapshot {
            id,
            kind,
            dedupe_key: dedupe_key.clone(),
            status: JobStatus::Queued,
            progress: 0,
            attempts: 0,
            error: None,
            created_at: now,
            updated_at: now,
        };
        state.jobs.insert(id, snapshot.clone());
        state.payloads.insert(id, payload);
        state.pending.push_back(id);
        if let Some(key) = dedupe_key {
            state.active_dedupe.insert(key, id);
        }
        drop(state);

        (self.inner.sink)(JobEvent::Queued { job: snapshot });
        self.inner.changed.notify_all();
        EnqueueResult {
            id,
            duplicate: false,
        }
    }

    /// Variante que falla con [`AppError::QueueStopped`] en lugar de devolver un id nulo.
    pub fn try_enqueue(&self, kind: impl Into<String>, payload: Value) -> Result<u64> {
        self.ensure_running()?;
        self.enqueue(kind, payload)
    }

    /// Variante de `enqueue_unique` que falla si la cola está detenida.
    pub fn try_enqueue_unique(
        &self,
        kind: impl Into<String>,
        payload: Value,
        dedupe_key: impl Into<String>,
    ) -> Result<EnqueueResult> {
        self.ensure_running()?;
        self.enqueue_unique(kind, payload, dedupe_key)
    }

    fn ensure_running(&self) -> Result<()> {
        let state = self.lock();
        if state.stopped {
            Err(AppError::QueueStopped)
        } else {
            Ok(())
        }
    }

    /// Copia del estado de un trabajo.
    pub fn snapshot(&self, id: u64) -> Option<JobSnapshot> {
        self.lock().jobs.get(&id).cloned()
    }

    /// Todos los trabajos ordenados por identificador.
    pub fn jobs(&self) -> Vec<JobSnapshot> {
        self.lock().jobs.values().cloned().collect()
    }

    /// Número de trabajos en un estado.
    pub fn count(&self, status: JobStatus) -> usize {
        self.lock()
            .jobs
            .values()
            .filter(|job| job.status == status)
            .count()
    }

    /// Espera a que no queden trabajos pendientes ni en ejecución. Devuelve `false` si vence el plazo.
    pub fn wait_until_idle(&self, timeout: Duration) -> bool {
        let state = self.lock();
        let (state, result) = self
            .inner
            .changed
            .wait_timeout_while(state, timeout, |state| !state.stopped && !state.is_idle())
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let idle = state.stopped || state.is_idle();
        drop(state);
        let _ = result;
        idle
    }

    /// Detiene el hilo trabajador. Los trabajos aún en cola quedan cancelados.
    pub fn stop(&self) {
        let canceled = {
            let mut state = self.lock();
            if state.stopped {
                Vec::new()
            } else {
                state.stopped = true;
                let pending: Vec<u64> = state.pending.drain(..).collect();
                let mut canceled = Vec::with_capacity(pending.len());
                for id in pending {
                    if let Some(job) = state.jobs.get_mut(&id) {
                        job.status = JobStatus::Canceled;
                        job.updated_at = clock::now_millis();
                        canceled.push(id);
                    }
                    if let Some(key) = state.jobs.get(&id).and_then(|job| job.dedupe_key.clone()) {
                        state.active_dedupe.remove(&key);
                    }
                }
                self.inner.changed.notify_all();
                canceled
            }
        };
        for id in canceled {
            (self.inner.sink)(JobEvent::Canceled { id });
        }
        if let Some(worker) = self
            .worker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            let _ = worker.join();
        }
    }

    /// `true` si la cola ya no acepta trabajos.
    pub fn is_stopped(&self) -> bool {
        self.lock().stopped
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, QueueState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Drop for JobQueue {
    fn drop(&mut self) {
        self.stop();
    }
}

fn worker_loop(inner: Arc<QueueInner>) {
    loop {
        let spec = {
            let mut state = inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            loop {
                if state.stopped {
                    return;
                }
                if let Some(id) = state.pending.pop_front() {
                    let now = clock::now_millis();
                    let payload = state.payloads.get(&id).cloned().unwrap_or(Value::Null);
                    let (kind, dedupe_key, created_at) = match state.jobs.get_mut(&id) {
                        Some(job) => {
                            job.status = JobStatus::Running;
                            job.attempts += 1;
                            job.updated_at = now;
                            (job.kind.clone(), job.dedupe_key.clone(), job.created_at)
                        }
                        None => continue,
                    };
                    state.running = Some(id);
                    break JobSpec {
                        id,
                        kind,
                        dedupe_key,
                        payload,
                        created_at,
                    };
                }
                state = inner
                    .changed
                    .wait(state)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
        };

        (inner.sink)(JobEvent::Started {
            id: spec.id,
            kind: spec.kind.clone(),
        });

        let reporter = |progress: u8| report_progress(&inner, spec.id, progress);
        let outcome = (inner.handler)(&spec, &reporter);

        let event;
        {
            let mut state = inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let (dedupe_key, built_event) = match state.jobs.get_mut(&spec.id) {
                Some(job) => {
                    job.updated_at = clock::now_millis();
                    let built = match outcome {
                        Ok(()) => {
                            job.status = JobStatus::Succeeded;
                            job.progress = 100;
                            job.error = None;
                            JobEvent::Succeeded {
                                id: spec.id,
                                progress: 100,
                            }
                        }
                        Err(error) => {
                            job.status = JobStatus::Failed;
                            let message = error.to_string();
                            job.error = Some(message.clone());
                            JobEvent::Failed {
                                id: spec.id,
                                error: message,
                            }
                        }
                    };
                    (job.dedupe_key.clone(), built)
                }
                None => (None, JobEvent::Canceled { id: spec.id }),
            };
            if let Some(key) = dedupe_key {
                state.active_dedupe.remove(&key);
            }
            state.payloads.remove(&spec.id);
            state.running = None;
            inner.changed.notify_all();
            event = built_event;
        }
        (inner.sink)(event);
    }
}

fn report_progress(inner: &Arc<QueueInner>, id: u64, progress: u8) {
    let event = {
        let mut state = inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let job = match state.jobs.get_mut(&id) {
            Some(job) => job,
            None => return,
        };
        let clamped = progress.min(100);
        if clamped <= job.progress {
            return;
        }
        job.progress = clamped;
        job.updated_at = clock::now_millis();
        JobEvent::Progress {
            id,
            progress: clamped,
        }
    };
    (inner.sink)(event);
}

#[cfg(test)]
mod tests {
    use super::{JobEvent, JobQueue, JobStatus};
    use crate::error::AppError;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    fn collector() -> (Arc<Mutex<Vec<JobEvent>>>, super::JobSink) {
        let events = Arc::new(Mutex::new(Vec::new()));
        let sink_events = Arc::clone(&events);
        let sink: super::JobSink = Arc::new(move |event| sink_events.lock().unwrap().push(event));
        (events, sink)
    }

    fn queue_with<F>(handler: F) -> (JobQueue, Arc<Mutex<Vec<JobEvent>>>)
    where
        F: Fn(&super::JobSpec, &dyn Fn(u8)) -> crate::error::Result<()> + Send + Sync + 'static,
    {
        let (events, sink) = collector();
        (JobQueue::start(Arc::new(handler), sink), events)
    }

    #[test]
    fn runs_in_fifo_order_once_each_and_reports_progress() {
        let order = Arc::new(Mutex::new(Vec::new()));
        let order_handler = Arc::clone(&order);
        let (queue, events) = queue_with(move |spec, report| {
            order_handler.lock().unwrap().push(spec.id);
            report(10);
            report(55);
            Ok(())
        });
        for index in 0..3 {
            queue.enqueue("demo", json!({ "index": index })).unwrap();
        }
        assert!(queue.wait_until_idle(Duration::from_secs(5)));

        assert_eq!(*order.lock().unwrap(), vec![1, 2, 3]);
        assert_eq!(queue.count(JobStatus::Succeeded), 3);
        assert!(queue.jobs().iter().all(|job| job.progress == 100));

        let events = events.lock().unwrap();
        let queued = events
            .iter()
            .filter(|event| matches!(event, JobEvent::Queued { .. }))
            .count();
        let started = events
            .iter()
            .filter(|event| matches!(event, JobEvent::Started { .. }))
            .count();
        let succeeded = events
            .iter()
            .filter(|event| matches!(event, JobEvent::Succeeded { .. }))
            .count();
        assert_eq!((queued, started, succeeded), (3, 3, 3));
        let progresses: Vec<u8> = events
            .iter()
            .filter_map(|event| match event {
                JobEvent::Progress { progress, .. } => Some(*progress),
                _ => None,
            })
            .collect();
        assert_eq!(progresses, vec![10, 55, 10, 55, 10, 55]);
    }

    #[test]
    fn failures_are_captured_and_do_not_stop_the_queue() {
        let (queue, events) = queue_with(|spec, _report| {
            if spec.id == 2 {
                Err(AppError::Invalid("fallo simulado".to_owned()))
            } else {
                Ok(())
            }
        });
        for _ in 0..3 {
            queue.enqueue("demo", json!({})).unwrap();
        }
        assert!(queue.wait_until_idle(Duration::from_secs(5)));
        assert_eq!(queue.snapshot(1).unwrap().status, JobStatus::Succeeded);
        assert_eq!(queue.snapshot(2).unwrap().status, JobStatus::Failed);
        assert!(queue
            .snapshot(2)
            .unwrap()
            .error
            .unwrap()
            .contains("fallo simulado"));
        assert_eq!(queue.snapshot(3).unwrap().status, JobStatus::Succeeded);
        let events = events.lock().unwrap();
        assert!(events
            .iter()
            .any(|event| matches!(event, JobEvent::Failed { id: 2, error } if error.contains("fallo simulado"))));
    }

    #[test]
    fn progress_never_regresses_and_is_clamped() {
        let (queue, events) = queue_with(|_spec, report| {
            report(150);
            report(20);
            report(80);
            Ok(())
        });
        queue.enqueue("demo", json!({})).unwrap();
        assert!(queue.wait_until_idle(Duration::from_secs(5)));
        let progresses: Vec<u8> = events
            .lock()
            .unwrap()
            .iter()
            .filter_map(|event| match event {
                JobEvent::Progress { progress, .. } => Some(*progress),
                _ => None,
            })
            .collect();
        assert_eq!(progresses, vec![100]);
        assert_eq!(queue.snapshot(1).unwrap().progress, 100);
    }

    #[test]
    fn dedupe_key_prevents_duplicate_active_jobs() {
        let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let gate_handler = Arc::clone(&gate);
        let (queue, _events) = queue_with(move |_spec, _report| {
            let (lock, changed) = &*gate_handler;
            let mut open = lock.lock().unwrap();
            while !*open {
                open = changed.wait(open).unwrap();
            }
            Ok(())
        });
        let first = queue
            .enqueue_unique("sync_push", json!({}), "sync")
            .unwrap();
        let duplicate = queue
            .enqueue_unique("sync_push", json!({}), "sync")
            .unwrap();
        assert_eq!(first.id, duplicate.id);
        assert!(duplicate.duplicate);
        {
            let (lock, changed) = &*gate;
            *lock.lock().unwrap() = true;
            changed.notify_all();
        }
        assert!(queue.wait_until_idle(Duration::from_secs(5)));
        let again = queue
            .enqueue_unique("sync_push", json!({}), "sync")
            .unwrap();
        assert!(!again.duplicate);
        assert_ne!(again.id, first.id);
    }

    #[test]
    fn payload_reaches_the_handler() {
        let seen = Arc::new(Mutex::new(None));
        let seen_handler = Arc::clone(&seen);
        let (queue, _events) = queue_with(move |spec, _report| {
            *seen_handler.lock().unwrap() = Some(spec.payload.clone());
            Ok(())
        });
        queue.enqueue("demo", json!({ "record_id": "r1" })).unwrap();
        assert!(queue.wait_until_idle(Duration::from_secs(5)));
        assert_eq!(
            seen.lock().unwrap().clone(),
            Some(json!({ "record_id": "r1" }))
        );
    }

    #[test]
    fn stopped_queue_rejects_and_cancels_pending_jobs() {
        let counter = Arc::new(AtomicUsize::new(0));
        let handler_counter = Arc::clone(&counter);
        let (queue, _events) = queue_with(move |_spec, _report| {
            handler_counter.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(10));
            Ok(())
        });
        for _ in 0..4 {
            queue.enqueue("demo", json!({})).unwrap();
        }
        queue.stop();
        assert!(queue.is_stopped());
        assert!(matches!(
            queue.try_enqueue("demo", json!({})),
            Err(AppError::QueueStopped)
        ));
        assert!(
            counter.load(Ordering::SeqCst) <= 1,
            "el trabajador ejecutó trabajos tras detenerse"
        );
        assert!(queue
            .jobs()
            .iter()
            .all(|job| matches!(job.status, JobStatus::Succeeded | JobStatus::Canceled)));
    }
}

/** Contratos compartidos entre el panel, el puente simulado y el IPC de Tauri. */

export type JobStatus = 'queued' | 'running' | 'succeeded' | 'failed' | 'canceled';

export interface JobView {
  id: number;
  kind: string;
  dedupeKey: string | null;
  status: JobStatus;
  progress: number;
  attempts: number;
  error: string | null;
  createdAt: number;
  updatedAt: number;
}

export type JobEvent =
  | { type: 'queued'; job: JobView }
  | { type: 'started'; id: number; kind: string }
  | { type: 'progress'; id: number; progress: number }
  | { type: 'succeeded'; id: number; progress: number }
  | { type: 'failed'; id: number; error: string }
  | { type: 'canceled'; id: number };

export interface DatabaseStatus {
  path: string;
  journalMode: string;
  wal: boolean;
}

export interface OutboxSummary {
  pending: number;
  failed: number;
  synced: number;
  lastCursor: number;
  localRecords: number;
}

export interface NetworkStatus {
  online: boolean;
  server: string | null;
}

export interface UpdateStatus {
  currentVersion: string;
  candidateVersion: string | null;
  pendingSwap: boolean;
}

export interface StatusPayload {
  version: string;
  database: DatabaseStatus;
  outbox: OutboxSummary;
  network: NetworkStatus;
  update: UpdateStatus;
  jobs: JobView[];
  queueStopped: boolean;
}

export interface EnqueueSyncResult {
  jobId: number;
  duplicateJob: boolean;
  idempotencyKey: string;
}

export interface UpdateCheckResult {
  available: boolean;
  currentVersion: string;
  version: string | null;
  notes: string | null;
  size: number | null;
  publishedAt: string | null;
}

export interface InstallReport {
  version: string;
  installed: string[];
  pending: string[];
  deferred: boolean;
  healthcheckPassed: boolean;
}

/** Error normalizado que cruza el IPC como `{ code, message }`. */
export interface ShellError {
  code: string;
  message: string;
}

export interface ShellBridge {
  readonly mode: 'tauri' | 'mock';
  getStatus(): Promise<StatusPayload>;
  enqueueSync(): Promise<EnqueueSyncResult>;
  checkUpdate(): Promise<UpdateCheckResult>;
  applyUpdate(): Promise<InstallReport>;
  onJobEvent(listener: (event: JobEvent) => void): Promise<() => void>;
  onUpdateEvent(listener: (report: InstallReport) => void): Promise<() => void>;
}

import { reduceJobEvent } from '../domain/jobReducer';
import type {
  EnqueueSyncResult,
  InstallReport,
  JobEvent,
  JobView,
  ShellBridge,
  StatusPayload,
  UpdateCheckResult,
} from './types';

export interface MockOptions {
  autoRun?: boolean;
  stepDelayMs?: number;
  now?: () => number;
}

export interface MockBridge extends ShellBridge {
  readonly mode: 'mock';
  emitJobEvent(event: JobEvent): void;
  setOnline(online: boolean): void;
  snapshot(): StatusPayload;
}

/** Puente simulado para navegador y pruebas: misma forma que el IPC real. */
export function createMockBridge(options: MockOptions = {}): MockBridge {
  const autoRun = options.autoRun ?? true;
  const stepDelay = options.stepDelayMs ?? 40;
  const now = options.now ?? (() => Date.now());

  let nextJobId = 0;
  let serverCursor = 0;
  let jobs: JobView[] = [];
  let candidate: UpdateCheckResult | null = null;

  const jobListeners = new Set<(event: JobEvent) => void>();
  const updateListeners = new Set<(report: InstallReport) => void>();

  const status: StatusPayload = {
    version: '0.1.0',
    database: { path: ':memory: · vista previa del navegador', journalMode: 'wal', wal: true },
    outbox: { pending: 0, failed: 0, synced: 0, lastCursor: 0, localRecords: 0 },
    network: { online: true, server: 'simulado://local' },
    update: { currentVersion: '0.1.0', candidateVersion: null, pendingSwap: false },
    jobs: [],
    queueStopped: false,
  };

  function emit(event: JobEvent): void {
    jobs = reduceJobEvent(jobs, event);
    for (const listener of jobListeners) {
      listener(event);
    }
  }

  function schedule(jobId: number): void {
    const steps = [25, 60, 100];
    steps.forEach((progress, index) => {
      setTimeout(() => {
        const job = jobs.find((candidateJob) => candidateJob.id === jobId);
        if (job && (job.status === 'queued' || job.status === 'running')) {
          emit({ type: 'progress', id: jobId, progress });
        }
      }, stepDelay * (index + 1));
    });
    setTimeout(() => {
      const job = jobs.find((candidateJob) => candidateJob.id === jobId);
      if (!job || job.status === 'failed' || job.status === 'canceled') {
        return;
      }
      emit({ type: 'succeeded', id: jobId, progress: 100 });
      status.outbox.pending = Math.max(0, status.outbox.pending - 1);
      status.outbox.synced += 1;
      serverCursor += 1;
      status.outbox.lastCursor = serverCursor;
    }, stepDelay * (steps.length + 1));
  }

  const bridge: MockBridge = {
    mode: 'mock',

    async getStatus(): Promise<StatusPayload> {
      return {
        ...status,
        database: { ...status.database },
        outbox: { ...status.outbox },
        network: { ...status.network },
        update: { ...status.update },
        jobs: jobs.map((job) => ({ ...job })),
      };
    },

    async enqueueSync(): Promise<EnqueueSyncResult> {
      const active = jobs.find(
        (job) => job.dedupeKey === 'sync_push' && (job.status === 'queued' || job.status === 'running'),
      );
      if (active) {
        return { jobId: active.id, duplicateJob: true, idempotencyKey: `mock-${active.id}` };
      }
      nextJobId += 1;
      const job: JobView = {
        id: nextJobId,
        kind: 'sync_push',
        dedupeKey: 'sync_push',
        status: 'queued',
        progress: 0,
        attempts: 0,
        error: null,
        createdAt: now(),
        updatedAt: now(),
      };
      status.outbox.pending += 1;
      emit({ type: 'queued', job });
      if (autoRun) {
        schedule(job.id);
      }
      return { jobId: job.id, duplicateJob: false, idempotencyKey: `mock-${job.id}-${now()}` };
    },

    async checkUpdate(): Promise<UpdateCheckResult> {
      candidate = {
        available: true,
        currentVersion: status.update.currentVersion,
        version: '0.2.0',
        notes: 'Versión simulada con mejoras de sincronización.',
        size: 4096,
        publishedAt: '2026-01-01T00:00:00.000Z',
      };
      status.update.candidateVersion = candidate.version;
      return { ...candidate };
    },

    async applyUpdate(): Promise<InstallReport> {
      if (!candidate || !candidate.version) {
        throw Object.assign(new Error('no hay una actualización comprobada'), {
          code: 'no_update_candidate',
        });
      }
      const report: InstallReport = {
        version: candidate.version,
        installed: ['syncshell.exe', 'ui/index.html'],
        pending: [],
        deferred: false,
        healthcheckPassed: true,
      };
      status.update.currentVersion = report.version;
      status.update.candidateVersion = null;
      candidate = null;
      for (const listener of updateListeners) {
        listener(report);
      }
      return report;
    },

    async onJobEvent(listener: (event: JobEvent) => void): Promise<() => void> {
      jobListeners.add(listener);
      return () => {
        jobListeners.delete(listener);
      };
    },

    async onUpdateEvent(listener: (report: InstallReport) => void): Promise<() => void> {
      updateListeners.add(listener);
      return () => {
        updateListeners.delete(listener);
      };
    },

    emitJobEvent(event: JobEvent): void {
      emit(event);
    },

    setOnline(online: boolean): void {
      status.network.online = online;
    },

    snapshot(): StatusPayload {
      return {
        ...status,
        database: { ...status.database },
        outbox: { ...status.outbox },
        network: { ...status.network },
        update: { ...status.update },
        jobs: jobs.map((job) => ({ ...job })),
      };
    },
  };

  return bridge;
}

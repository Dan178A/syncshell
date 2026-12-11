import { computed, reactive } from 'vue';
import type {
  EnqueueSyncResult,
  InstallReport,
  JobEvent,
  JobView,
  ShellBridge,
  ShellError,
  StatusPayload,
  UpdateCheckResult,
} from '../bridge/types';
import { normalizeError } from '../bridge/errors';
import { mergeJobs, reduceJobEvent } from '../domain/jobReducer';

export interface PanelState {
  connected: boolean;
  loading: boolean;
  error: ShellError | null;
  status: StatusPayload | null;
  jobs: JobView[];
  update: UpdateCheckResult | null;
  report: InstallReport | null;
  message: string;
}

/**
 * Tienda del panel: estado reactivo, reducción de eventos y acciones.
 * No depende de un componente ni de Vue Router; se prueba directamente con vitest.
 */
export function createPanelStore(bridge: ShellBridge) {
  const state = reactive<PanelState>({
    connected: false,
    loading: false,
    error: null,
    status: null,
    jobs: [],
    update: null,
    report: null,
    message: '',
  });

  let unsubscribeJobs: (() => void) | null = null;
  let unsubscribeUpdates: (() => void) | null = null;
  let started = false;

  const activeJobs = computed(() =>
    state.jobs.filter((job) => job.status === 'queued' || job.status === 'running'),
  );
  const pendingOutbox = computed(() => state.status?.outbox.pending ?? 0);
  const failedJobs = computed(() => state.jobs.filter((job) => job.status === 'failed'));

  async function refresh(): Promise<void> {
    try {
      const status = await bridge.getStatus();
      state.status = status;
      state.jobs = mergeJobs(status.jobs);
      state.connected = true;
      state.error = null;
    } catch (error) {
      state.connected = false;
      state.error = normalizeError(error);
    }
  }

  function applyJobEvent(event: JobEvent): void {
    state.jobs = reduceJobEvent(state.jobs, event);
    if (event.type === 'succeeded' || event.type === 'failed' || event.type === 'canceled') {
      void refresh();
    }
  }

  async function start(): Promise<void> {
    if (started) {
      return;
    }
    started = true;
    unsubscribeJobs = await bridge.onJobEvent(applyJobEvent);
    unsubscribeUpdates = await bridge.onUpdateEvent((report) => {
      state.report = report;
      state.message = report.deferred
        ? `Actualización ${report.version} instalada; quedan ${report.pending.length} archivos .pending`
        : `Actualización ${report.version} aplicada y verificada`;
      void refresh();
    });
    await refresh();
  }

  async function stop(): Promise<void> {
    unsubscribeJobs?.();
    unsubscribeUpdates?.();
    unsubscribeJobs = null;
    unsubscribeUpdates = null;
    started = false;
  }

  async function withBusy<T>(action: () => Promise<T>): Promise<T | undefined> {
    state.loading = true;
    state.error = null;
    try {
      return await action();
    } catch (error) {
      state.error = normalizeError(error);
      return undefined;
    } finally {
      state.loading = false;
    }
  }

  async function enqueueSync(): Promise<EnqueueSyncResult | undefined> {
    return withBusy(async () => {
      const result = await bridge.enqueueSync();
      state.message = result.duplicateJob
        ? `La sincronización #${result.jobId} ya estaba en curso`
        : `Sincronización encolada (#${result.jobId})`;
      await refresh();
      return result;
    });
  }

  async function checkUpdate(): Promise<UpdateCheckResult | undefined> {
    return withBusy(async () => {
      const result = await bridge.checkUpdate();
      state.update = result;
      state.message = result.available
        ? `Actualización ${result.version} disponible`
        : 'No hay actualizaciones disponibles';
      await refresh();
      return result;
    });
  }

  async function applyUpdate(): Promise<InstallReport | undefined> {
    return withBusy(async () => {
      const report = await bridge.applyUpdate();
      state.report = report;
      state.update = null;
      state.message = report.deferred
        ? `Instalación parcial: ${report.pending.length} archivos se completarán al reiniciar`
        : `Actualización ${report.version} instalada`;
      await refresh();
      return report;
    });
  }

  return {
    state,
    activeJobs,
    pendingOutbox,
    failedJobs,
    start,
    stop,
    refresh,
    enqueueSync,
    checkUpdate,
    applyUpdate,
    applyJobEvent,
  };
}

export type PanelStore = ReturnType<typeof createPanelStore>;

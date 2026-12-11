import { invoke } from '@tauri-apps/api/core';
import { listen } from '@tauri-apps/api/event';
import { normalizeError } from './errors';
import type {
  EnqueueSyncResult,
  InstallReport,
  JobEvent,
  ShellBridge,
  StatusPayload,
  UpdateCheckResult,
} from './types';

async function call<T>(command: string): Promise<T> {
  try {
    return await invoke<T>(command);
  } catch (error) {
    throw normalizeError(error);
  }
}

/** Puente real: los cuatro comandos IPC y los eventos de Tauri. */
export function createTauriBridge(): ShellBridge {
  return {
    mode: 'tauri',
    getStatus: () => call<StatusPayload>('get_status'),
    enqueueSync: () => call<EnqueueSyncResult>('enqueue_sync'),
    checkUpdate: () => call<UpdateCheckResult>('check_update'),
    applyUpdate: () => call<InstallReport>('apply_update'),
    async onJobEvent(listener: (event: JobEvent) => void) {
      return listen<JobEvent>('job://event', (event) => listener(event.payload));
    },
    async onUpdateEvent(listener: (report: InstallReport) => void) {
      return listen<InstallReport>('update://event', (event) => listener(event.payload));
    },
  };
}

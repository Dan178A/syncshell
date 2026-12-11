import { afterEach, describe, expect, it, vi } from 'vitest';
import { createMockBridge } from '../bridge/mock';
import { createPanelStore } from './panel';

describe('createPanelStore', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it('arranca, se suscribe a eventos y reduce el progreso', async () => {
    const bridge = createMockBridge({ autoRun: false });
    const store = createPanelStore(bridge);
    await store.start();
    expect(store.state.connected).toBe(true);
    expect(store.state.status?.database.wal).toBe(true);

    await store.enqueueSync();
    expect(store.state.jobs).toHaveLength(1);
    expect(store.state.jobs[0].status).toBe('queued');
    expect(store.activeJobs.value).toHaveLength(1);
    expect(store.pendingOutbox.value).toBe(1);

    bridge.emitJobEvent({ type: 'started', id: 1, kind: 'sync_push' });
    bridge.emitJobEvent({ type: 'progress', id: 1, progress: 42 });
    expect(store.state.jobs[0].status).toBe('running');
    expect(store.state.jobs[0].progress).toBe(42);

    await store.stop();
    const before = store.state.jobs[0].progress;
    bridge.emitJobEvent({ type: 'progress', id: 1, progress: 90 });
    expect(store.state.jobs[0].progress).toBe(before);
  });

  it('expone el error de una acción fallida sin romper la tienda', async () => {
    const bridge = createMockBridge({ autoRun: false });
    bridge.enqueueSync = async () => {
      throw Object.assign(new Error('sin red'), { code: 'offline' });
    };
    const store = createPanelStore(bridge);
    await store.start();
    const result = await store.enqueueSync();
    expect(result).toBeUndefined();
    expect(store.state.error).toEqual({ code: 'offline', message: 'sin red' });
    expect(store.state.loading).toBe(false);
    await store.stop();
  });

  it('marca desconectado si get_status falla', async () => {
    const bridge = createMockBridge();
    bridge.getStatus = async () => {
      throw Object.assign(new Error('base bloqueada'), { code: 'database' });
    };
    const store = createPanelStore(bridge);
    await store.refresh();
    expect(store.state.connected).toBe(false);
    expect(store.state.error).toEqual({ code: 'database', message: 'base bloqueada' });
    await store.stop();
  });

  it('comprueba y aplica la actualización a través del puente', async () => {
    const bridge = createMockBridge({ autoRun: false });
    const store = createPanelStore(bridge);
    await store.start();
    const check = await store.checkUpdate();
    expect(check?.available).toBe(true);
    expect(store.state.update?.version).toBe('0.2.0');
    const report = await store.applyUpdate();
    expect(report?.version).toBe('0.2.0');
    expect(store.state.report?.healthcheckPassed).toBe(true);
    expect(store.state.message).toContain('instalada');
    await store.stop();
  });
});

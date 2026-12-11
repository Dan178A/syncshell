import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createMockBridge } from './mock';
import type { JobEvent } from './types';

describe('createMockBridge', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('simula la cola hasta completar el trabajo y actualizar el outbox', async () => {
    const bridge = createMockBridge({ stepDelayMs: 10 });
    const events: JobEvent[] = [];
    const unsubscribe = await bridge.onJobEvent((event) => events.push(event));

    const result = await bridge.enqueueSync();
    expect(result.duplicateJob).toBe(false);
    expect((await bridge.getStatus()).outbox.pending).toBe(1);

    await vi.advanceTimersByTimeAsync(60);
    const status = await bridge.getStatus();
    expect(status.jobs).toHaveLength(1);
    expect(status.jobs[0].status).toBe('succeeded');
    expect(status.jobs[0].progress).toBe(100);
    expect(status.outbox.pending).toBe(0);
    expect(status.outbox.synced).toBe(1);
    expect(status.outbox.lastCursor).toBe(1);
    expect(events.map((event) => event.type)).toEqual([
      'queued',
      'progress',
      'progress',
      'progress',
      'succeeded',
    ]);

    unsubscribe();
    const emitted = events.length;
    await vi.advanceTimersByTimeAsync(100);
    expect(events.length).toBe(emitted);
  });

  it('no duplica una sincronización activa', async () => {
    const bridge = createMockBridge({ autoRun: false });
    const first = await bridge.enqueueSync();
    const second = await bridge.enqueueSync();
    expect(second.duplicateJob).toBe(true);
    expect(second.jobId).toBe(first.jobId);
    expect((await bridge.getStatus()).outbox.pending).toBe(1);
  });

  it('comprueba y aplica una actualización simulada', async () => {
    const bridge = createMockBridge({ autoRun: false });
    await expect(bridge.applyUpdate()).rejects.toMatchObject({ code: 'no_update_candidate' });

    const check = await bridge.checkUpdate();
    expect(check.available).toBe(true);
    expect(check.version).toBe('0.2.0');
    expect((await bridge.getStatus()).update.candidateVersion).toBe('0.2.0');

    const report = await bridge.applyUpdate();
    expect(report.healthcheckPassed).toBe(true);
    expect(report.version).toBe('0.2.0');
    const status = await bridge.getStatus();
    expect(status.update.currentVersion).toBe('0.2.0');
    expect(status.update.candidateVersion).toBeNull();
  });

  it('alterna el estado de red para el panel', async () => {
    const bridge = createMockBridge();
    expect((await bridge.getStatus()).network.online).toBe(true);
    bridge.setOnline(false);
    expect((await bridge.getStatus()).network.online).toBe(false);
    expect(bridge.snapshot().database.wal).toBe(true);
  });
});

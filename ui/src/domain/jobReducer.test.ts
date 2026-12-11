import { describe, expect, it } from 'vitest';
import { mergeJobs, reduceJobEvent } from './jobReducer';
import type { JobView } from '../bridge/types';

function job(overrides: Partial<JobView> = {}): JobView {
  return {
    id: 1,
    kind: 'sync_push',
    dedupeKey: 'sync_push',
    status: 'queued',
    progress: 0,
    attempts: 0,
    error: null,
    createdAt: 1,
    updatedAt: 1,
    ...overrides,
  };
}

describe('reduceJobEvent', () => {
  it('añade un trabajo al recibir queued', () => {
    const jobs = reduceJobEvent([], { type: 'queued', job: job() });
    expect(jobs).toHaveLength(1);
    expect(jobs[0].status).toBe('queued');
  });

  it('avanza el progreso sin retroceder y sin pasar de 100', () => {
    let jobs = reduceJobEvent([], { type: 'queued', job: job() });
    jobs = reduceJobEvent(jobs, { type: 'started', id: 1, kind: 'sync_push' });
    jobs = reduceJobEvent(jobs, { type: 'progress', id: 1, progress: 40 });
    jobs = reduceJobEvent(jobs, { type: 'progress', id: 1, progress: 20 });
    jobs = reduceJobEvent(jobs, { type: 'progress', id: 1, progress: 250 });
    expect(jobs[0].status).toBe('running');
    expect(jobs[0].progress).toBe(100);
    expect(jobs[0].attempts).toBe(1);
  });

  it('completa con 100 e ignora eventos posteriores', () => {
    let jobs = reduceJobEvent([], { type: 'queued', job: job() });
    jobs = reduceJobEvent(jobs, { type: 'succeeded', id: 1, progress: 100 });
    const frozen = jobs;
    jobs = reduceJobEvent(jobs, { type: 'progress', id: 1, progress: 10 });
    jobs = reduceJobEvent(jobs, { type: 'failed', id: 1, error: 'tarde' });
    expect(jobs).toBe(frozen);
    expect(jobs[0].status).toBe('succeeded');
    expect(jobs[0].progress).toBe(100);
  });

  it('captura el error de un fallo y no inventa trabajos desconocidos', () => {
    let jobs = reduceJobEvent([], { type: 'queued', job: job() });
    jobs = reduceJobEvent(jobs, { type: 'failed', id: 1, error: 'sin red' });
    expect(jobs[0].status).toBe('failed');
    expect(jobs[0].error).toBe('sin red');
    expect(reduceJobEvent(jobs, { type: 'progress', id: 99, progress: 50 })).toBe(jobs);
  });

  it('marca cancelado sin tocar otros trabajos', () => {
    let jobs = reduceJobEvent([], { type: 'queued', job: job() });
    jobs = reduceJobEvent(jobs, { type: 'queued', job: job({ id: 2 }) });
    jobs = reduceJobEvent(jobs, { type: 'canceled', id: 2 });
    expect(jobs[0].status).toBe('queued');
    expect(jobs[1].status).toBe('canceled');
  });

  it('mergeJobs ordena y copia la foto del núcleo', () => {
    const source = [job({ id: 3 }), job({ id: 1 })];
    const merged = mergeJobs(source);
    expect(merged.map((item) => item.id)).toEqual([1, 3]);
    expect(merged[0]).not.toBe(source[1]);
  });
});

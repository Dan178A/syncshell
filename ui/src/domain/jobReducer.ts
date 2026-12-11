import type { JobEvent, JobStatus, JobView } from '../bridge/types';

const TERMINAL: JobStatus[] = ['succeeded', 'failed', 'canceled'];

/** Reduce un evento de la cola sobre la lista de trabajos sin mutar la original. */
export function reduceJobEvent(jobs: JobView[], event: JobEvent): JobView[] {
  if (event.type === 'queued') {
    return upsert(jobs, event.job);
  }

  const index = jobs.findIndex((job) => job.id === event.id);
  if (index < 0) {
    // Un evento suelto sin `queued` previo no debe inventar trabajos en el panel.
    return jobs;
  }
  const current = jobs[index];
  if (TERMINAL.includes(current.status)) {
    return jobs;
  }

  let next: JobView;
  switch (event.type) {
    case 'started':
      next = { ...current, status: 'running', attempts: Math.max(current.attempts, 1) };
      break;
    case 'progress':
      next = {
        ...current,
        status: current.status === 'queued' ? 'running' : current.status,
        progress: clamp(Math.max(current.progress, event.progress)),
      };
      break;
    case 'succeeded':
      next = { ...current, status: 'succeeded', progress: 100, error: null };
      break;
    case 'failed':
      next = { ...current, status: 'failed', error: event.error };
      break;
    case 'canceled':
      next = { ...current, status: 'canceled' };
      break;
    default:
      return jobs;
  }

  const copy = jobs.slice();
  copy[index] = next;
  return copy;
}

/** Sustituye la lista por la foto del núcleo conservando el orden ascendente. */
export function mergeJobs(jobs: JobView[]): JobView[] {
  return jobs.map((job) => ({ ...job })).sort((left, right) => left.id - right.id);
}

function upsert(jobs: JobView[], job: JobView): JobView[] {
  const index = jobs.findIndex((candidate) => candidate.id === job.id);
  if (index < 0) {
    return [...jobs, { ...job }].sort((left, right) => left.id - right.id);
  }
  const copy = jobs.slice();
  copy[index] = { ...job };
  return copy;
}

function clamp(value: number): number {
  if (!Number.isFinite(value)) {
    return 0;
  }
  return Math.min(100, Math.max(0, Math.round(value)));
}

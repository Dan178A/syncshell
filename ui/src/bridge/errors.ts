import type { ShellError } from './types';

/** Normaliza cualquier rechazo del IPC a un error con código estable. */
export function normalizeError(error: unknown): ShellError {
  if (isShellError(error)) {
    return { code: error.code, message: error.message };
  }
  if (typeof error === 'string') {
    return { code: 'unknown', message: error };
  }
  if (error instanceof Error) {
    return { code: 'unknown', message: error.message };
  }
  if (error && typeof error === 'object') {
    const candidate = error as { code?: unknown; message?: unknown };
    if (typeof candidate.message === 'string') {
      return {
        code: typeof candidate.code === 'string' ? candidate.code : 'unknown',
        message: candidate.message,
      };
    }
  }
  return { code: 'unknown', message: String(error) };
}

function isShellError(value: unknown): value is ShellError {
  if (!value || typeof value !== 'object') {
    return false;
  }
  const candidate = value as { code?: unknown; message?: unknown };
  return typeof candidate.code === 'string' && typeof candidate.message === 'string';
}

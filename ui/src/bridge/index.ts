import { createMockBridge } from './mock';
import { createTauriBridge } from './tauri';
import type { ShellBridge } from './types';

export * from './types';
export { createMockBridge } from './mock';
export type { MockBridge } from './mock';
export { normalizeError } from './errors';

/** `true` cuando la página corre dentro del WebView de Tauri 2. */
export function isTauri(): boolean {
  return typeof window !== 'undefined' && '__TAURI_INTERNALS__' in window;
}

/** Devuelve el puente real dentro de Tauri y el simulado en un navegador normal. */
export function createBridge(): ShellBridge {
  return isTauri() ? createTauriBridge() : createMockBridge();
}

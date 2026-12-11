import { describe, expect, it } from 'vitest';
import { normalizeError } from './errors';

describe('normalizeError', () => {
  it('conserva un error con forma { code, message }', () => {
    expect(normalizeError({ code: 'offline', message: 'sin red' })).toEqual({
      code: 'offline',
      message: 'sin red',
    });
  });

  it('envuelve cadenas y Error sin código', () => {
    expect(normalizeError('fallo')).toEqual({ code: 'unknown', message: 'fallo' });
    expect(normalizeError(new Error('roto'))).toEqual({ code: 'unknown', message: 'roto' });
  });

  it('serializa valores arbitrarios', () => {
    expect(normalizeError(42)).toEqual({ code: 'unknown', message: '42' });
    expect(normalizeError({ message: 'objeto', code: 'io' })).toEqual({
      code: 'io',
      message: 'objeto',
    });
  });
});

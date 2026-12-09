import { describe, expect, it } from 'vitest';
import { busyCount, nodeBusy } from './nodeBusy';

describe('nodeBusy', () => {
  it('reads a node busy with a statement in flight or a run claim, idle otherwise', () => {
    expect(nodeBusy({ inFlight: 1, runClaims: 0 })).toBe(true);
    expect(nodeBusy({ inFlight: 0, runClaims: 1 })).toBe(true);
    expect(nodeBusy({ inFlight: 0, runClaims: 0 })).toBe(false);
    expect(nodeBusy({ inFlight: 0 })).toBe(false);
  });

  it('counts each busy node once, whatever it runs', () => {
    expect(busyCount([
      { inFlight: 1, runClaims: 0 },
      { inFlight: 0, runClaims: 1 },
      { inFlight: 2, runClaims: 1 },
      { inFlight: 0, runClaims: 0 },
    ])).toBe(3);
  });
});

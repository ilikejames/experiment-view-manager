import { describe, test, expect } from 'bun:test';
import { Subject } from 'rxjs';
import { type Acc, type Data, type Timestamp, ms, ts } from './types.ts';
import { viewManager } from './exp3.ts';

const HI = ms(1_000);
const MED = ms(2_000); // 2× coarser than HI — keeps point counts small in tests

const BASE = ts(10_000_000);
// t(i): step by HI (1s)
const t = (i: number): Timestamp => ts(BASE + i * HI);
// m(i): step by MED (2s)
const m = (i: number): Timestamp => ts(BASE + i * MED);

function tick(timestamp: Timestamp): Acc<Data> {
  return {
    state: new Map([[timestamp, { update: timestamp }]]),
    added: new Set([timestamp]),
    removed: new Set(),
  };
}

function setup() {
  const base$ = new Subject<Acc<Data>>();
  const { zoom$, data$ } = viewManager(base$);
  const emissions: Acc<Data>[] = [];
  const sub = data$.subscribe((a) => emissions.push(a));
  return {
    base$,
    zoom$,
    emissions,
    done: () => sub.unsubscribe(),
    final: () => emissions.at(-1)!,
  };
}

// --- exp2 behaviours preserved (zooms now carry explicit resolution) ---

describe('viewManager (exp3) — baseline', () => {
  test('user zooms into a new range: hi-res points are fetched and emitted', () => {
    const { zoom$, emissions, done, final } = setup();

    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    done();

    expect(final().state.size).toBe(11);
    expect(final().state.has(t(0))).toBe(true);
    expect(final().state.has(t(10))).toBe(true);
    expect(emissions.map((e) => e.added.size)).toEqual([5, 5, 1]);
  });

  test('user pans to an overlapping range: both ranges coexist in state', () => {
    const { zoom$, done, final } = setup();

    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    zoom$.next({ from: t(5), to: t(15), resolution: HI });
    done();

    expect(final().state.has(t(0))).toBe(true);
    expect(final().state.has(t(5))).toBe(true);
    expect(final().state.has(t(12))).toBe(true);
  });

  test('user re-zooms the same range and resolution: fully cached, no new emissions', () => {
    const { zoom$, emissions, done } = setup();

    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    const countAfterFirst = emissions.length;

    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    done();

    expect(emissions.length).toBe(countAfterFirst);
  });

  test('user pans backwards: only the newly visible left portion is fetched', () => {
    const { zoom$, done, final, emissions } = setup();

    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    const sizeAfterFirst = emissions.at(-1)!.state.size;

    zoom$.next({ from: t(-5), to: t(5), resolution: HI });
    done();

    expect(sizeAfterFirst).toBe(11);
    expect(final().state.size).toBe(16);
    expect(final().state.has(t(-5))).toBe(true);
    expect(final().state.has(t(5))).toBe(true);
  });

  test('new live ticks from base stream update state and do not disturb zoom data', () => {
    const { base$, zoom$, done, final, emissions } = setup();

    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    const sizeAfterZoom = emissions.at(-1)!.state.size;

    base$.next(tick(t(100)));
    done();

    expect(final().state.size).toBe(sizeAfterZoom + 1);
    expect(final().state.has(t(100))).toBe(true);
    expect(final().state.has(t(5))).toBe(true);
    expect(final().added.has(t(100))).toBe(true);
  });

  test('base stream loads before zoom: both data sources coexist in state', () => {
    const { base$, zoom$, done, final } = setup();

    base$.next(tick(t(50)));
    base$.next(tick(t(80)));

    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    done();

    expect(final().state.has(t(50))).toBe(true);
    expect(final().state.has(t(5))).toBe(true);
  });

  test('disjoint zoom evicts previous hi-res data', () => {
    const { zoom$, emissions, done, final } = setup();

    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    const sizeAfterFirst = emissions.at(-1)!.state.size;

    zoom$.next({ from: t(20), to: t(30), resolution: HI });
    done();

    const evictionEmission = emissions.find((e) => e.removed.size > 0)!;
    expect(evictionEmission).toBeDefined();
    expect(evictionEmission.removed.size).toBe(sizeAfterFirst);
    expect(final().state.has(t(5))).toBe(false);
    expect(final().state.has(t(25))).toBe(true);
  });
});

// --- resolution-aware behaviours ---

describe('viewManager (exp3) — resolution', () => {
  test('zooming in to finer resolution evicts coarser data and re-fetches', () => {
    const { zoom$, emissions, done, final } = setup();

    // Load at coarser resolution: t(0), m(1), m(2), m(3), m(4), t(8) aren't generated;
    // MED=2_000ms → points at t(0), t(2), t(4), t(6), t(8), t(10) = 6 points
    zoom$.next({ from: t(0), to: t(10), resolution: MED });
    const coarseState = emissions.at(-1)!.state;
    expect(coarseState.has(t(1))).toBe(false); // odd steps not loaded at MED res

    // Zoom in to HI: coarser entry evicted, full range re-fetched at 1s intervals
    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    done();

    const evictionEmission = emissions.find((e) => e.removed.size > 0)!;
    expect(evictionEmission).toBeDefined();
    // All coarse-only keys removed (those not in baseKeys)
    expect(evictionEmission.removed.size).toBe(coarseState.size);

    // Now have all 11 points at HI res
    expect(final().state.size).toBe(11);
    expect(final().state.has(t(1))).toBe(true);  // was missing at MED, now present
    expect(final().state.has(t(3))).toBe(true);
  });

  test('zooming out to coarser resolution: finer cached data satisfies the request', () => {
    const { zoom$, emissions, done } = setup();

    // Load at fine resolution
    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    const countAfterHI = emissions.length;

    // Zoom out to coarser — HI entry has resolution 1_000 ≤ MED 2_000, so cache is valid
    zoom$.next({ from: t(0), to: t(10), resolution: MED });
    done();

    // No re-fetch, no eviction — fine data satisfies coarse request
    expect(emissions.length).toBe(countAfterHI);
  });

  test('finer-res cache satisfies coarser zoom on a sub-range: no re-fetch', () => {
    const { zoom$, emissions, done } = setup();

    // Load a wide range at HI
    zoom$.next({ from: t(0), to: t(20), resolution: HI });
    const countAfterHI = emissions.length;

    // Zoom to a sub-range at MED — HI data is finer (1_000 ≤ 2_000) and covers it → cache hit
    zoom$.next({ from: t(5), to: t(15), resolution: MED });
    done();

    expect(emissions.length).toBe(countAfterHI);
  });

  test('zooming to same range at finer resolution: eviction and re-fetch in single emission', () => {
    const { zoom$, emissions, done } = setup();

    zoom$.next({ from: t(0), to: t(10), resolution: MED }); // 6 coarse points
    const countAfterMED = emissions.length;

    zoom$.next({ from: t(0), to: t(10), resolution: HI }); // evict MED, load HI
    done();

    const zoom2 = emissions.slice(countAfterMED);

    // First emission of the re-fetch carries both eviction and new data atomically
    expect(zoom2[0].removed.size).toBeGreaterThan(0); // evicted coarse keys
    expect(zoom2[0].added.size).toBeGreaterThan(0);   // first chunk of fine keys

    // Subsequent emissions have no eviction noise
    expect(zoom2.slice(1).every((e) => e.removed.size === 0)).toBe(true);
  });

  test('base keys survive coarse-resolution eviction when finer zoom covers same range', () => {
    const { base$, zoom$, done, final } = setup();

    // Base emits a lo-res point at t(0), t(5), t(10)
    base$.next({
      state: new Map([t(0), t(5), t(10)].map((ts) => [ts, { update: ts }])),
      added: new Set([t(0), t(5), t(10)]),
      removed: new Set(),
    });

    // Coarse zoom covers the same range
    zoom$.next({ from: t(0), to: t(10), resolution: MED });

    // Fine zoom replaces coarse data — base keys must survive
    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    done();

    expect(final().state.has(t(0))).toBe(true);   // protected by baseKeys
    expect(final().state.has(t(5))).toBe(true);   // protected by baseKeys
    expect(final().state.has(t(10))).toBe(true);  // protected by baseKeys
  });
});

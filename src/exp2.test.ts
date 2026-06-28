import { describe, test, expect } from 'bun:test';
import { Subject } from 'rxjs';
import { type Acc, type Data, type Timestamp, ms, ts } from './types.ts';
import { viewManager } from './exp2.ts';

const HI = ms(1_000);

const BASE = ts(10_000_000);
const t = (i: number): Timestamp => ts(BASE + i * HI);

function tick(timestamp: Timestamp): Acc<Data> {
  return {
    state: new Map([[timestamp, { update: timestamp }]]),
    added: new Set([timestamp]),
    removed: new Set(),
  };
}

function setup() {
  const base$ = new Subject<Acc<Data>>();
  const { zoom$, data$ } = viewManager(base$, HI);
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

// --- exp1 behaviours preserved ---

describe('viewManager (exp2) — baseline', () => {
  test('user zooms into a new range: hi-res points are fetched and emitted', () => {
    const { zoom$, emissions, done, final } = setup();

    zoom$.next({ from: t(0), to: t(10) });
    done();

    expect(final().state.size).toBe(11);
    expect(final().state.has(t(0))).toBe(true);
    expect(final().state.has(t(10))).toBe(true);
    expect(emissions.map((e) => e.added.size)).toEqual([5, 5, 1]);
  });

  test('user pans to an overlapping range: both ranges coexist in state', () => {
    const { zoom$, done, final } = setup();

    zoom$.next({ from: t(0), to: t(10) });
    zoom$.next({ from: t(5), to: t(15) }); // overlaps — no eviction
    done();

    // t(0)→t(10) kept (overlaps new viewport), t(11)→t(15) newly fetched
    expect(final().state.has(t(5))).toBe(true);
    expect(final().state.has(t(12))).toBe(true);
    expect(final().state.has(t(0))).toBe(true); // still in state (range overlaps)
  });

  test('user re-zooms the same range: fully cached, no new emissions', () => {
    const { zoom$, emissions, done } = setup();

    zoom$.next({ from: t(0), to: t(10) });
    const countAfterFirst = emissions.length;

    zoom$.next({ from: t(0), to: t(10) });
    done();

    expect(emissions.length).toBe(countAfterFirst);
  });

  test('user pans backwards: only the newly visible left portion is fetched', () => {
    const { zoom$, done, final, emissions } = setup();

    zoom$.next({ from: t(0), to: t(10) });
    const sizeAfterFirst = emissions.at(-1)!.state.size;

    zoom$.next({ from: t(-5), to: t(5) });
    done();

    expect(sizeAfterFirst).toBe(11);
    expect(final().state.size).toBe(16);
    expect(final().state.has(t(-5))).toBe(true);
    expect(final().state.has(t(5))).toBe(true);
  });

  test('new live ticks from base stream update state and do not disturb zoom data', () => {
    const { base$, zoom$, done, final, emissions } = setup();

    zoom$.next({ from: t(0), to: t(10) });
    const sizeAfterZoom = emissions.at(-1)!.state.size;

    base$.next(tick(t(100)));
    done();

    expect(final().state.size).toBe(sizeAfterZoom + 1);
    expect(final().state.has(t(100))).toBe(true);
    expect(final().state.has(t(5))).toBe(true);
    expect(final().added.size).toBe(1);
    expect(final().added.has(t(100))).toBe(true);
  });

  test('base stream loads before zoom: both data sources coexist in state', () => {
    const { base$, zoom$, emissions, done, final } = setup();

    base$.next(tick(t(50)));
    base$.next(tick(t(80)));
    expect(emissions.at(-1)!.state.size).toBe(2);

    zoom$.next({ from: t(0), to: t(10) });
    done();

    expect(final().state.size).toBe(13);
    expect(final().state.has(t(50))).toBe(true);
    expect(final().state.has(t(5))).toBe(true);
  });
});

// --- eviction behaviours ---

describe('viewManager (exp2) — eviction', () => {
  test('zooming to a disjoint range evicts the previous hi-res data', () => {
    const { zoom$, emissions, done, final } = setup();

    zoom$.next({ from: t(0), to: t(10) });
    const sizeAfterFirst = emissions.at(-1)!.state.size; // 11

    zoom$.next({ from: t(20), to: t(30) }); // disjoint: evicts t0→t10, loads t20→t30
    done();

    const evictionEmission = emissions.find((e) => e.removed.size > 0)!;
    expect(evictionEmission).toBeDefined();
    expect(evictionEmission.removed.size).toBe(sizeAfterFirst);

    expect(final().state.size).toBe(11);         // only the new range
    expect(final().state.has(t(5))).toBe(false);  // evicted
    expect(final().state.has(t(25))).toBe(true);  // newly loaded
  });

  test('base keys shared with a zoom range survive eviction', () => {
    const { base$, zoom$, done, final } = setup();

    // Base produces t(5) — this protects it from eviction
    base$.next(tick(t(5)));

    // Zoom covers the same timestamp as part of a wider hi-res fetch
    zoom$.next({ from: t(0), to: t(10) });

    // Disjoint zoom would normally evict everything in t(0)→t(10)
    zoom$.next({ from: t(20), to: t(30) });
    done();

    expect(final().state.has(t(5))).toBe(true);  // protected by baseKeys
    expect(final().state.has(t(0))).toBe(false); // hi-res only — evicted
    expect(final().state.has(t(3))).toBe(false); // hi-res only — evicted
  });

  test('after eviction, re-zooming the old range re-fetches', () => {
    const { zoom$, emissions, done, final } = setup();

    zoom$.next({ from: t(0), to: t(10) });
    const countAfterFirst = emissions.length;

    zoom$.next({ from: t(20), to: t(30) }); // evicts t0→t10
    zoom$.next({ from: t(0), to: t(10) });  // must re-fetch, not cached
    done();

    expect(emissions.length).toBeGreaterThan(countAfterFirst + 1);
    expect(final().state.has(t(5))).toBe(true);
  });

  test('overlapping zoom does not evict: entire range is kept, only new portion fetched', () => {
    const { zoom$, emissions, done, final } = setup();

    zoom$.next({ from: t(0), to: t(20) }); // load 21 points

    // Shift right: overlaps t(10)→t(20), new tail is t(21)→t(30)
    zoom$.next({ from: t(10), to: t(30) });
    done();

    // Eviction fires only for fully non-overlapping ranges — not here
    expect(emissions.find((e) => e.removed.size > 0)).toBeUndefined();

    // Entire first range kept (range-level policy), new tail added
    expect(final().state.has(t(0))).toBe(true);   // kept — range overlaps
    expect(final().state.has(t(10))).toBe(true);  // kept
    expect(final().state.has(t(25))).toBe(true);  // newly fetched
  });

  test('eviction is merged into the first fetch chunk — single atomic emission per viewport change', () => {
    const { zoom$, emissions, done } = setup();

    zoom$.next({ from: t(0), to: t(10) }); // 3 chunks: 5+5+1
    const chunkCount = emissions.length;

    zoom$.next({ from: t(20), to: t(30) }); // disjoint: evict t0→t10, load t20→t30
    done();

    const zoom2 = emissions.slice(chunkCount);

    // First emission carries BOTH the eviction and the first batch of new points —
    // not two separate signals. A frame-based renderer never sees a removed-only emission
    // followed by added-only emissions; it gets one self-consistent diff per zoom.
    expect(zoom2[0].removed.size).toBe(11); // all 11 evicted keys
    expect(zoom2[0].added.size).toBe(5);    // first chunk of new range

    // Subsequent chunks have no eviction noise
    expect(zoom2.slice(1).every((e) => e.removed.size === 0)).toBe(true);
  });

  test('multiple lo-res snapshot keys from base stream all survive hi-res zoom eviction', () => {
    const { base$, zoom$, done, final } = setup();

    // Simulate a lo-res snapshot chunk: 3 points spaced by LO resolution.
    // These enter baseKeys via trackedBase$, protecting them from any later eviction.
    base$.next({
      state: new Map([t(0), t(5), t(10)].map((ts) => [ts, { update: ts }])),
      added: new Set([t(0), t(5), t(10)]),
      removed: new Set(),
    });

    // Hi-res zoom over the same range — t(0), t(5), t(10) also appear in the fetch
    zoom$.next({ from: t(0), to: t(10) });

    // Disjoint eviction: would remove all of t(0)→t(10) except baseKeys entries
    zoom$.next({ from: t(20), to: t(30) });
    done();

    // Lo-res snapshot points survive because they were tracked in baseKeys
    expect(final().state.has(t(0))).toBe(true);
    expect(final().state.has(t(5))).toBe(true);
    expect(final().state.has(t(10))).toBe(true);

    // Hi-res-only points (not in baseKeys) were evicted
    expect(final().state.has(t(1))).toBe(false);
    expect(final().state.has(t(3))).toBe(false);
    expect(final().state.has(t(7))).toBe(false);
  });
});

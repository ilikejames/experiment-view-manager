import { describe, test, expect } from 'bun:test';
import { Subject } from 'rxjs';
import { type Acc, type Data, type Timestamp, ms, ts } from '../types.ts';
import { makeLive } from '../fixtures.ts';
import { managedLive$ } from './managed-live.ts';
import { viewManager } from './view-manager.ts';
import { warmBaseOnly$ } from './chart.ts';

// ─── constants ─────────────────────────────────────────────────────────────────

const LO = ms(10_000);  // lo-res: 1 point per 10s
const HI = ms(1_000);   // hi-res: 1 point per 1s
const MED = ms(2_000);

// Warm window eviction parameters (same as exp4 baseline)
const RETAIN = ms(10_000);
const BUCKET = ms(5_000);
const EVICTION = { retainMs: RETAIN, bucketMs: BUCKET, lo: LO };

// Historical range: 100s of lo-res data
const RANGE_START = ts(0);
const RANGE_END = ts(100_000);

// Warm window: last 40s of the range in hi-res
const WARM_FROM = ts(60_000);
const WARM_TO = RANGE_END;

// Base timestamp for zoom tests (high value to avoid collisions with warm window ts)
const BASE = ts(10_000_000);
const t = (i: number): Timestamp => ts(BASE + i * HI);

// ─── helpers ───────────────────────────────────────────────────────────────────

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
  return { base$, zoom$, emissions, done: () => sub.unsubscribe(), final: () => emissions.at(-1)! };
}

// Sets up viewManager with a warm base$ (no live ticks — synchronous and deterministic).
function setupWarm() {
  const base$ = warmBaseOnly$(LO, HI, WARM_FROM, WARM_TO, RANGE_START, RANGE_END);
  const { zoom$, data$ } = viewManager(base$);
  const emissions: Acc<Data>[] = [];
  const sub = data$.subscribe((a) => emissions.push(a));
  return { zoom$, emissions, done: () => sub.unsubscribe(), final: () => emissions.at(-1)! };
}

// ─── warm window — base stream behaviour ───────────────────────────────────────

describe('warmBaseOnly$ — initial state', () => {
  test('lo-res snapshot covers the full historical range', () => {
    // getSnapshot(LO=10s, 0, 100s) → 0, 10000, 20000, ..., 100000 = 11 points
    const state = new Map<Timestamp, Data>();
    warmBaseOnly$(LO, HI, WARM_FROM, WARM_TO, RANGE_START, RANGE_END)
      .subscribe((a) => { a.added.forEach((k) => state.set(k, a.state.get(k)!)); a.removed.forEach((k) => state.delete(k)); });

    expect(state.has(ts(0))).toBe(true);
    expect(state.has(ts(10_000))).toBe(true);
    expect(state.has(ts(50_000))).toBe(true);
    expect(state.has(ts(100_000))).toBe(true);
  });

  test('hi-res warm window is loaded without any explicit zoom', () => {
    const state = new Map<Timestamp, Data>();
    warmBaseOnly$(LO, HI, WARM_FROM, WARM_TO, RANGE_START, RANGE_END)
      .subscribe((a) => { a.added.forEach((k) => state.set(k, a.state.get(k)!)); a.removed.forEach((k) => state.delete(k)); });

    // Points only reachable at HI resolution within the warm window
    expect(state.has(ts(61_000))).toBe(true);  // 1s after warmFrom, not in lo-res
    expect(state.has(ts(62_000))).toBe(true);
    expect(state.has(ts(99_000))).toBe(true);
  });

  test('hi-res data outside the warm window is absent', () => {
    const state = new Map<Timestamp, Data>();
    warmBaseOnly$(LO, HI, WARM_FROM, WARM_TO, RANGE_START, RANGE_END)
      .subscribe((a) => { a.added.forEach((k) => state.set(k, a.state.get(k)!)); a.removed.forEach((k) => state.delete(k)); });

    // Between lo-res points but before warm window — only lo-res was loaded
    expect(state.has(ts(5_000))).toBe(false);
    expect(state.has(ts(15_000))).toBe(false);
    expect(state.has(ts(55_000))).toBe(false);
  });

  test('warm window keys are a superset: lo-res alignment timestamps also present', () => {
    // ts(60000), ts(70000), ts(80000), ts(90000), ts(100000) exist from BOTH lo-res and warm hi-res
    const state = new Map<Timestamp, Data>();
    warmBaseOnly$(LO, HI, WARM_FROM, WARM_TO, RANGE_START, RANGE_END)
      .subscribe((a) => { a.added.forEach((k) => state.set(k, a.state.get(k)!)); a.removed.forEach((k) => state.delete(k)); });

    expect(state.has(ts(60_000))).toBe(true);
    expect(state.has(ts(70_000))).toBe(true);
    expect(state.has(ts(80_000))).toBe(true);
  });
});

// ─── warm window + viewManager integration ─────────────────────────────────────

describe('viewManager (exp5) — warm window integration', () => {
  test('hi-res warm window data is in state before any zoom', () => {
    const { done, final } = setupWarm();
    done();

    // Lo-res before warm window
    expect(final().state.has(ts(10_000))).toBe(true);
    // Hi-res inside warm window — available without any zoom request
    expect(final().state.has(ts(61_000))).toBe(true);
    expect(final().state.has(ts(99_000))).toBe(true);
    // Hi-res outside warm window — not loaded
    expect(final().state.has(ts(5_000))).toBe(false);
  });

  test('warm window keys enter baseKeys and survive a disjoint zoom eviction', () => {
    const { zoom$, done, final } = setupWarm();

    // Zoom to a range well outside the historical range to trigger eviction of any
    // zoom-loaded data — warm window keys should survive because they are in baseKeys
    zoom$.next({ from: ts(200_000), to: ts(210_000), resolution: HI });
    // Zoom to something disjoint from above to trigger eviction of the zoom data
    zoom$.next({ from: ts(300_000), to: ts(310_000), resolution: HI });
    done();

    // Warm window keys still in state (they were never in loadedEntries, only baseKeys)
    expect(final().state.has(ts(61_000))).toBe(true);
    expect(final().state.has(ts(99_000))).toBe(true);
  });

  test('zoom to a pre-warm range loads hi-res data that was absent from base', () => {
    const { zoom$, done, final } = setupWarm();

    // [ts(20000), ts(30000)] — in lo-res only, hi-res points between lo-res ticks absent
    zoom$.next({ from: ts(20_000), to: ts(30_000), resolution: HI });
    done();

    // Points only reachable at HI resolution for this previously lo-res-only range
    expect(final().state.has(ts(21_000))).toBe(true);
    expect(final().state.has(ts(25_000))).toBe(true);
    expect(final().state.has(ts(29_000))).toBe(true);
  });

  test('live tick eviction integrates with warm window: evicted ticks do not protect zoom keys', () => {
    // Use lo=2s so bucket [0,5000] replacement has visible points at ts(0), ts(2000), ts(4000)
    const liveEviction = { retainMs: RETAIN, bucketMs: BUCKET, lo: ms(2_000) };
    const liveTicks = makeLive(16, HI, { startTs: ts(0) });
    const managedBase$ = managedLive$(liveTicks, liveEviction);
    const { zoom$, data$ } = viewManager(managedBase$);
    const emissions: Acc<Data>[] = [];
    const sub = data$.subscribe((a) => emissions.push(a));

    // First bucket eviction fired (tick 15 = ts(15000))
    // Zoom over evicted range then disjoint zoom
    zoom$.next({ from: ts(0), to: ts(5_000), resolution: HI });
    zoom$.next({ from: ts(20_000), to: ts(25_000), resolution: HI });
    sub.unsubscribe();

    const final = emissions.at(-1)!;
    // ts(1000) was a tick (evicted from baseKeys) then loaded as zoom key → now evictable
    expect(final.state.has(ts(1_000))).toBe(false);
    // ts(0), ts(2000), ts(4000) are lo-res replacements still in baseKeys
    expect(final.state.has(ts(0))).toBe(true);
    expect(final.state.has(ts(2_000))).toBe(true);
  });
});

// ─── viewManager (exp5) — baseline (lifted from exp4) ──────────────────────────

describe('viewManager (exp5) — baseline', () => {
  test('user zooms into a new range: hi-res points are fetched and emitted', () => {
    const { zoom$, emissions, done, final } = setup();
    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    done();
    expect(final().state.size).toBe(11);
    expect(emissions.map((e) => e.added.size)).toEqual([5, 5, 1]);
  });

  test('user re-zooms the same range and resolution: fully cached', () => {
    const { zoom$, emissions, done } = setup();
    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    const countAfterFirst = emissions.length;
    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    done();
    expect(emissions.length).toBe(countAfterFirst);
  });

  test('zooming in to finer resolution evicts coarser data and re-fetches', () => {
    const { zoom$, done, final } = setup();
    zoom$.next({ from: t(0), to: t(10), resolution: MED });
    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    done();
    expect(final().state.size).toBe(11);
    expect(final().state.has(t(1))).toBe(true);
  });

  test('zooming out to coarser resolution: finer cached data satisfies the request', () => {
    const { zoom$, emissions, done } = setup();
    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    const countAfterHI = emissions.length;
    zoom$.next({ from: t(0), to: t(10), resolution: MED });
    done();
    expect(emissions.length).toBe(countAfterHI);
  });

  test('disjoint zoom evicts previous hi-res data', () => {
    const { zoom$, done, final } = setup();
    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    zoom$.next({ from: t(20), to: t(30), resolution: HI });
    done();
    expect(final().state.has(t(5))).toBe(false);
    expect(final().state.has(t(25))).toBe(true);
  });

  test('base ticks do not disturb zoom data', () => {
    const { base$, zoom$, done, final, emissions } = setup();
    zoom$.next({ from: t(0), to: t(10), resolution: HI });
    const sizeAfterZoom = emissions.at(-1)!.state.size;
    base$.next(tick(t(100)));
    done();
    expect(final().state.size).toBe(sizeAfterZoom + 1);
    expect(final().state.has(t(5))).toBe(true);
  });
});

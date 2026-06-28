import { describe, test, expect } from 'bun:test';
import { Subject } from 'rxjs';
import { type Acc, type Data, type Timestamp, ms, ts } from './types.ts';
import { viewManager } from './exp1.ts';

const HI = ms(1_000);

// Fixed base timestamp — all scenario timestamps are offsets from here
const BASE = ts(10_000_000);
const t = (i: number): Timestamp => ts(BASE + i * HI);

// Minimal Acc<Data> representing a single live tick, as chartData$ would emit it
function tick(timestamp: Timestamp): Acc<Data> {
  return {
    state: new Map([[timestamp, { update: timestamp }]]),
    added: new Set([timestamp]),
    removed: new Set(),
  };
}

// Spin up a viewManager with a controllable base stream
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

describe('viewManager (exp1)', () => {
  test('user zooms into a new range: hi-res points are fetched and emitted', () => {
    const { zoom$, emissions, done, final } = setup();

    zoom$.next({ from: t(0), to: t(10) }); // 11 points
    done();

    expect(final().state.size).toBe(11);
    expect(final().state.has(t(0))).toBe(true);
    expect(final().state.has(t(10))).toBe(true);
    // Progressive chunk emissions (SNAPSHOT_CHUNK = 5): 5 + 5 + 1
    expect(emissions.map((e) => e.added.size)).toEqual([5, 5, 1]);
  });

  test('user zooms into a second range: first range stays in state', () => {
    const { zoom$, done, final } = setup();

    zoom$.next({ from: t(0), to: t(10) });  // 11 points
    zoom$.next({ from: t(20), to: t(30) }); // 11 more, no overlap
    done();

    expect(final().state.size).toBe(22);
    expect(final().state.has(t(5))).toBe(true);  // first range
    expect(final().state.has(t(25))).toBe(true); // second range
  });

  test('user re-zooms the same range: fully cached, no new emissions', () => {
    const { zoom$, emissions, done } = setup();

    zoom$.next({ from: t(0), to: t(10) });
    const countAfterFirst = emissions.length;

    zoom$.next({ from: t(0), to: t(10) }); // identical range
    done();

    expect(emissions.length).toBe(countAfterFirst);
  });

  test('user pans backwards: only the newly visible left portion is fetched', () => {
    const { zoom$, done, final, emissions } = setup();

    zoom$.next({ from: t(0), to: t(10) }); // loads t0→t10
    const sizeAfterFirst = emissions.at(-1)!.state.size;

    zoom$.next({ from: t(-5), to: t(5) }); // t(-5)→t(-1) is new; t(0)→t(5) cached
    done();

    expect(sizeAfterFirst).toBe(11);
    expect(final().state.size).toBe(16); // 11 + 5 new from t(-5)→t(-1)
    expect(final().state.has(t(-5))).toBe(true); // newly fetched
    expect(final().state.has(t(5))).toBe(true);  // already had it
  });

  test('new live ticks from base stream update state and do not disturb zoom data', () => {
    const { base$, zoom$, done, final, emissions } = setup();

    zoom$.next({ from: t(0), to: t(10) }); // 11 hi-res points
    const sizeAfterZoom = emissions.at(-1)!.state.size;

    base$.next(tick(t(100))); // live tick well outside zoom range
    done();

    expect(final().state.size).toBe(sizeAfterZoom + 1);
    expect(final().state.has(t(100))).toBe(true); // new tick present
    expect(final().state.has(t(5))).toBe(true);   // zoom data preserved
    expect(final().added.size).toBe(1);            // only the tick in added
    expect(final().added.has(t(100))).toBe(true);
  });

  test('base stream loads before zoom: both data sources coexist in state', () => {
    const { base$, zoom$, emissions, done, final } = setup();

    base$.next(tick(t(50))); // lo-res point at t50
    base$.next(tick(t(80))); // lo-res point at t80
    expect(emissions.at(-1)!.state.size).toBe(2);

    zoom$.next({ from: t(0), to: t(10) }); // hi-res zoom
    done();

    expect(final().state.size).toBe(13); // 2 base + 11 zoom
    expect(final().state.has(t(50))).toBe(true); // base preserved
    expect(final().state.has(t(5))).toBe(true);  // zoom present
  });
});

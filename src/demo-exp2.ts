import { ms, ts } from './types.ts';
import { chartData$ } from './chart.ts';
import { viewManager } from './exp2.ts';

const LO = ms(30_000); // 30s lo-res snapshot
const HI = ms(1_000);  // 1s hi-res zoom

const now = ts(Date.now());
const ago = (secs: number) => ts(now - secs * 1_000);

const base$ = chartData$(LO, HI, ago(3 * 60));
const { zoom$, data$ } = viewManager(base$, HI);

const sub = data$.subscribe((acc) => {
  console.log(`    state=${acc.state.size}  added=${[...acc.added.keys()]}  removed=${[...acc.removed.keys()]}`);
});

// [1] Load a hi-res range
console.log('\n[zoom 1] t-60s→t-50s: 11 points, all missing');
zoom$.next({ from: ago(60), to: ago(50) });

// [2] Completely disjoint zoom — triggers eviction of zoom 1's keys, then loads new range.
//     The eviction is merged into the FIRST fetch chunk: one emission carries both
//     removed (evicted keys) and added (new data). Safe for animationFrameScheduler.
console.log('\n[zoom 2] t-20s→t-10s: disjoint → evicts t-60s→t-50s, loads new range (eviction in first chunk)');
zoom$.next({ from: ago(20), to: ago(10) });

// [3] Same as zoom 2 — now cached
console.log('\n[zoom 3] t-20s→t-10s: fully cached');
zoom$.next({ from: ago(20), to: ago(10) });

// [4] Back to zoom 1's range — was evicted, so must re-fetch
console.log('\n[zoom 4] t-60s→t-50s: evicted earlier, re-fetches');
zoom$.next({ from: ago(60), to: ago(50) });

sub.unsubscribe();

import { ms, ts } from './types.ts';
import { chartData$ } from './chart.ts';
import { viewManager } from './exp3.ts';

const LO = ms(30_000);  // lo-res base: 1 point per 30s
const MED = ms(10_000); // mid-res zoom: 1 point per 10s
const HI = ms(1_000);   // hi-res zoom: 1 point per 1s

const now = ts(Date.now());
const ago = (secs: number) => ts(now - secs * 1_000);

const base$ = chartData$(LO, LO, ago(3 * 60));
const { zoom$, data$ } = viewManager(base$);

const sub = data$.subscribe((acc) => {
  console.log(
    `    state=${acc.state.size}  added=${acc.added.size}  removed=${acc.removed.size}`,
  );
});

// [1] Load a range at MED resolution (10s intervals → ~4 points for 30s window)
console.log('\n[zoom 1] t-60s→t-30s @MED (10s): loads coarse points');
zoom$.next({ from: ago(60), to: ago(30), resolution: MED });

// [2] Zoom in to finer resolution over the same range.
//     MED entry has resolution 10_000 > HI 1_000 → evicted and re-fetched at 1s.
//     Eviction merged into first fetch chunk — single atomic emission.
console.log('\n[zoom 2] t-60s→t-30s @HI (1s): coarser data evicted, re-fetches at fine res');
zoom$.next({ from: ago(60), to: ago(30), resolution: HI });

// [3] Zoom out back to MED over the same range.
//     Cached HI entry has resolution 1_000 ≤ MED 2_000 → satisfies coarser request.
//     No eviction, no fetch: fully cached.
console.log('\n[zoom 3] t-60s→t-30s @MED again: HI data satisfies MED (cache hit, no fetch)');
zoom$.next({ from: ago(60), to: ago(30), resolution: MED });

// [4] Pan to a disjoint range at HI.
//     HI entry for [t-60s, t-30s] is non-overlapping → evicted.
//     New range loaded at 1s intervals.
console.log('\n[zoom 4] t-20s→t-10s @HI: disjoint → evicts previous HI range, loads new');
zoom$.next({ from: ago(20), to: ago(10), resolution: HI });

// [5] Re-zoom the original range at MED.
//     No overlapping cached entries (HI data was evicted in zoom 4) → re-fetch at MED.
console.log('\n[zoom 5] t-60s→t-30s @MED: was evicted, re-fetches');
zoom$.next({ from: ago(60), to: ago(30), resolution: MED });

sub.unsubscribe();

import { ms, ts } from './types.ts';
import { chartData$ } from './chart.ts';
import { viewManager } from './exp1.ts';

const LO = ms(30_000); // 30s lo-res snapshot
const HI = ms(1_000);  // 1s hi-res zoom

const now = ts(Date.now());
const ago = (secs: number) => ts(now - secs * 1_000);

// Base: last 3 minutes of lo-res data (6 points → 2 chunks), then live at hi-res
const base$ = chartData$(LO, HI, ago(3 * 60));
const { zoom$, data$ } = viewManager(base$, HI);

const sub = data$.subscribe((acc) => {
  console.log(`    data$: state=${acc.state.size}  added=${acc.added.size}`);
});

// Snapshot emissions happen synchronously on subscribe — live$ ticks are async so
// all zoom$.next calls below execute before any live tick arrives.

console.log('\n[zoom 1] t-30s→t-20s: 11 hi-res points, all missing');
zoom$.next({ from: ago(30), to: ago(20) });

console.log('\n[zoom 2] same range: fully cached');
zoom$.next({ from: ago(30), to: ago(20) });

console.log('\n[zoom 3] extended to t-30s→t-10s: t-19s→t-10s is new (10 points)');
zoom$.next({ from: ago(30), to: ago(10) });

console.log('\n[zoom 4] t-45s→t-5s: two gaps (t-45s→t-31s and t-9s→t-5s)');
zoom$.next({ from: ago(45), to: ago(5) });

sub.unsubscribe();

import { ms, ts } from '../types.ts';
import { makeLive } from '../fixtures.ts';
import { managedLive$ } from './managed-live.ts';
import { viewManager } from './view-manager.ts';

// Demonstration of tick eviction using synchronous ticks so output is instant.
//
// Parameters — kept small so eviction fires quickly:
//   RETAIN = 10s  keep hi-res ticks younger than this
//   BUCKET = 5s   evict in 5s chunks
//   LO     = 2s   replace evicted ticks with 2s-resolution snapshot
//
// First eviction fires when oldest + BUCKET + RETAIN <= newest tick:
//   0 + 5_000 + 10_000 = 15_000ms → tick #16 (0-indexed #15)
// Second eviction fires at: 6_000 + 5_000 + 10_000 = 21_000ms → tick #22

const HI = ms(1_000);
const LO = ms(2_000);
const RETAIN = ms(10_000);
const BUCKET = ms(5_000);

const START = ts(0);

const ticks$ = makeLive(25, HI, { startTs: START });
const base$ = managedLive$(ticks$, { retainMs: RETAIN, bucketMs: BUCKET, lo: LO });
const { zoom$, data$ } = viewManager(base$);

let tickIndex = 0;
const sub = data$.subscribe((acc) => {
  const evicting = acc.removed.size > 0;
  const marker = evicting ? ' ← EVICTION' : '';
  console.log(
    `  [${String(tickIndex++).padStart(3)}]  state=${String(acc.state.size).padStart(3)}` +
    `  added=${acc.added.size}  removed=${acc.removed.size}${marker}`,
  );
});

console.log('\n--- 25 synchronous ticks flowing through managedLive$ ---\n');
console.log('         state   added  removed');

// All 25 ticks already flowed through on subscribe (synchronous observable).
// Now demonstrate zoom interactions on top of the managed state.

sub.unsubscribe();

console.log('\n--- Zoom over the replaced range then evict with a disjoint pan ---\n');

const ticks2$ = makeLive(16, HI, { startTs: START }); // 16 ticks → first eviction fires
const base2$ = managedLive$(ticks2$, { retainMs: RETAIN, bucketMs: BUCKET, lo: LO });
const { zoom$: zoom2$, data$: data2$ } = viewManager(base2$);

const emissions2: typeof data2$ extends import('rxjs').Observable<infer T> ? T[] : never[] = [];
// @ts-ignore — simplify for demo
const sub2 = data2$.subscribe((a) => emissions2.push(a));

console.log(`After 16 ticks + eviction, state size: ${emissions2.at(-1)?.state.size}`);
const loResKeys = [...(emissions2.at(-1)?.state.keys() ?? [])].filter((k) => k <= ts(5_000));
console.log(`Lo-res keys in [0..5000]: ${loResKeys.join(', ')}`);

// Zoom over the evicted range at hi-res: adds intermediate points
zoom2$.next({ from: ts(0), to: ts(5_000), resolution: HI });
console.log(`\nAfter zoom [0→5000] @HI: state size = ${emissions2.at(-1)?.state.size}`);
console.log('(lt(1), lt(3), lt(5) now in state as zoom keys — evictable since they left baseKeys)');

// Disjoint zoom: evicts hi-res zoom keys — lo-res replacement keys survive
zoom2$.next({ from: ts(20_000), to: ts(25_000), resolution: HI });
const ev = emissions2.find((e) => e.removed.has(ts(1_000)));
console.log(`\nAfter disjoint zoom [20s→25s] @HI:`);
console.log(`  lt(1) evicted: ${!emissions2.at(-1)?.state.has(ts(1_000))}`);
console.log(`  lt(0) survived (lo-res, in baseKeys): ${emissions2.at(-1)?.state.has(ts(0))}`);
console.log(`  lt(2) survived (lo-res, in baseKeys): ${emissions2.at(-1)?.state.has(ts(2_000))}`);

sub2.unsubscribe();

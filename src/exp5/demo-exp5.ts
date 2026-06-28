import { ms, ts } from '../types.ts';
import { warmBaseOnly$ } from './chart.ts';
import { viewManager } from './view-manager.ts';

// Synchronous demo: shows warm window pre-loading without needing to wait for live$ ticks.
//
// Historical range: 0 → 100s at 10s lo-res (11 points)
// Warm window:     60s → 100s at 1s hi-res (41 points)
// Overlap at: 60s, 70s, 80s, 90s, 100s (both lo-res and hi-res present)

const LO = ms(10_000);
const HI = ms(1_000);

const RANGE_START = ts(0);
const RANGE_END = ts(100_000);
const WARM_FROM = ts(60_000);
const WARM_TO = RANGE_END;

const base$ = warmBaseOnly$(LO, HI, WARM_FROM, WARM_TO, RANGE_START, RANGE_END);
const { zoom$, data$ } = viewManager(base$);

const emissions: ReturnType<typeof data$['subscribe'] extends (obs: { next: (a: infer T) => void }) => void ? (x: any) => T : never>[] = [];
// @ts-ignore
const allEmissions: Array<{ state: Map<any, any>; added: Set<any>; removed: Set<any> }> = [];
const sub = data$.subscribe((a) => allEmissions.push(a));
sub.unsubscribe();

const final = allEmissions.at(-1)!;

console.log('\n=== Initial state after warm base$ (no zoom) ===\n');
console.log(`Total points in state: ${final.state.size}`);
console.log(`  lo-res points (10s intervals, before warm window):`);
for (let t = 0; t <= 50_000; t += 10_000) {
  console.log(`    ts(${t / 1000}s): ${final.state.has(ts(t)) ? '✓' : '✗'}`);
}
console.log(`\n  warm window hi-res (1s intervals, 60s → 100s):`);
for (let t = 60_000; t <= 65_000; t += 1_000) {
  console.log(`    ts(${t / 1000}s): ${final.state.has(ts(t)) ? '✓' : '✗'}`);
}
console.log(`    ...`);
console.log(`    ts(99s): ${final.state.has(ts(99_000)) ? '✓' : '✗'}`);

console.log(`\n  hi-res points OUTSIDE warm window (should be absent):`);
console.log(`    ts(5s):  ${final.state.has(ts(5_000)) ? '✓ (unexpected)' : '✗ (correct)'}`);
console.log(`    ts(25s): ${final.state.has(ts(25_000)) ? '✓ (unexpected)' : '✗ (correct)'}`);
console.log(`    ts(55s): ${final.state.has(ts(55_000)) ? '✓ (unexpected)' : '✗ (correct)'}`);

console.log('\n=== Zoom to a pre-warm range — hi-res not pre-loaded, fetched on demand ===\n');

const base2$ = warmBaseOnly$(LO, HI, WARM_FROM, WARM_TO, RANGE_START, RANGE_END);
const { zoom$: zoom2$, data$: data2$ } = viewManager(base2$);
const state2: Array<{ state: Map<any, any>; added: Set<any>; removed: Set<any> }> = [];
const sub2 = data2$.subscribe((a) => state2.push(a));

console.log(`Before zoom — ts(25s) in state: ${state2.at(-1)?.state.has(ts(25_000))}`);
zoom2$.next({ from: ts(20_000), to: ts(30_000), resolution: HI });
console.log(`After zoom [20s→30s] @HI — ts(25s) in state: ${state2.at(-1)?.state.has(ts(25_000))}`);
console.log(`Warm window still intact — ts(65s) in state: ${state2.at(-1)?.state.has(ts(65_000))}`);

sub2.unsubscribe();

import { lastValueFrom } from 'rxjs';
import { take, toArray } from 'rxjs/operators';
import { ms, ts } from './types.ts';
import { getSnapshot, live$ } from './timeseries.ts';
import { chartData$ } from './chart.ts';

const resolution30s = ms(30_000);
const resolution5s = ms(5_000);
const resolution1s = ms(1_000);
const oneMinuteAgo = ts(Date.now() - 60_000);

// --- getSnapshot: 1 minute at 5s resolution = 13 points → 3 buffered emissions ---

// console.log('=== getSnapshot (buffered) ===');
// const chunks = await lastValueFrom(getSnapshot(resolution5s, oneMinuteAgo).pipe(toArray()));
// chunks.forEach((chunk, i) => {
//   console.log(`  chunk ${i + 1}: state.size=${chunk.state.size}  added=${chunk.added.size}`);
// });

// // --- live$: 3 ticks ---

// console.log('\n=== live$ (3 ticks @ 1s) ===');
// await new Promise<void>((resolve) => {
//   live$(resolution1s)
//     .pipe(take(3))
//     .subscribe({
//       next: (acc) => {
//         const [newTs] = acc.added;
//         console.log(`  tick: state.size=${acc.state.size}  added=${newTs}`);
//       },
//       complete: resolve,
//     });
// });

// --- chartData$: lo-res snapshot + hi-res live$ merged ---
// 5 min at 30s = 10 points → 2 snapshot chunks, then live ticks with added=1

console.log('\n=== chartData$ (lo=30s snapshot + hi=1s live) ===');
const fiveMinutesAgo = ts(Date.now() - 5 * 60_000);
await new Promise<void>((resolve) => {
  chartData$(ms(30_000), ms(1_000), fiveMinutesAgo)
    .pipe(take(6)) // 2 snapshot chunks + 4 live ticks
    .subscribe({
      next: (acc) => {
        console.log(`  emit: state.size=${acc.state.size}  added=${acc.added.size}  removed=${acc.removed.size}`);
      },
      complete: resolve,
    });
});

import { type Observable, of, concat } from 'rxjs';
import { concatMap, map } from 'rxjs/operators';
import { type Acc, type Data, type Milliseconds, type Timestamp, ts } from '../types.ts';
import { getSnapshot } from '../timeseries.ts';

export type EvictionOptions = {
  retainMs: Milliseconds; // keep hi-res ticks younger than this (e.g. 60 min)
  bucketMs: Milliseconds; // evict in chunks of this size (e.g. 30 min)
  lo: Milliseconds;       // resolution for the replacement lo-res snapshot
};

// Wraps a live tick stream and evicts old ticks in time-bucket batches.
//
// When a new tick arrives and the oldest buffered tick is old enough that a full
// `bucketMs` of ticks falls outside the `retainMs` window, those ticks are:
//   1. Removed from the stream (emitted as `removed` keys)
//   2. Replaced by a lo-res snapshot of the same time range
//
// The eviction is merged into the first snapshot chunk (frame-safe: one atomic
// emission carries both removed old keys and added replacement keys).
// Multiple expired buckets are drained in a single concatMap call.
export function managedLive$(
  ticks$: Observable<Acc<Data>>,
  { retainMs, bucketMs, lo }: EvictionOptions,
): Observable<Acc<Data>> {
  const tickBuffer: Timestamp[] = [];

  return ticks$.pipe(
    concatMap((tickAcc) => {
      const tick = [...tickAcc.added][0]!;
      tickBuffer.push(tick);

      const replacements: Observable<Acc<Data>>[] = [];

      // Drain all evictable buckets — handles catching up after a long pause
      while (tickBuffer.length > 0) {
        const bucketStart = tickBuffer[0];
        const bucketEnd = ts(bucketStart + bucketMs);

        // Only evict once the full bucket is older than retainMs
        if (tick - bucketEnd < retainMs) break;

        // Collect all ticks that fall within this bucket
        let i = 0;
        while (i < tickBuffer.length && tickBuffer[i] <= bucketEnd) i++;
        const evicted = tickBuffer.splice(0, i);

        const removedKeys = new Set<Timestamp>(evicted);

        // Replace evicted ticks with a lo-res snapshot of the same window.
        // Merge the removal into the first chunk so the chart sees one atomic diff.
        replacements.push(
          getSnapshot(lo, bucketStart, bucketEnd).pipe(
            map((chunk, j) => (j === 0 ? { ...chunk, removed: removedKeys } : chunk)),
          ),
        );
      }

      // Emit all replacements first, then the new live tick
      return replacements.length > 0 ? concat(...replacements, of(tickAcc)) : of(tickAcc);
    }),
  );
}

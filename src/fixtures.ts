import { from } from 'rxjs';
import { scan, bufferCount, map } from 'rxjs/operators';
import { type Acc, type Data, type Milliseconds, type Timestamp, ts, emptyAcc } from './types.ts';

function addPoint(acc: Acc<Data>, timestamp: Timestamp): Acc<Data> {
  return {
    state: new Map(acc.state).set(timestamp, { update: timestamp }),
    added: new Set([timestamp]),
    removed: new Set(),
  };
}

// Synchronous stand-in for getSnapshot: emits buffered Acc chunks
export function makeSnapshot(
  count: number,
  resolution: Milliseconds,
  { chunkSize = 5, startTs = 1_000 }: { chunkSize?: number; startTs?: number } = {},
) {
  const timestamps = Array.from({ length: count }, (_, i) => ts(startTs + i * resolution));
  return from(timestamps).pipe(
    scan(addPoint, emptyAcc<Data>()),
    bufferCount(chunkSize),
    map((batch) => ({
      state: batch.at(-1)!.state,
      added: new Set(batch.flatMap((a) => [...a.added])) as Set<Timestamp>,
      removed: new Set<Timestamp>(),
    })),
  );
}

// Synchronous stand-in for live$: emits one Acc per tick, added.size === 1
export function makeLive(
  ticks: number,
  resolution: Milliseconds,
  { startTs = 100_000 }: { startTs?: number } = {},
) {
  const timestamps = Array.from({ length: ticks }, (_, i) => ts(startTs + i * resolution));
  return from(timestamps).pipe(scan(addPoint, emptyAcc<Data>()));
}

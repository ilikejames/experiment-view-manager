import { Observable, interval, from } from 'rxjs';
import { scan, map, bufferCount } from 'rxjs/operators';
import { type Acc, type Data, type Milliseconds, type Timestamp, ts, ms, emptyAcc } from './types.ts';

const DEFAULT_RANGE: Milliseconds = ms(60 * 60 * 1000); // 1 hour
const SNAPSHOT_CHUNK = 5; // points per buffered snapshot emission

function generateTimestamps(resolution: Milliseconds, start: Timestamp, end: Timestamp): Timestamp[] {
  const result: Timestamp[] = [];
  for (let t = start; t <= end; t += resolution) {
    result.push(ts(t));
  }
  return result;
}

function accumulate(acc: Acc<Data>, timestamp: Timestamp): Acc<Data> {
  return {
    state: new Map(acc.state).set(timestamp, { update: timestamp }),
    added: new Set([timestamp]),
    removed: new Set(),
  };
}

// Emits buffered chunks — each emission contains SNAPSHOT_CHUNK newly-added points
export function getSnapshot(
  resolution: Milliseconds,
  rangeFrom?: Timestamp,
  rangeTo?: Timestamp,
): Observable<Acc<Data>> {
  console.log(`getSnapshot resolution=${resolution}ms from=${rangeFrom ?? 'undefined'} to=${rangeTo ?? 'undefined'}`);
  const now = ts(Date.now());
  const end = rangeTo ?? now;
  const start = rangeFrom ?? ts(now - DEFAULT_RANGE);
  const timestamps = generateTimestamps(resolution, start, end);

  return from(timestamps).pipe(
    scan(accumulate, emptyAcc<Data>()),
    bufferCount(SNAPSHOT_CHUNK),
    map((batch) => ({
      state: batch.at(-1)!.state,
      added: new Set(batch.flatMap((a) => [...a.added])) as Set<Timestamp>,
      removed: new Set<Timestamp>(),
    })),
  );
}

// Ticks at `resolution`, each emission adds one new point
export function live$(resolution: Milliseconds): Observable<Acc<Data>> {
  console.log(`live$ resolution=${resolution}ms`);
  return interval(resolution).pipe(
    map(() => ts(Date.now())),
    scan(accumulate, emptyAcc<Data>()),
  );
}


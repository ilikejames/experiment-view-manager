import { type Observable, concat } from 'rxjs';
import { scan } from 'rxjs/operators';
import { type Acc, type Data, type Milliseconds, type Timestamp, emptyAcc } from './types.ts';
import { getSnapshot, live$ } from './timeseries.ts';

function merge(merged: Acc<Data>, update: Acc<Data>): Acc<Data> {
  return {
    state: new Map([...merged.state, ...update.state]),
    added: update.added,
    removed: update.removed,
  };
}

export function mergeFeeds(
  snapshot$: Observable<Acc<Data>>,
  live$: Observable<Acc<Data>>,
): Observable<Acc<Data>> {
  return concat(snapshot$, live$).pipe(scan(merge, emptyAcc<Data>()));
}

// Sequences snapshot (lo-res) then live$ (hi-res), merging both into a single growing Acc
export function chartData$(
  lo: Milliseconds,
  hi: Milliseconds,
  rangeFrom?: Timestamp,
  rangeTo?: Timestamp,
) {
  console.log(`chartData$ lo=${lo}ms hi=${hi}ms`);
  return mergeFeeds(getSnapshot(lo, rangeFrom, rangeTo), live$(hi));
}

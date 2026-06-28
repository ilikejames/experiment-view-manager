import { concat, EMPTY, type Observable } from 'rxjs';
import { scan } from 'rxjs/operators';
import { type Acc, type Data, type Milliseconds, type Timestamp, emptyAcc } from '../types.ts';
import { getSnapshot, live$ } from '../timeseries.ts';
import { managedLive$, type EvictionOptions } from './managed-live.ts';

// Shared accumulator: new update wins on key conflicts (hi-res overwrites lo-res for same ts).
function mergeAcc(acc: Acc<Data>, update: Acc<Data>): Acc<Data> {
  return {
    state: new Map([...acc.state, ...update.state]),
    added: update.added,
    removed: update.removed,
  };
}

// Extends managedChartData$ with a hi-res "warm window" snapshot loaded at startup.
//
// Stream order:
//   1. Lo-res snapshot  [rangeFrom, rangeTo] — full historical context
//   2. Hi-res snapshot  [warmFrom, warmTo]   — pre-loads the recent window at fine resolution
//   3. Managed live ticks                    — hi-res going forward, with eviction
//
// The warm window keys flow into baseKeys inside viewManager, so they are protected
// from zoom eviction. Zoom requests that fall within the warm window will re-fetch
// (the range is not in loadedEntries), but the state already has the data.
export function warmChartData$(
  lo: Milliseconds,
  hi: Milliseconds,
  warmFrom: Timestamp,
  warmTo: Timestamp,
  eviction: EvictionOptions,
  rangeFrom?: Timestamp,
  rangeTo?: Timestamp,
): Observable<Acc<Data>> {
  return concat(
    getSnapshot(lo, rangeFrom, rangeTo),
    getSnapshot(hi, warmFrom, warmTo),
    managedLive$(live$(hi), eviction),
  ).pipe(scan(mergeAcc, emptyAcc<Data>()));
}

// Synchronous test/fixture variant — no live$ ticks, useful for unit tests.
export function warmBaseOnly$(
  lo: Milliseconds,
  hi: Milliseconds,
  warmFrom: Timestamp,
  warmTo: Timestamp,
  rangeFrom?: Timestamp,
  rangeTo?: Timestamp,
): Observable<Acc<Data>> {
  return concat(
    getSnapshot(lo, rangeFrom, rangeTo),
    getSnapshot(hi, warmFrom, warmTo),
    EMPTY as Observable<Acc<Data>>,
  ).pipe(scan(mergeAcc, emptyAcc<Data>()));
}

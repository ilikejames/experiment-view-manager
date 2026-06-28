import { type Observable, Subject, EMPTY, merge, from } from 'rxjs';
import { switchMap, scan, concatMap } from 'rxjs/operators';
import { type Acc, type Data, type Milliseconds, type Timestamp, ts, emptyAcc } from './types.ts';
import { getSnapshot } from './timeseries.ts';

export type ViewRange = { from: Timestamp; to: Timestamp };

type LoadedRange = ViewRange;

// Returns sub-ranges of zoom not covered by any previously-loaded hi-res range.
// A gap between two loaded ranges (or before the first / after the last) becomes a fetch target.
function findUnloaded(zoom: ViewRange, loaded: LoadedRange[], hi: Milliseconds): ViewRange[] {
  const relevant = loaded
    .filter((r) => r.to >= zoom.from && r.from <= zoom.to)
    .sort((a, b) => a.from - b.from);

  const unloaded: ViewRange[] = [];
  let cursor = zoom.from;

  for (const r of relevant) {
    if (r.from > cursor) {
      unloaded.push({ from: cursor, to: ts(r.from - hi) });
    }
    cursor = ts(Math.max(cursor, r.to + hi));
  }

  if (cursor <= zoom.to) {
    unloaded.push({ from: cursor, to: zoom.to });
  }

  return unloaded;
}

// Applies an incremental update onto the current state via added/removed.
// Using added (not full state spread) ensures zoom-loaded hi-res points are not
// overwritten when a subsequent lo-res base update arrives with a smaller state map.
function applyUpdate(current: Acc<Data>, update: Acc<Data>): Acc<Data> {
  const state = new Map(current.state);
  for (const t of update.added) {
    state.set(t, update.state.get(t)!);
  }
  for (const t of update.removed) {
    state.delete(t);
  }
  return { state, added: update.added, removed: update.removed };
}

// Extends a base stream (typically chartData$) with on-demand hi-res loading.
// zoom$ accepts viewport range requests; data$ emits the merged accumulated state.
export function viewManager(base$: Observable<Acc<Data>>, hi: Milliseconds) {
  const zoom$ = new Subject<ViewRange>();
  const loadedRanges: LoadedRange[] = [];

  const zoomed$ = zoom$.pipe(
    switchMap((range) => {
      const unloaded = findUnloaded(range, loadedRanges, hi);
      if (unloaded.length === 0) {
        console.log(`  zoom [${range.from}→${range.to}]: fully cached`);
        return EMPTY;
      }
      console.log(`  zoom [${range.from}→${range.to}]: ${unloaded.length} gap(s) to fetch`);
      return from(unloaded).pipe(
        concatMap((sub) => {
          loadedRanges.push(sub);
          return getSnapshot(hi, sub.from, sub.to);
        }),
      );
    }),
  );

  const data$ = merge(base$, zoomed$).pipe(
    scan(applyUpdate, emptyAcc<Data>()),
  );

  return { zoom$, data$ };
}

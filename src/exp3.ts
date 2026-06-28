import { type Observable, Subject, EMPTY, merge, from, of } from 'rxjs';
import { switchMap, scan, concatMap, tap, map } from 'rxjs/operators';
import { type Acc, type Data, type Milliseconds, type Timestamp, ts, emptyAcc } from './types.ts';
import { getSnapshot } from './timeseries.ts';

export type ViewRange = { from: Timestamp; to: Timestamp; resolution: Milliseconds };

type LoadedRangeEntry = {
  range: ViewRange;
  keys: Set<Timestamp>;
};

// Returns sub-ranges of zoom not covered by cached entries at an equal or finer resolution.
// Entries at a coarser resolution than the zoom are ignored — they can't satisfy the request.
function findUnloaded(zoom: ViewRange, loaded: ViewRange[]): ViewRange[] {
  const hi = zoom.resolution;
  const relevant = loaded
    .filter(
      (r) =>
        r.to >= zoom.from &&
        r.from <= zoom.to &&
        r.resolution <= zoom.resolution, // finer-or-equal cached data satisfies this zoom
    )
    .sort((a, b) => a.from - b.from);

  const unloaded: ViewRange[] = [];
  let cursor = zoom.from;

  for (const r of relevant) {
    if (r.from > cursor) {
      unloaded.push({ from: cursor, to: ts(r.from - hi), resolution: zoom.resolution });
    }
    cursor = ts(Math.max(cursor, r.to + hi));
  }

  if (cursor <= zoom.to) {
    unloaded.push({ from: cursor, to: zoom.to, resolution: zoom.resolution });
  }

  return unloaded;
}

function applyUpdate(current: Acc<Data>, update: Acc<Data>): Acc<Data> {
  const state = new Map(current.state);
  // Remove before add: when the same timestamp appears in both sets (e.g. a coarse key
  // being replaced by a fine-resolution fetch at the same instant), the new value wins.
  for (const t of update.removed) {
    state.delete(t);
  }
  for (const t of update.added) {
    state.set(t, update.state.get(t)!);
  }
  return { state, added: update.added, removed: update.removed };
}

export function viewManager(base$: Observable<Acc<Data>>) {
  const zoom$ = new Subject<ViewRange>();

  const baseKeys = new Set<Timestamp>();
  const loadedEntries: LoadedRangeEntry[] = [];

  const zoomed$ = zoom$.pipe(
    switchMap((range) => {
      // Keep entries that overlap spatially AND are at same or finer resolution.
      // Everything else — non-overlapping OR coarser resolution — is evicted.
      const overlapping = loadedEntries.filter(
        (e) =>
          e.range.to >= range.from &&
          e.range.from <= range.to &&
          e.range.resolution <= range.resolution,
      );
      const toEvict = loadedEntries.filter(
        (e) =>
          e.range.to < range.from ||
          e.range.from > range.to ||
          e.range.resolution > range.resolution,
      );

      const removedKeys = new Set<Timestamp>();
      for (const entry of toEvict) {
        for (const t of entry.keys) {
          if (!baseKeys.has(t)) removedKeys.add(t);
        }
      }

      loadedEntries.length = 0;
      loadedEntries.push(...overlapping);

      const unloaded = findUnloaded(range, overlapping.map((e) => e.range));

      if (unloaded.length === 0 && removedKeys.size === 0) {
        console.log(`  zoom [${range.from}→${range.to}] @${range.resolution}ms: fully cached`);
        return EMPTY;
      }

      if (removedKeys.size > 0) console.log(`  evicting ${removedKeys.size} keys`);
      if (unloaded.length > 0)
        console.log(`  zoom [${range.from}→${range.to}] @${range.resolution}ms: ${unloaded.length} gap(s) to fetch`);

      const fetch$ = from(unloaded).pipe(
        concatMap((sub) => {
          const entry: LoadedRangeEntry = { range: sub, keys: new Set() };
          loadedEntries.push(entry);
          return getSnapshot(sub.resolution, sub.from, sub.to).pipe(
            tap((chunk) => chunk.added.forEach((t) => entry.keys.add(t))),
          );
        }),
      );

      if (unloaded.length === 0) {
        return of<Acc<Data>>({ state: new Map(), added: new Set(), removed: removedKeys });
      }

      return removedKeys.size > 0
        ? fetch$.pipe(map((chunk, i) => (i === 0 ? { ...chunk, removed: removedKeys } : chunk)))
        : fetch$;
    }),
  );

  const trackedBase$ = base$.pipe(
    tap((acc) => acc.added.forEach((t) => baseKeys.add(t))),
  );

  const data$ = merge(trackedBase$, zoomed$).pipe(
    scan(applyUpdate, emptyAcc<Data>()),
  );

  return { zoom$, data$ };
}

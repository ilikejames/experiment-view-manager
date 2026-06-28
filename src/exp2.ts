import { type Observable, Subject, EMPTY, merge, from, of } from 'rxjs';
import { switchMap, scan, concatMap, tap, map } from 'rxjs/operators';
import { type Acc, type Data, type Milliseconds, type Timestamp, ts, emptyAcc } from './types.ts';
import { getSnapshot } from './timeseries.ts';

export type ViewRange = { from: Timestamp; to: Timestamp };

// Bundles a fetched sub-range with the hi-res keys that came from it, so we know
// exactly what to evict (and what to protect against eviction via baseKeys).
type LoadedRangeEntry = {
  range: ViewRange;
  keys: Set<Timestamp>;
};

function findUnloaded(zoom: ViewRange, loaded: ViewRange[], hi: Milliseconds): ViewRange[] {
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

export function viewManager(base$: Observable<Acc<Data>>, hi: Milliseconds) {
  const zoom$ = new Subject<ViewRange>();

  // Keys produced by the base stream (lo-res snapshot + live ticks).
  // Protected from eviction: the base layer owns these regardless of whether
  // a hi-res zoom range happened to cover the same timestamp.
  const baseKeys = new Set<Timestamp>();

  // One entry per fetched sub-range. Accumulates hi-res keys via tap so we
  // can evict them precisely without re-generating timestamps.
  const loadedEntries: LoadedRangeEntry[] = [];

  const zoomed$ = zoom$.pipe(
    switchMap((range) => {
      // Split loaded entries by whether they overlap the incoming viewport.
      const overlapping = loadedEntries.filter(
        (e) => e.range.to >= range.from && e.range.from <= range.to,
      );
      const nonOverlapping = loadedEntries.filter(
        (e) => e.range.to < range.from || e.range.from > range.to,
      );

      // Hi-res keys from non-overlapping ranges can be evicted —
      // but skip any key the base stream also produced.
      const removedKeys = new Set<Timestamp>();
      for (const entry of nonOverlapping) {
        for (const t of entry.keys) {
          if (!baseKeys.has(t)) removedKeys.add(t);
        }
      }

      loadedEntries.length = 0;
      loadedEntries.push(...overlapping);

      const unloaded = findUnloaded(range, overlapping.map((e) => e.range), hi);

      if (unloaded.length === 0 && removedKeys.size === 0) {
        console.log(`  zoom [${range.from}→${range.to}]: fully cached`);
        return EMPTY;
      }

      if (removedKeys.size > 0) console.log(`  evicting ${removedKeys.size} hi-res keys`);
      if (unloaded.length > 0) console.log(`  zoom [${range.from}→${range.to}]: ${unloaded.length} gap(s) to fetch`);

      const fetch$ = from(unloaded).pipe(
        concatMap((sub) => {
          const entry: LoadedRangeEntry = { range: sub, keys: new Set() };
          loadedEntries.push(entry);
          return getSnapshot(hi, sub.from, sub.to).pipe(
            tap((chunk) => chunk.added.forEach((t) => entry.keys.add(t))),
          );
        }),
      );

      // Eviction only — new viewport is already fully cached, just prune old ranges.
      if (unloaded.length === 0) {
        return of<Acc<Data>>({ state: new Map(), added: new Set(), removed: removedKeys });
      }

      // Merge removed into the first fetch chunk so one atomic emission carries both
      // the eviction signal and the new data. A frame-based scheduler (animationFrameScheduler)
      // batching rapid emissions could otherwise drop the transient removed set before render.
      return removedKeys.size > 0
        ? fetch$.pipe(map((chunk, i) => (i === 0 ? { ...chunk, removed: removedKeys } : chunk)))
        : fetch$;
    }),
  );

  // Track which keys arrived via base so eviction never removes them.
  const trackedBase$ = base$.pipe(
    tap((acc) => acc.added.forEach((t) => baseKeys.add(t))),
  );

  const data$ = merge(trackedBase$, zoomed$).pipe(
    scan(applyUpdate, emptyAcc<Data>()),
  );

  return { zoom$, data$ };
}

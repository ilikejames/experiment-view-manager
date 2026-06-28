# Timeseries Data Management — Experiment Notes

Core idea: maintain a `Map<Timestamp, Data>` for a chart with zoom/pan. Each emission is an `Acc<T>` diff — `state` (full map), `added` (new keys), `removed` (evicted keys) — so the chart renderer only redraws what changed.

---

## Shared Primitives (`src/types.ts`, `src/timeseries.ts`, `src/chart.ts`)

- **Branded types** — `Timestamp` and `Milliseconds` prevent silent arithmetic mix-ups.
- **`Acc<T>`** — `{ state: Map<Timestamp, T>, added: Set<Timestamp>, removed: Set<Timestamp> }`. Every operator works in diffs, not full snapshots.
- **`getSnapshot(resolution, from?, to?)`** — synchronous, emits in `bufferCount(5)` chunks. Each chunk carries the cumulative state + a 5-key `added` set.
- **`live$(resolution)`** — `interval`-based, one point per tick.
- **`chartData$(lo, hi)`** — `concat(snapshot, live$)` through `scan(merge)`. The `merge` reducer spreads both state maps so all points accumulate.
- **`applyUpdate`** (exp1+) — unlike `merge`, only touches `added`/`removed`. Prevents a later lo-res base emission from clobbering hi-res zoom data already in state.
- **`viewport.ts`** — `resolutionForViewport(pixelWidth, from, to)` returns the smallest multiple of 1 000 ms that keeps point density ≤ 1 point/pixel.

---

## Exp 1 — Zoom, no eviction (`src/exp1.ts`)

`viewManager(base$, hi)` wraps `chartData$` and adds on-demand hi-res loading.

- `zoom$: Subject<ViewRange>` accepts `{ from, to }` requests.
- `findUnloaded(zoom, loadedRanges, hi)` — range arithmetic finds sub-ranges not yet covered; uses `hi` to compute gap boundaries.
- `switchMap` cancels in-flight fetches when a new zoom arrives; `concatMap` inside loads each gap in order.
- `loadedRanges` grows indefinitely — no eviction.
- **`data$`** = `merge(base$, zoomed$).pipe(scan(applyUpdate))`.

**Limitation:** state is unbounded. Every zoom range ever visited stays in memory.

---

## Exp 2 — Zoom + eviction (`src/exp2.ts`)

Extends exp1 with range-level eviction when the user pans to a disjoint viewport.

- **`LoadedRangeEntry`** — bundles `{ range: ViewRange, keys: Set<Timestamp> }` so we know exactly which hi-res keys came from each sub-range.
- **`baseKeys: Set<Timestamp>`** — populated via `trackedBase$ = base$.pipe(tap(acc => acc.added.forEach(t => baseKeys.add(t))))`. Keys the base stream ever produced are never evicted, even if a zoom happened to load the same timestamp.
- **Eviction** — on each zoom: split `loadedEntries` into overlapping (keep) vs non-overlapping (evict). Build `removedKeys` from evicted entries, skipping any key in `baseKeys`.
- **Frame-safe eviction** — `removed` is merged into the **first fetch chunk** rather than emitted as a separate signal. A frame-based scheduler (`animationFrameScheduler`) batching rapid emissions can never drop the transient removal. `concat(eviction$, fetch$)` was the old approach; now it's `fetch$.pipe(map((chunk, i) => i === 0 ? { ...chunk, removed } : chunk))`.
- Pure-eviction case (new viewport already cached, old ranges need pruning) still emits a standalone signal via `of(...)`.

---

## Exp 3 — Resolution-aware zoom (`src/exp3.ts`)

Adds `resolution: Milliseconds` to `ViewRange`. `viewManager` drops the fixed `hi` parameter — resolution comes from each zoom request.

- **Cache validity** — a loaded entry satisfies a zoom only if `entry.range.resolution <= zoom.resolution` (finer-or-equal cached data satisfies a coarser request; coarser cached data does not satisfy a finer request).
- **Eviction extended** — entries are evicted for spatial non-overlap OR for being at a coarser resolution than the new zoom (`entry.range.resolution > zoom.resolution`).
- **`applyUpdate` order fixed** — `removed` applied before `added`. When zooming in, the same timestamp exists in both sets (old coarse key being replaced by new fine data at the same instant); remove-first means the new value wins.
- `findUnloaded` returns sub-ranges with the zoom's resolution so `getSnapshot` is called at the right granularity.

**Behaviour summary:**
- Zoom in (finer res) → evicts coarser cached data, re-fetches at fine resolution.
- Zoom out (coarser res) → fine cached data satisfies the request; no re-fetch.

---

## Exp 4 — Live tick memory management (`src/exp4/`)

Long-running processes accumulate hi-res live ticks indefinitely. Exp4 bounds memory by evicting old ticks in time-bucket batches and replacing them with a coarser snapshot.

### `managed-live.ts`

`managedLive$(ticks$, { retainMs, bucketMs, lo })` wraps any tick stream:

- Maintains `tickBuffer: Timestamp[]` of live tick timestamps.
- On each tick, checks if `currentTick - (oldest + bucketMs) >= retainMs`. If so, the oldest `bucketMs` of ticks is past the retention window.
- Drains **all** expired buckets in a single `concatMap` call (`while` loop) — handles catching up after a pause.
- Each bucket: splice ticks out of the buffer → `getSnapshot(lo, bucketStart, bucketEnd)` → merge `removed = {evictedTickKeys}` into the first snapshot chunk (frame-safe atomic evict+replace).
- Emits replacement snapshots first, then the new live tick.

### `view-manager.ts`

Identical to exp3 with one fix in `trackedBase$`:

```
acc.removed.forEach(t => baseKeys.delete(t));  // ← new
acc.added.forEach(t => baseKeys.add(t));
```

**Remove-before-add** is critical: a lo-res replacement key can share a timestamp with the tick it replaces. Add-first would immediately delete the replacement entry; remove-first lets it survive in `baseKeys`.

Without this fix, old tick timestamps would stay in `baseKeys` forever (blocking future zoom eviction) and lo-res replacement keys would not be protected.

### `chart.ts`

`managedChartData$(lo, hi, eviction, rangeFrom?, rangeTo?)` — thin wrapper wiring `managedLive$(live$(hi), eviction)` into `mergeFeeds`.

---

## Exp 5 — Warm window pre-loading (`src/exp5/`)

**Problem:** `live$()` starts from *now*. The hour before page load exists only as lo-res snapshot data. The user sees coarse data for the recent past until they explicitly zoom in.

**Solution:** at startup, eagerly load a hi-res snapshot for `[warmFrom, warmTo]` as part of the base stream.

### `chart.ts`

`warmChartData$(lo, hi, warmFrom, warmTo, eviction, rangeFrom?, rangeTo?)` sequences three streams through a single `scan(mergeAcc)`:

1. `getSnapshot(lo, rangeFrom, rangeTo)` — full lo-res history
2. `getSnapshot(hi, warmFrom, warmTo)` — hi-res warm window (loaded once at startup)
3. `managedLive$(live$(hi), eviction)` — hi-res live ticks going forward, with bucket eviction

The warm window keys enter `baseKeys` via `trackedBase$` and are permanently protected from zoom eviction.

`view-manager.ts` and `managed-live.ts` are unchanged from exp4.

### Known limitation

The warm window is part of `base$`, not registered in `loadedEntries`. When the user zooms to a sub-range of the warm window, `findUnloaded` sees no cached entries and re-fetches from `getSnapshot` — even though the data is already in state. The redundant fetch is harmless (keys are re-added to the same values and then cached in `loadedEntries` for subsequent zooms), but it is wasted work.

**Potential fix:** pre-populate `loadedEntries` in `viewManager` with the warm range at startup (requires passing `warmFrom`/`warmTo`/`hi` to `viewManager`, or emitting a metadata signal from `base$`). Not implemented.

---

## Key design patterns across all experiments

| Concern | Approach |
|---|---|
| Incremental rendering | `Acc<T>` diffs — chart only processes `added`/`removed`, not full state |
| Frame safety | Eviction `removed` merged into first fetch chunk — one atomic diff per viewport change |
| Base key protection | `baseKeys: Set<Timestamp>` — lo-res and live keys immune to zoom eviction |
| Remove-before-add | Both `applyUpdate` and `trackedBase$` delete before inserting — new value wins when timestamp appears in both sets |
| Resolution cache | Entry valid if `entry.resolution <= zoom.resolution` — fine data satisfies coarse requests |
| Tick eviction | `managedLive$` time-bucket eviction — `while` loop drains all expired buckets per tick |

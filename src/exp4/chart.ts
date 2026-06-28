import { type Milliseconds, type Timestamp } from '../types.ts';
import { getSnapshot, live$ } from '../timeseries.ts';
import { mergeFeeds } from '../chart.ts';
import { managedLive$, type EvictionOptions } from './managed-live.ts';

// Like chartData$ but wraps live$ in managedLive$ so old hi-res ticks are
// periodically replaced with a coarser snapshot to bound memory growth.
export function managedChartData$(
  lo: Milliseconds,
  hi: Milliseconds,
  eviction: EvictionOptions,
  rangeFrom?: Timestamp,
  rangeTo?: Timestamp,
) {
  return mergeFeeds(
    getSnapshot(lo, rangeFrom, rangeTo),
    managedLive$(live$(hi), eviction),
  );
}

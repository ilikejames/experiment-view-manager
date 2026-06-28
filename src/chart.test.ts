import { describe, test, expect } from 'bun:test';
import { lastValueFrom } from 'rxjs';
import { toArray } from 'rxjs/operators';
import { mergeFeeds } from './chart.ts';
import { makeSnapshot, makeLive } from './fixtures.ts';
import { ms } from './types.ts';

const LO = ms(30_000); // 30s — snapshot resolution
const HI = ms(1_000);  // 1s  — live resolution

async function collect(obs: ReturnType<typeof mergeFeeds>) {
  return lastValueFrom(obs.pipe(toArray()));
}

describe('mergeFeeds', () => {
  test('emits snapshot chunks before live ticks', async () => {
    const emissions = await collect(mergeFeeds(makeSnapshot(10, LO), makeLive(3, HI)));

    // 10 points / chunkSize 5 = 2 snapshot chunks, then 3 live ticks
    expect(emissions).toHaveLength(5);
    expect(emissions[0]!.added.size).toBe(5); // chunk 1
    expect(emissions[1]!.added.size).toBe(5); // chunk 2
    expect(emissions[2]!.added.size).toBe(1); // live tick
    expect(emissions[3]!.added.size).toBe(1);
    expect(emissions[4]!.added.size).toBe(1);
  });

  test('state grows monotonically across both phases', async () => {
    const emissions = await collect(mergeFeeds(makeSnapshot(10, LO), makeLive(3, HI)));
    const sizes = emissions.map((a) => a.state.size);

    expect(sizes).toEqual([5, 10, 11, 12, 13]);
  });

  test('snapshot state is preserved into the live phase', async () => {
    // 4 snapshot points (1 chunk), then 1 live tick at a distinct timestamp range
    const emissions = await collect(
      mergeFeeds(
        makeSnapshot(4, LO, { chunkSize: 4 }),
        makeLive(1, HI, { startTs: 200_000 }),
      ),
    );

    const last = emissions.at(-1)!;
    expect(last.state.size).toBe(5);
    // All snapshot keys are below the live range
    const snapshotKeys = [...last.state.keys()].filter((t) => t < 200_000);
    expect(snapshotKeys).toHaveLength(4);
  });

  test('snapshot timestamps are spaced by lo resolution', async () => {
    const emissions = await collect(mergeFeeds(makeSnapshot(3, LO, { chunkSize: 3 }), makeLive(0, HI)));

    const keys = [...emissions[0]!.state.keys()].sort((a, b) => a - b);
    expect(keys[1]! - keys[0]!).toBe(LO);
    expect(keys[2]! - keys[1]!).toBe(LO);
  });

  test('live timestamps are spaced by hi resolution', async () => {
    const emissions = await collect(mergeFeeds(makeSnapshot(0, LO), makeLive(3, HI)));

    const keys = [...emissions.at(-1)!.state.keys()].sort((a, b) => a - b);
    expect(keys[1]! - keys[0]!).toBe(HI);
    expect(keys[2]! - keys[1]!).toBe(HI);
  });

  test('handles partial final snapshot chunk', async () => {
    // 7 points with chunkSize 3 → chunks of 3, 3, 1
    const emissions = await collect(mergeFeeds(makeSnapshot(7, LO, { chunkSize: 3 }), makeLive(2, HI)));

    expect(emissions).toHaveLength(5); // 3 snapshot chunks + 2 live ticks
    expect(emissions[0]!.added.size).toBe(3);
    expect(emissions[1]!.added.size).toBe(3);
    expect(emissions[2]!.added.size).toBe(1); // partial last chunk
    expect(emissions[3]!.added.size).toBe(1); // live
    expect(emissions[4]!.added.size).toBe(1); // live
  });

  test('empty snapshot passes straight through to live', async () => {
    const emissions = await collect(mergeFeeds(makeSnapshot(0, LO), makeLive(3, HI)));

    expect(emissions).toHaveLength(3);
    emissions.forEach((a) => expect(a.added.size).toBe(1));
  });

  test('removed is always empty (no eviction yet)', async () => {
    const emissions = await collect(mergeFeeds(makeSnapshot(5, LO), makeLive(2, HI)));
    emissions.forEach((a) => expect(a.removed.size).toBe(0));
  });
});

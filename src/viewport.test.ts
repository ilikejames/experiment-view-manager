import { test, expect, describe } from 'bun:test';
import { ms, ts } from './types.ts';
import { resolutionForViewport } from './viewport.ts';

const s = (n: number) => ts(n * 1_000);  // seconds → Timestamp
const m = (n: number) => ts(n * 60_000); // minutes → Timestamp

describe('resolutionForViewport', () => {
  test('zoomed in close: always at least 1_000ms even when msPerPixel < 1s', () => {
    // 100px over 5s = 50ms/pixel — still returns minimum 1_000ms
    expect(resolutionForViewport(100, s(0), s(5))).toBe(ms(1_000));
  });

  test('exactly 1s per pixel stays at 1_000ms', () => {
    // 60px over 60s = 1000ms/pixel
    expect(resolutionForViewport(60, s(0), s(60))).toBe(ms(1_000));
  });

  test('just over 1s per pixel rounds up to 2_000ms', () => {
    // 59px over 60s ≈ 1016ms/pixel → ceil to 2_000ms
    expect(resolutionForViewport(59, s(0), s(60))).toBe(ms(2_000));
  });

  test('1 hour over 1000px → 4_000ms', () => {
    // 3_600_000ms / 1000px = 3600ms/pixel → ceil(3.6) * 1000 = 4_000ms
    expect(resolutionForViewport(1_000, m(0), m(60))).toBe(ms(4_000));
  });

  test('1 day over 1000px → 87_000ms', () => {
    // 86_400_000ms / 1000px = 86400ms/px → ceil(86.4) * 1000 = 87_000ms
    expect(resolutionForViewport(1_000, ts(0), ts(86_400_000))).toBe(ms(87_000));
  });

  test('wider viewport for the same range → finer resolution', () => {
    const narrow = resolutionForViewport(200, m(0), m(60));
    const wide = resolutionForViewport(2_000, m(0), m(60));
    expect(wide).toBeLessThan(narrow);
  });

  test('result is always a multiple of 1_000ms', () => {
    const cases = [
      [347, ts(0), ts(500_000)],
      [1920, ts(0), ts(7_200_000)],
      [800, ts(0), ts(43_200_000)],
    ] as const;

    for (const [px, from, to] of cases) {
      const r = resolutionForViewport(px, from, to);
      expect(r % 1_000).toBe(0);
    }
  });
});

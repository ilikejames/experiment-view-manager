import { type Milliseconds, type Timestamp, ms } from './types.ts';

// Returns the coarsest multiple-of-1s resolution that keeps point density
// at or below one point per pixel (no sub-pixel rendering).
//
// e.g. 600px over 60s → 100ms/px → 1_000ms
//      1000px over 1h  → 3600ms/px → 4_000ms
//      1000px over 1d  → 86400ms/px → 87_000ms
export function resolutionForViewport(
  pixelWidth: number,
  from: Timestamp,
  to: Timestamp,
): Milliseconds {
  const msPerPixel = (to - from) / pixelWidth;
  return ms(Math.max(1_000, Math.ceil(msPerPixel / 1_000) * 1_000));
}

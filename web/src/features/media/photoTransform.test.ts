import { expect, test } from 'vitest';
import { constrainPhoto, zoomPhoto } from './photoTransform';
const image = { width: 300, height: 200 };
const viewport = { width: 390, height: 500 };
test('keeps an unzoomed photograph centered and clamps a zoomed pan to its edges', () => {
  expect(constrainPhoto({ scale: 1, x: 100, y: -100 }, image, viewport)).toEqual({
    scale: 1,
    x: 0,
    y: 0,
  });
  expect(constrainPhoto({ scale: 3, x: 900, y: -900 }, image, viewport)).toEqual({
    scale: 3,
    x: 255,
    y: -50,
  });
});
test('preserves the image point under the pinch midpoint, including a moving midpoint', () => {
  const before = { scale: 2, x: 20, y: -10 };
  const anchor = { x: 40, y: 70 };
  const moved = { x: 50, y: 60 };
  const after = zoomPhoto(before, 1.5, anchor, moved);
  expect((moved.x - after.x) / after.scale).toBe((anchor.x - before.x) / before.scale);
  expect((moved.y - after.y) / after.scale).toBe((anchor.y - before.y) / before.scale);
});
test('bounds magnification before computing the anchor offset and resets a small image', () => {
  expect(zoomPhoto({ scale: 5, x: 0, y: 0 }, 10, { x: 50, y: 0 })).toEqual({
    scale: 6,
    x: -10,
    y: 0,
  });
  expect(constrainPhoto({ scale: 0.1, x: 50, y: 50 }, image, viewport)).toEqual({
    scale: 1,
    x: 0,
    y: 0,
  });
});

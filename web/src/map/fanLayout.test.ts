import { expect, test } from 'vitest';
import { fanLayout, fanMarkerSize, fanSpacing } from './fanLayout';

test.each([360, 390, 430, 1440])(
  'keeps complete groups separated and inside a %ipx viewport, including its edges',
  (width) => {
    const area = { left: 36, right: width - 36, top: 76, bottom: 532 };
    for (const anchor of [
      { x: width / 2, y: 290 },
      { x: 2, y: 2 },
      { x: width - 2, y: 570 },
    ]) {
      for (const count of [2, 6, 10]) {
        const positions = fanLayout(count, anchor, area)!;
        expect(positions).toHaveLength(count);
        for (const [i, p] of positions.entries()) {
          expect(p.x).toBeGreaterThanOrEqual(area.left);
          expect(p.x).toBeLessThanOrEqual(area.right);
          expect(p.y).toBeGreaterThanOrEqual(area.top);
          expect(p.y).toBeLessThanOrEqual(area.bottom);
          for (const q of positions.slice(i + 1)) {
            expect(Math.hypot(p.x - q.x, p.y - q.y)).toBeGreaterThanOrEqual(fanSpacing - 1e-8);
          }
        }
      }
    }
  },
);

test('avoids neighboring markers and controls, and falls back instead of dropping members', () => {
  const area = { left: 36, right: 354, top: 76, bottom: 532 };
  const obstacle = { left: 165, right: 225, top: 190, bottom: 260 };
  const positions = fanLayout(10, { x: 195, y: 290 }, area, [obstacle])!;
  expect(positions).toHaveLength(10);
  for (const p of positions) {
    expect(
      p.x + fanMarkerSize / 2 < obstacle.left ||
        p.x - fanMarkerSize / 2 > obstacle.right ||
        p.y + fanMarkerSize / 2 < obstacle.top ||
        p.y - fanMarkerSize / 2 > obstacle.bottom,
    ).toBe(true);
  }
  expect(fanLayout(1000000, { x: 195, y: 290 }, area)).toBeUndefined();
  expect(
    fanLayout(100, { x: 195, y: 290 }, { left: 36, right: 1404, top: 76, bottom: 850 }),
  ).toHaveLength(100);
});

test('rejects invalid geometry and single records', () => {
  const area = { left: 0, right: 300, top: 0, bottom: 500 };
  for (const n of [0, 1, 1.5, NaN, Infinity]) {
    expect(fanLayout(n, { x: 100, y: 100 }, area)).toBeUndefined();
  }
  expect(fanLayout(2, { x: NaN, y: 100 }, area)).toBeUndefined();
  expect(fanLayout(2, { x: 100, y: 100 }, { ...area, right: Infinity })).toBeUndefined();
});

import { expect, test } from 'vitest';
import { cameraLimits } from './camera';
import { bufferedViewport, clusterLevel, coversViewport } from './clusterViewport';

const view = { west: 69.2, east: 69.3, south: 41.2, north: 41.4, zoom: 14 };

test('small forward and reverse gestures retain a level; deliberate zooms split and merge', () => {
  expect(clusterLevel(14.9)).toBe(14);
  for (const zoom of [14, 14.99, 15, 15.19]) {
    expect(clusterLevel(zoom, 14)).toBe(14);
  }
  expect(clusterLevel(15.21, 14)).toBe(15);
  for (const zoom of [15.1, 15, 14.99, 14.81]) {
    expect(clusterLevel(zoom, 15)).toBe(15);
  }
  expect(clusterLevel(14.79, 15)).toBe(14);
  expect(clusterLevel(18.7, 14)).toBe(18);
  expect(clusterLevel(9.1, 18)).toBe(9);
  expect(clusterLevel(-2, 0)).toBe(0);
});

test('a buffered query survives panning and small zoom changes without changing membership', () => {
  const loaded = bufferedViewport(view, 14);
  expect(loaded.west).toBeCloseTo(69.175);
  expect(loaded.east).toBeCloseTo(69.325);
  expect(coversViewport(loaded, { ...view, west: 69.21, east: 69.31 }, 14)).toBe(true);
  expect(coversViewport(loaded, { ...view, zoom: 14.7 }, 14)).toBe(true);
  expect(coversViewport(loaded, { ...view, east: 69.34 }, 14)).toBe(false);
  expect(coversViewport(loaded, view, 15)).toBe(false);
});

test('buffering and containment handle the antimeridian, poles and world overview', () => {
  const wrapped = { ...view, west: 178, east: -178, south: 85, north: 90 };
  const loaded = bufferedViewport(wrapped, 3);
  expect(loaded.west).toBe(177);
  expect(loaded.east).toBe(-177);
  expect(loaded.north).toBe(90);
  expect(coversViewport(loaded, { ...wrapped, west: 179, east: -179 }, 3)).toBe(true);
  expect(coversViewport(loaded, { ...wrapped, west: -179, east: -178 }, 3)).toBe(true);
  expect(coversViewport(loaded, { ...wrapped, west: -170, east: -168 }, 3)).toBe(false);
  const world = bufferedViewport({ ...view, west: -170, east: 170 }, 0);
  expect(world.west).toBe(-180);
  expect(world.east).toBe(180);
  expect(coversViewport(world, { ...view, west: 178, east: -178 }, 0)).toBe(true);
});

test('the final cluster level is reachable at the camera limit after zooming in', () => {
  const maximum = cameraLimits.maxZoom;
  let level = clusterLevel(maximum - 0.8);
  for (const zoom of [maximum - 0.4, maximum - 0.1, maximum - 0.001]) {
    level = clusterLevel(zoom, level);
    expect(level).toBe(maximum - 1);
  }
  for (const previous of [0, maximum - 2, maximum - 1, maximum]) {
    expect(clusterLevel(maximum, previous)).toBe(clusterLevel(maximum));
    expect(clusterLevel(maximum - 1e-9, previous)).toBe(maximum);
  }
  level = clusterLevel(maximum, level);
  expect(level).toBe(maximum);
  for (const zoom of [maximum - 0.01, maximum - 0.1, maximum - 0.19]) {
    level = clusterLevel(zoom, level);
    expect(level).toBe(maximum);
  }
  expect(clusterLevel(maximum - 0.21, level)).toBe(maximum - 1);
});

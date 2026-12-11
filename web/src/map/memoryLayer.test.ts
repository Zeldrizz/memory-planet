// @vitest-environment jsdom
import { afterEach, beforeEach, expect, test, vi, type Mock } from 'vitest';
import type { Map as GlobeMap } from 'maplibre-gl';
import type { FeatureCollection, Point } from 'geojson';
import type { Pin } from './Globe';
import { MemoryMapLayer } from './memoryLayer';
import { pinTransitionDuration } from './pinTransitions';
const mocks = vi.hoisted(() => ({
  update: vi.fn(),
  clear: vi.fn(),
  present: vi.fn(),
  dispose: vi.fn(),
  setExpanded: vi.fn(),
}));
vi.mock('./previewMarkers', () => ({
  mapItemKey: (pin: Pin) => pin.id || 'cluster',
  MapPreviewMarkers: class {
    update = mocks.update;
    clear = mocks.clear;
    present = mocks.present;
    dispose = mocks.dispose;
    setExpanded = mocks.setExpanded;
  },
}));
vi.mock('./clusterFan', () => ({
  ClusterFan: class {
    update = vi.fn();
    open = vi.fn();
    close = vi.fn();
    dispose = vi.fn();
  },
}));
const old: Pin = { owner_id: 'owner', id: 'old', title: 'Old', lon: 1, lat: 2 };
const next: Pin = { owner_id: 'owner', id: 'next', title: 'Next', lon: 2, lat: 3 };
let layer: MemoryMapLayer;
let moving = false;
let zooming = false;
let reduced = false;
let listeners: Map<string, () => void>;
let source: {
  setData: Mock<(data: FeatureCollection<Point>) => Promise<void>>;
};
let error: Mock<() => void>;
const fitBounds = vi.fn();
beforeEach(() => {
  vi.useFakeTimers();
  moving = false;
  zooming = false;
  reduced = false;
  listeners = new Map();
  Object.defineProperty(document, 'hidden', {
    configurable: true,
    value: false,
  });
  vi.stubGlobal('matchMedia', () => ({
    get matches() {
      return reduced;
    },
    addEventListener: vi.fn(),
    removeEventListener: vi.fn(),
  }));
  source = { setData: vi.fn().mockResolvedValue(undefined) };
  error = vi.fn();
  const map = {
    on: (name: string, fn: () => void) => listeners.set(name, fn),
    off: (name: string) => listeners.delete(name),
    isMoving: () => moving,
    isZooming: () => zooming,
    getSource: () => source,
    project: ([x, y]: [number, number]) => ({ x: x * 100, y: y * 100 }),
    fitBounds,
  };
  layer = new MemoryMapLayer(map as unknown as GlobeMap, vi.fn(), vi.fn(), error);
});
afterEach(() => {
  layer.dispose();
  vi.clearAllMocks();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

test('keeps old groups while moving and replaces them with one bounded transition after stopping', async () => {
  layer.update([old], false, 'owner');
  await Promise.resolve();
  moving = true;
  listeners.get('movestart')!();
  layer.update([next], false, 'owner');
  expect(mocks.update).toHaveBeenLastCalledWith([old], false);
  moving = false;
  listeners.get('moveend')!();
  await vi.advanceTimersByTimeAsync(pinTransitionDuration + 30);
  expect(mocks.update).toHaveBeenLastCalledWith([next], false);
  expect(source.setData.mock.lastCall![0].features.map((f) => f.id)).toEqual(['next']);
  expect(error).not.toHaveBeenCalled();
});

test('account/filter changes and picking remove outgoing content immediately', async () => {
  layer.update([old], false, 'private-audience');
  await Promise.resolve();
  layer.update([next], false, 'private-audience');
  expect(mocks.update.mock.lastCall![0]).toHaveLength(2);
  layer.update([], false, 'other-audience');
  await vi.advanceTimersByTimeAsync(400);
  expect(mocks.update).toHaveBeenLastCalledWith([], false);
  expect(source.setData.mock.lastCall![0].features).toEqual([]);
  expect(vi.getTimerCount()).toBe(0);
});

test('coalesces slow source writes and never leaves stale animation frames after the final state', async () => {
  let finish!: () => void;
  source.setData.mockImplementationOnce(
    () =>
      new Promise<void>((resolve) => {
        finish = resolve;
      }),
  );
  layer.update([old], false, 'owner');
  layer.update([next], false, 'owner');
  await vi.advanceTimersByTimeAsync(400);
  expect(source.setData).toHaveBeenCalledTimes(1);
  finish();
  await vi.advanceTimersByTimeAsync(1);
  expect(source.setData).toHaveBeenCalledTimes(2);
  expect(source.setData.mock.lastCall![0].features.map((f) => f.id)).toEqual(['next']);
});

test('reduced motion skips spatial animation and disposal cancels pending work', async () => {
  reduced = true;
  layer.update([old], false, 'owner');
  layer.update([next], false, 'owner');
  expect(mocks.update).toHaveBeenLastCalledWith([next], false);
  expect(vi.getTimerCount()).toBe(0);
  reduced = false;
  layer.update([old], false, 'owner');
  layer.dispose();
  await vi.advanceTimersByTimeAsync(400);
  expect(listeners.size).toBe(0);
  expect(vi.getTimerCount()).toBe(0);
});

test('a gesture does not snap an unfinished transition to its endpoint', async () => {
  layer.update([old], false, 'owner');
  await Promise.resolve();
  layer.update([next], false, 'owner');
  await vi.advanceTimersByTimeAsync(100);
  const before = mocks.present.mock.lastCall![0];
  const calls = mocks.present.mock.calls.length;
  moving = true;
  listeners.get('movestart')!();
  expect(mocks.present.mock.calls).toHaveLength(calls);
  expect(before.some((frame: { opacity: number }) => frame.opacity > 0 && frame.opacity < 1)).toBe(
    true,
  );
  await vi.advanceTimersByTimeAsync(pinTransitionDuration);
  expect(mocks.update).toHaveBeenLastCalledWith([next], false);
});

test('reveals the current scale during a continuous zoom instead of waiting for release', async () => {
  layer.update([old], false, 'owner');
  moving = zooming = true;
  listeners.get('movestart')!();
  layer.update([next], false, 'owner');
  await vi.advanceTimersByTimeAsync(pinTransitionDuration + 30);
  expect(mocks.update).toHaveBeenLastCalledWith([next], false);
  expect(source.setData.mock.lastCall![0].features.map((feature) => feature.id)).toEqual(['next']);
});

test('frames every member of a wide cluster when tapped instead of aiming only at its centroid', () => {
  layer.update(
    [
      {
        id: '',
        title: '',
        type: 'cluster',
        cluster_token: 'city',
        count: 8,
        lon: 2,
        lat: 3,
        bounds: { west: 1, east: 3, south: 2, north: 4 },
      },
    ],
    false,
    'owner',
  );
  layer.openCluster('city');
  expect(fitBounds).toHaveBeenCalledWith(
    [
      [1, 2],
      [3, 4],
    ],
    expect.objectContaining({ pitch: 0, duration: 650 }),
  );
});

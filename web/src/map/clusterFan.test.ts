// @vitest-environment jsdom
import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import type { Map as GlobeMap } from 'maplibre-gl';
import type { MemoryPin, Pin } from './Globe';
import { clusterLeaves } from './clusterLeaves';
import { ClusterFan } from './clusterFan';
vi.mock('./clusterLeaves', () => ({ clusterLeaves: vi.fn() }));
class FakeMap {
  container = document.createElement('div');
  canvas = document.createElement('canvas');
  zoom = 18.8;
  moving = false;
  listeners = new Map<string, Set<() => void>>();
  setFeatureState = vi.fn();
  constructor() {
    this.canvas.tabIndex = 0;
    this.container.append(this.canvas);
    Object.defineProperties(this.container, {
      clientWidth: { value: 390 },
      clientHeight: { value: 578 },
    });
    document.body.append(this.container);
  }
  getContainer() {
    return this.container;
  }
  getCanvas() {
    return this.canvas;
  }
  getZoom() {
    return this.zoom;
  }
  getSource() {
    return {};
  }
  isMoving() {
    return this.moving;
  }
  project(coords: [number, number]) {
    return { x: 195 + coords[0], y: 290 + coords[1] };
  }
  on(event: string, fn: () => void) {
    if (!this.listeners.has(event)) {
      this.listeners.set(event, new Set());
    }
    this.listeners.get(event)!.add(fn);
  }
  off(event: string, fn: () => void) {
    this.listeners.get(event)?.delete(fn);
  }
  emit(event: string) {
    this.listeners.get(event)?.forEach((fn) => fn());
  }
}
const cluster: Pin = {
  id: '',
  title: '',
  lon: 0,
  lat: 0,
  bounds: { west: 0, east: 0, south: 0, north: 0 },
  type: 'cluster',
  count: 2,
  cluster_token: 'signed',
};
const leaves = [0, 1].map((i) => ({
  owner_id: 'owner-' + i,
  id: 'memory-' + i,
  title: 'Memory ' + i,
  lon: 0,
  lat: 0,
}));
let map: FakeMap;
let fan: ClusterFan;
let reduced = false;
const select = vi.fn();
const list = vi.fn();
const expanded = vi.fn();
const buttons = () => [...map.container.querySelectorAll<HTMLButtonElement>('.memory-fan-leaf')];
beforeEach(() => {
  vi.useFakeTimers();
  Object.defineProperty(document, 'hidden', { configurable: true, value: false });
  reduced = false;
  vi.stubGlobal('matchMedia', () => ({
    get matches() {
      return reduced;
    },
    addEventListener: vi.fn(),
    removeEventListener: vi.fn(),
  }));
  vi.mocked(clusterLeaves).mockResolvedValue(leaves);
  map = new FakeMap();
  fan = new ClusterFan(map as unknown as GlobeMap, select, list, expanded);
  fan.update([cluster], false, false);
});
afterEach(() => {
  fan.dispose();
  map.container.remove();
  vi.resetAllMocks();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

test('animates complete, clickable leaves; restores parent on movement and keyboard collapse', async () => {
  fan.open(cluster);
  await vi.advanceTimersByTimeAsync(100);
  expect(buttons()).toHaveLength(2);
  expect(Number(buttons()[0].style.opacity)).toBeGreaterThan(0);
  expect(Number(buttons()[0].style.opacity)).toBeLessThan(1);
  expect(buttons()[0].disabled).toBe(true);
  await vi.advanceTimersByTimeAsync(300);
  expect(buttons()[0].disabled).toBe(false);
  expect(expanded).toHaveBeenLastCalledWith('cluster:0:0:0:0');
  buttons()[1].click();
  expect(select).toHaveBeenCalledWith({ id: 'memory-1', owner_id: 'owner-1' });
  expect(buttons()).toHaveLength(0);
  fan.open(cluster);
  await vi.advanceTimersByTimeAsync(400);
  map.emit('movestart');
  await vi.advanceTimersByTimeAsync(100);
  expect(buttons()[0].disabled).toBe(true);
  await vi.advanceTimersByTimeAsync(300);
  expect(buttons()).toHaveLength(0);
  expect(expanded).toHaveBeenLastCalledWith(undefined);
  fan.open(cluster);
  await vi.advanceTimersByTimeAsync(400);
  buttons()[0].focus();
  buttons()[0].dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));
  await vi.advanceTimersByTimeAsync(400);
  expect(document.activeElement).toBe(map.canvas);
});

test('falls back to the complete list when space, geometry or a request prevents expansion', async () => {
  fan.open({ ...cluster, count: 100 });
  expect(list).toHaveBeenCalledWith('signed');
  expect(clusterLeaves).not.toHaveBeenCalled();
  list.mockClear();
  vi.mocked(clusterLeaves).mockResolvedValueOnce(undefined);
  fan.open(cluster);
  await vi.advanceTimersByTimeAsync(1);
  expect(list).toHaveBeenCalledWith('signed');
  expect(buttons()).toHaveLength(0);
  vi.mocked(clusterLeaves).mockRejectedValueOnce(new Error('offline'));
  fan.open(cluster);
  await vi.advanceTimersByTimeAsync(1);
  expect(list).toHaveBeenCalledTimes(2);
});

test('late responses cannot cross a changed audience, picking mode, gesture or disposal', async () => {
  let finish!: (pins: MemoryPin[]) => void;
  vi.mocked(clusterLeaves).mockImplementationOnce(
    () =>
      new Promise((resolve) => {
        finish = resolve;
      }),
  );
  fan.open(cluster);
  const signal = vi.mocked(clusterLeaves).mock.calls[0][1];
  fan.update([], false, true);
  expect(signal.aborted).toBe(true);
  finish(leaves);
  await vi.advanceTimersByTimeAsync(400);
  expect(buttons()).toHaveLength(0);
  expect(list).not.toHaveBeenCalled();
  fan.update([cluster], true, false);
  fan.open(cluster);
  expect(buttons()).toHaveLength(0);
  expect(vi.getTimerCount()).toBe(0);
});

test('auto-expands at maximum zoom, accepts refreshed tokens, and never reopens after manual collapse', async () => {
  map.emit('movestart');
  map.zoom = 19;
  map.emit('moveend');
  await vi.advanceTimersByTimeAsync(600);
  expect(buttons()).toHaveLength(2);
  fan.update([{ ...cluster, cluster_token: 'new-token' }], false, false);
  await vi.advanceTimersByTimeAsync(600);
  expect(clusterLeaves).toHaveBeenCalledTimes(2);
  fan.close();
  await vi.advanceTimersByTimeAsync(400);
  fan.update([{ ...cluster, cluster_token: 'newer-token' }], false, false);
  await vi.advanceTimersByTimeAsync(600);
  expect(buttons()).toHaveLength(0);
  map.emit('movestart');
  map.emit('moveend');
  await vi.advanceTimersByTimeAsync(600);
  expect(buttons()).toHaveLength(0);
});

test('reduced motion opens without spatial animation; disposal releases all listeners and requests', async () => {
  reduced = true;
  fan.open(cluster);
  await vi.advanceTimersByTimeAsync(1);
  expect(buttons().every((button) => button.style.opacity === '1' && !button.disabled)).toBe(true);
  fan.dispose();
  expect(vi.getTimerCount()).toBe(0);
  expect([...map.listeners.values()].every((listeners) => listeners.size === 0)).toBe(true);
  expect(map.container.querySelector('.memory-fan')).toBeNull();
});

test('the maximum zoom can unfold a remaining group even at a high latitude or bearing', async () => {
  const wide = { ...cluster, bounds: { west: -70, east: 70, south: -60, north: 60 } };
  fan.update([wide], false, false);
  fan.open(wide);
  expect(list).toHaveBeenCalledWith('signed');
  list.mockClear();
  map.zoom = 19;
  fan.open(wide);
  await vi.advanceTimersByTimeAsync(400);
  expect(buttons()).toHaveLength(2);
  expect(list).not.toHaveBeenCalled();
});

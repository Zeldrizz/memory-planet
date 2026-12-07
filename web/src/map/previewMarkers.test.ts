// @vitest-environment jsdom
import { afterEach, beforeEach, expect, test, vi, type Mock } from 'vitest';
import type { Map as GlobeMap } from 'maplibre-gl';
import type { Pin } from './Globe';
import { MapPreviewMarkers, mapItemKey, previewInterval } from './previewMarkers';

vi.mock('maplibre-gl', () => ({
  Marker: class {
    element: HTMLElement;
    constructor(options: { element: HTMLElement }) {
      this.element = options.element;
    }
    setLngLat(position: [number, number]) {
      this.element.dataset.position = JSON.stringify(position);
      return this;
    }
    addTo(map: { container: HTMLElement }) {
      map.container.append(this.element);
      return this;
    }
    remove() {
      this.element.remove();
    }
  },
}));
class FakeMap {
  container = document.createElement('div');
  zoom = 14;
  moving = false;
  listeners = new Map<string, Set<() => void>>();
  setFeatureState = vi.fn();
  getSource() {
    return {};
  }
  getContainer() {
    return this.container;
  }
  getZoom() {
    return this.zoom;
  }
  isMoving() {
    return this.moving;
  }
  project() {
    return { x: 100, y: 100 };
  }
  on(event: string, listener: () => void) {
    if (!this.listeners.has(event)) {
      this.listeners.set(event, new Set());
    }
    this.listeners.get(event)!.add(listener);
  }
  off(event: string, listener: () => void) {
    this.listeners.get(event)?.delete(listener);
  }
}
const previews = Array.from({ length: 6 }, (_, i) => ({
  asset_id: 'asset-' + i,
  variant_id: 'thumb-' + i,
}));
const cluster: Pin = {
  id: '',
  title: '',
  type: 'cluster',
  count: 6,
  cluster_token: 'first-token',
  lon: 10,
  lat: 20,
  bounds: { west: 10, south: 20, east: 10, north: 20 },
  previews,
};
let map: FakeMap;
let layer: MapPreviewMarkers;
let motion: MediaQueryList;
let select: Mock<(id: string) => void>;
let open: Mock<(id: string) => void>;
const images = () => [...map.container.querySelectorAll('img')];
const current = () => images().findIndex((image) => image.classList.contains('is-current'));
const finish = (event = 'load') => {
  for (const image of images()) {
    if (image.hasAttribute('src')) {
      image.dispatchEvent(new Event(event));
    }
  }
};
beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(1000);
  motion = {
    matches: false,
    addEventListener: vi.fn(),
    removeEventListener: vi.fn(),
  } as unknown as MediaQueryList;
  vi.stubGlobal('matchMedia', () => motion);
  Object.defineProperty(document, 'hidden', { configurable: true, value: false });
  map = new FakeMap();
  Object.defineProperties(map.container, {
    clientWidth: { value: 500 },
    clientHeight: { value: 500 },
  });
  document.body.append(map.container);
  select = vi.fn();
  open = vi.fn();
  layer = new MapPreviewMarkers(map as unknown as GlobeMap, select, open);
});
afterEach(() => {
  layer.dispose();
  map.container.remove();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});
function warm() {
  layer.update([cluster], false);
  for (let i = 0; i < 8; i++) {
    finish();
    vi.advanceTimersByTime(previewInterval);
  }
  finish();
}

test.each([1, 2, 6, 10, 25, 70])(
  'cycles all %i covers and wraps without dropping frames or reloading images',
  (count) => {
    const all = Array.from({ length: count }, (_, i) => ({
      asset_id: 'asset-' + i,
      variant_id: 'thumb-' + i,
    }));
    layer.update([{ ...cluster, count, previews: all }], false);
    for (let i = 0; i < count + 2; i++) {
      finish();
      vi.advanceTimersByTime(previewInterval);
    }
    finish();
    expect(images()).toHaveLength(count);
    expect(images().every((image) => image.hasAttribute('src'))).toBe(true);
    const start = current();
    const sources = images().map((image) => image.src);
    const seen = new Set<number>();
    for (let i = 1; i <= count * 2; i++) {
      vi.advanceTimersByTime(previewInterval);
      expect(current()).toBe((start + i) % count);
      seen.add(current());
      expect(map.container.querySelector('.memory-map-count')?.textContent).toBe(String(count));
    }
    expect(seen.size).toBe(count);
    expect(images().map((image) => image.src)).toEqual(sources);
    expect(map.setFeatureState).toHaveBeenCalledWith(
      { source: 'mp-memories', id: mapItemKey(cluster) },
      { 'preview-visible': true },
    );
  },
);

test('holds each cover for two seconds and fades the incoming cover over the previous image', () => {
  layer.update([{ ...cluster, previews: previews.slice(0, 2), count: 2 }], false);
  finish();
  expect(current()).toBe(0);
  const button = map.container.querySelector('button')!;
  expect(button.classList.contains('has-transition')).toBe(false);
  vi.advanceTimersByTime(180);
  finish();
  vi.advanceTimersByTime(1819);
  expect(current()).toBe(0);
  vi.advanceTimersByTime(1);
  expect(current()).toBe(1);
  expect(button.classList.contains('has-transition')).toBe(true);
  expect(images()[0].classList.contains('is-previous')).toBe(true);
  expect(images()[0].hidden).toBe(false);
  expect(images()[1].hidden).toBe(false);
  vi.advanceTimersByTime(previewInterval);
  expect(current()).toBe(0);
  expect(images()[1].classList.contains('is-previous')).toBe(true);
  expect(button.querySelectorAll('.is-current')).toHaveLength(1);
  expect(button.querySelectorAll('.is-previous')).toHaveLength(1);
});

test('a slowly loaded first cover still receives the full viewing interval', () => {
  layer.update([{ ...cluster, previews: previews.slice(0, 2) }], false);
  vi.advanceTimersByTime(1900);
  finish();
  expect(current()).toBe(0);
  vi.advanceTimersByTime(previewInterval - 1);
  expect(current()).toBe(0);
  vi.advanceTimersByTime(1);
  expect(current()).toBe(1);
});

test('a single cover stays static without a transition or an outgoing frame', () => {
  layer.update([{ ...cluster, previews: [previews[0]] }], false);
  finish();
  vi.advanceTimersByTime(previewInterval * 3);
  expect(current()).toBe(0);
  expect(map.container.querySelector('.has-transition')).toBeNull();
  expect(map.container.querySelector('.is-previous')).toBeNull();
});

test('refresh preserves the carousel but uses the latest expiring cluster token on click', () => {
  warm();
  const before = images();
  const index = current();
  layer.update([{ ...cluster, cluster_token: 'renewed-token' }], false);
  expect(images()).toEqual(before);
  expect(current()).toBe(index);
  map.container.querySelector('button')!.click();
  expect(open).toHaveBeenCalledWith('renewed-token');
  expect(select).not.toHaveBeenCalled();
});

test('pauses on hover, keyboard focus, camera movement, hidden tabs and reduced motion', () => {
  warm();
  const button = map.container.querySelector('button')!;
  button.dispatchEvent(new Event('pointerenter'));
  const before = current();
  vi.advanceTimersByTime(2000);
  expect(current()).toBe(before);
  button.focus();
  button.dispatchEvent(new Event('pointerleave'));
  vi.advanceTimersByTime(1000);
  expect(current()).toBe(before);
  button.blur();
  map.moving = true;
  vi.advanceTimersByTime(1000);
  expect(current()).toBe(before);
  map.moving = false;
  Object.defineProperty(document, 'hidden', { configurable: true, value: true });
  vi.advanceTimersByTime(1000);
  expect(current()).toBe(before);
  Object.defineProperty(document, 'hidden', { configurable: true, value: false });
  Object.defineProperty(motion, 'matches', { value: true, configurable: true });
  vi.advanceTimersByTime(1000);
  expect(current()).toBe(before);
  Object.defineProperty(motion, 'matches', { value: false });
  vi.advanceTimersByTime(previewInterval);
  expect(current()).not.toBe(before);
});

test('skips broken covers and retains the ordinary map count if every image fails', () => {
  layer.update([cluster], false);
  images()[0].dispatchEvent(new Event('error'));
  vi.advanceTimersByTime(180);
  images()[1].dispatchEvent(new Event('load'));
  expect(current()).toBe(1);
  expect(map.container.querySelector('button')!.hidden).toBe(false);
  layer.update([], false);
  layer.update([cluster], false);
  for (let i = 0; i < 7; i++) {
    vi.advanceTimersByTime(180);
    finish('error');
  }
  expect(map.container.querySelector('button')!.hidden).toBe(true);
  expect(map.setFeatureState).toHaveBeenCalledWith(
    { source: 'mp-memories', id: mapItemKey(cluster) },
    { 'preview-visible': false },
  );
});

test('keeps every visible marker and queues initial covers before carousel frames', () => {
  layer.update(
    Array.from({ length: 100 }, (_, i) => ({ ...cluster, bounds: undefined, lon: i })),
    false,
  );
  expect(map.container.querySelectorAll('button')).toHaveLength(100);
  vi.advanceTimersByTime(2000);
  expect(images().filter((image) => image.hasAttribute('src'))).toHaveLength(4);
  finish();
  vi.advanceTimersByTime(180);
  expect(images().filter((image) => image.hasAttribute('src'))).toHaveLength(6);
  expect(
    [...map.container.querySelectorAll('button')]
      .slice(0, 6)
      .every((button) => button.querySelector('img')!.hasAttribute('src')),
  ).toBe(true);
});

test('picking, zooming out and removing filtered memories clear previews and count state', () => {
  warm();
  layer.update([cluster], true);
  expect(images()).toHaveLength(0);
  layer.update([cluster], false);
  expect(images()).toHaveLength(6);
  map.zoom = 7;
  layer.update([cluster], false);
  expect(images()).toHaveLength(0);
  map.zoom = 12;
  layer.update([{ ...cluster, type: 'pin', id: 'memory', preview: previews[0] }], false);
  finish();
  map.container.querySelector('button')!.click();
  expect(select).toHaveBeenCalledWith('memory');
  layer.update([], false);
  expect(images()).toHaveLength(0);
});

test('dispose releases listeners, delayed requests, image callbacks and the shared timer', () => {
  layer.update([cluster], false);
  const first = images()[0];
  layer.dispose();
  expect(first.onload).toBeNull();
  expect(first.onerror).toBeNull();
  expect(vi.getTimerCount()).toBe(0);
  expect([...map.listeners.values()].every((listeners) => listeners.size === 0)).toBe(true);
  expect(motion.removeEventListener).toHaveBeenCalled();
  expect(images()).toHaveLength(0);
});

test('moveend visibility refresh preserves in-flight coordinates, opacity and outgoing click protection', () => {
  layer.update([cluster], false);
  finish();
  layer.present([{ pin: cluster, position: [11, 21], opacity: 0.4, interactive: false }]);
  for (const listener of map.listeners.get('moveend') ?? []) {
    listener();
  }
  const button = map.container.querySelector('button')!;
  expect(JSON.parse(button.dataset.position!)).toEqual([11, 21]);
  expect(button.style.opacity).toBe('0.4');
  expect(button.disabled).toBe(true);
  expect(button.style.pointerEvents).toBe('none');
});

test('expanding a group hides only its parent and preserves its carousel for collapse', () => {
  warm();
  const before = images();
  const index = current();
  const button = map.container.querySelector('button')!;
  layer.setExpanded(mapItemKey(cluster));
  expect(button.style.visibility).toBe('hidden');
  layer.update([{ ...cluster, cluster_token: 'refreshed' }], false);
  expect(button.style.visibility).toBe('hidden');
  layer.setExpanded(undefined);
  expect(button.style.visibility).toBe('');
  expect(images()).toEqual(before);
  expect(current()).toBe(index);
});

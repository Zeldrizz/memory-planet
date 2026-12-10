// @vitest-environment jsdom
import { afterEach, beforeEach, expect, test, vi, type Mock } from 'vitest';
import type { Map as GlobeMap } from 'maplibre-gl';
import type { Pin } from './Globe';
import type { ResourceRef } from '../api/owner';
import { api, APIError } from '../api/client';
vi.mock('../api/client', async (original) => ({
  ...(await original<typeof import('../api/client')>()),
  api: vi.fn(),
}));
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
  owner_id: 'storage-owner-' + i,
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
let select: Mock<(memory: ResourceRef) => void>;
let open: Mock<(token: string) => void>;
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
  vi.mocked(api)
    .mockReset()
    .mockImplementation(() => new Promise<never>(() => {}));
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
      owner_id: 'storage-owner-' + i,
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
  layer.update(
    [{ ...cluster, type: 'pin', owner_id: 'owner', id: 'memory', preview: previews[0] }],
    false,
  );
  finish();
  map.container.querySelector('button')!.click();
  expect(select).toHaveBeenCalledWith({ id: 'memory', owner_id: 'owner' });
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

test('pages through every cover while retaining only two bounded pages', async () => {
  const all = Array.from({ length: 35 }, (_, i) => ({
    owner_id: 'storage-owner-' + i,
    asset_id: 'paged-' + i,
    variant_id: 'thumb-' + i,
  }));
  vi.mocked(api).mockImplementation(async (_path, options) => {
    const cursor = (options?.body as { cursor: string }).cursor;
    const offset = Number(cursor || 0);
    const items = all.slice(offset, offset + 16);
    return {
      items,
      next_cursor: offset + 16 < all.length ? String(offset + 16) : undefined,
    } as never;
  });
  layer.update([{ ...cluster, count: all.length, previews: [all[0]] }], false);
  const seen = new Set<string>();
  for (let i = 0; i < all.length * 3; i++) {
    finish();
    const image = images().find((element) => element.classList.contains('is-current'));
    if (image) {
      seen.add(image.src);
    }
    await vi.advanceTimersByTimeAsync(previewInterval);
    expect(images().length).toBeLessThanOrEqual(17);
  }
  expect(seen.size).toBe(all.length);
  expect(
    vi
      .mocked(api)
      .mock.calls.every(
        ([path, options]) =>
          path === '/map/clusters/previews' && (options?.body as { limit: number }).limit === 16,
      ),
  ).toBe(true);
  expect(
    vi
      .mocked(api)
      .mock.calls.some(([, options]) => (options?.body as { cursor: string }).cursor === '32'),
  ).toBe(true);
  expect(seen.has(images().find((image) => image.classList.contains('is-current'))!.src)).toBe(
    true,
  );
});

test('a short final page loops all covers including the initial cover', async () => {
  const all = previews.slice(0, 2);
  vi.mocked(api).mockResolvedValue({ items: all });
  layer.update([{ ...cluster, count: 2, previews: [all[0]] }], false);
  finish();
  await vi.advanceTimersByTimeAsync(previewInterval);
  finish();
  const seen = new Set<string>();
  for (let i = 0; i < 8; i++) {
    await vi.advanceTimersByTimeAsync(previewInterval);
    finish();
    seen.add(images().find((image) => image.classList.contains('is-current'))!.src);
  }
  expect(seen.size).toBe(2);
  expect(api).toHaveBeenCalledTimes(1);
});

test('cancels stale cover pages on token, scope, viewport and visibility changes', async () => {
  let finishOld!: (page: unknown) => void;
  vi.mocked(api).mockImplementationOnce(
    () =>
      new Promise((resolve) => {
        finishOld = resolve as (page: unknown) => void;
      }),
  );
  layer.update([{ ...cluster, previews: [previews[0]] }], false);
  finish();
  await vi.advanceTimersByTimeAsync(300);
  const signal = vi.mocked(api).mock.calls[0][1]!.signal!;
  layer.update([{ ...cluster, cluster_token: 'new-token', previews: [previews[0]] }], false);
  expect(signal.aborted).toBe(true);
  finishOld({ items: [{ owner_id: 'stale-owner', asset_id: 'stale', variant_id: 'stale' }] });
  await vi.advanceTimersByTimeAsync(previewInterval);
  expect(images().some((image) => image.src.includes('/stale/'))).toBe(false);
  const latest = vi.mocked(api).mock.calls.at(-1)![1]!.signal!;
  Object.defineProperty(document, 'hidden', { configurable: true, value: true });
  document.dispatchEvent(new Event('visibilitychange'));
  expect(latest.aborted).toBe(true);
  layer.clear();
  expect(images()).toHaveLength(0);
});

test('bounds page requests and backs off dependency failures', async () => {
  layer.update(
    Array.from({ length: 20 }, (_, i) => ({
      ...cluster,
      previews: [previews[0]],
      bounds: undefined,
      lon: i,
    })),
    false,
  );
  finish();
  await vi.advanceTimersByTimeAsync(10000);
  finish();
  await vi.advanceTimersByTimeAsync(1000);
  expect(api).toHaveBeenCalledTimes(2);
  layer.dispose();
  layer = new MapPreviewMarkers(map as unknown as GlobeMap, select, open);
  vi.mocked(api).mockReset().mockRejectedValue(new APIError(503, 'dependency_unavailable'));
  layer.update([{ ...cluster, previews: [previews[0]] }], false);
  finish();
  await vi.advanceTimersByTimeAsync(500);
  const attempts = vi.mocked(api).mock.calls.length;
  await vi.advanceTimersByTimeAsync(400);
  expect(api).toHaveBeenCalledTimes(attempts);
});

test('recovers from a broken initial cover and an entirely broken later page', async () => {
  const all = Array.from({ length: 34 }, (_, i) => ({
    owner_id: 'storage-owner-' + i,
    asset_id: 'recover-' + i,
    variant_id: 'thumb-' + i,
  }));
  vi.mocked(api).mockImplementation(async (_path, options) => {
    const offset = Number((options?.body as { cursor: string }).cursor || 0);
    return {
      items: all.slice(offset, offset + 16),
      next_cursor: offset + 16 < all.length ? String(offset + 16) : undefined,
    } as never;
  });
  layer.update([{ ...cluster, count: 34, previews: [all[0]] }], false);
  finish('error');
  let recovered = false;
  for (let i = 0; i < 100; i++) {
    for (const image of images()) {
      if (!image.hasAttribute('src')) {
        continue;
      }
      const broken = /recover-(?:0|1[6-9]|2[0-9]|3[01])\//.test(image.src);
      image.dispatchEvent(new Event(broken ? 'error' : 'load'));
      if (image.src.includes('/recover-32/') && image.classList.contains('is-current')) {
        recovered = true;
      }
    }
    await vi.advanceTimersByTimeAsync(previewInterval);
  }
  expect(recovered).toBe(true);
});

test('a token refresh can show an already loaded initial cover without waiting for another load event', async () => {
  vi.mocked(api).mockResolvedValue({ items: previews.slice(0, 2) });
  layer.update([{ ...cluster, count: 2, previews: [previews[0]] }], false);
  finish();
  await vi.advanceTimersByTimeAsync(previewInterval);
  finish();
  expect(images().find((image) => image.classList.contains('is-current'))!.src).toContain(
    '/asset-1/',
  );
  layer.update(
    [{ ...cluster, count: 2, cluster_token: 'renewed-token', previews: [previews[0]] }],
    false,
  );
  expect(images().find((image) => image.classList.contains('is-current'))!.src).toContain(
    '/asset-0/',
  );
  await vi.advanceTimersByTimeAsync(previewInterval);
  finish();
  await vi.advanceTimersByTimeAsync(previewInterval);
  expect(images().some((image) => image.classList.contains('is-current'))).toBe(true);
});

test('an authorization failure clears cached page images and restores the ordinary count', async () => {
  vi.mocked(api).mockRejectedValue(new APIError(403, 'operation_not_allowed'));
  layer.update([{ ...cluster, previews: [previews[0]] }], false);
  finish();
  await vi.advanceTimersByTimeAsync(300);
  expect(images()).toHaveLength(0);
  expect(map.container.querySelector('button')!.hidden).toBe(true);
  expect(map.setFeatureState).toHaveBeenLastCalledWith(
    { source: 'mp-memories', id: mapItemKey(cluster) },
    { 'preview-visible': false },
  );
});

test('changing only a cover owner changes the image request instead of reusing its previous route', () => {
  const cover = { owner_id: 'first-owner', asset_id: 'same-asset', variant_id: 'same-variant' };
  layer.update([{ ...cluster, previews: [cover] }], false);
  expect(images()[0].src).toContain('owner_id=first-owner');
  layer.update([{ ...cluster, previews: [{ ...cover, owner_id: 'second-owner' }] }], false);
  vi.advanceTimersByTime(previewInterval);
  expect(images()[0].src).toContain('owner_id=second-owner');
});

test('memory marker identity includes storage owner while cluster geometry remains stable', () => {
  const pin: Pin = { id: 'same', owner_id: 'a', title: '', lon: 1, lat: 2 };
  expect(mapItemKey(pin)).not.toBe(mapItemKey({ ...pin, owner_id: 'b' }));
  expect(mapItemKey({ ...cluster, cluster_token: 'fresh-token' })).toBe(mapItemKey(cluster));
});

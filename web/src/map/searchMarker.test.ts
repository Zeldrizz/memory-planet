// @vitest-environment jsdom
import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import type { Map as GlobeMap, MapLibreEvent } from 'maplibre-gl';
import { SearchPlaceMarker } from './searchMarker';

type RecordedMarker = { element: HTMLElement; coordinates?: number[]; removals: number };
const { markers } = vi.hoisted(() => ({ markers: [] as RecordedMarker[] }));
vi.mock('maplibre-gl', () => ({
  Marker: class {
    record: RecordedMarker;
    constructor(options: { className: string }) {
      const element = document.createElement('div');
      element.className = options.className;
      this.record = { element, removals: 0 };
      markers.push(this.record);
    }
    setLngLat(coordinates: number[]) {
      this.record.coordinates = coordinates;
      return this;
    }
    getElement() {
      return this.record.element;
    }
    addTo(map: { container: HTMLElement }) {
      map.container.append(this.record.element);
      return this;
    }
    remove() {
      this.record.removals++;
      this.record.element.remove();
      return this;
    }
  },
}));

class MapEvents {
  container = document.createElement('div');
  listeners = new Map<string, Set<(event: MapLibreEvent) => void>>();
  on(type: string, listener: (event: MapLibreEvent) => void) {
    const listeners = this.listeners.get(type) ?? new Set();
    listeners.add(listener);
    this.listeners.set(type, listeners);
  }
  off(type: string, listener: (event: MapLibreEvent) => void) {
    this.listeners.get(type)?.delete(listener);
  }
  emit(type: string, fields: Record<string, unknown> = {}) {
    const event = { type, target: this, ...fields } as unknown as MapLibreEvent;
    for (const listener of this.listeners.get(type) ?? []) {
      listener(event);
    }
  }
}
const place = { lon: 69.28, lat: 41.31, label: 'Bon!' };
let map: MapEvents;
let marker: SearchPlaceMarker;
beforeEach(() => {
  markers.length = 0;
  map = new MapEvents();
  marker = new SearchPlaceMarker(map as unknown as GlobeMap);
});
afterEach(() => marker.dispose());

test('shows one marker at the exact search coordinates with an accessible plain-text name', () => {
  marker.show({ ...place, label: '<img src=x onerror=alert(1)>' }, 1);
  expect(markers[0].coordinates).toEqual([place.lon, place.lat]);
  const element = markers[0].element;
  expect(element.getAttribute('role')).toBe('img');
  expect(element.getAttribute('aria-label')).toContain('<img src=x onerror=alert(1)>');
  expect(element.querySelector('.search-place-marker-label')?.textContent).toBe(
    '<img src=x onerror=alert(1)>',
  );
  expect(element.querySelector('img')).toBeNull();
});

test('the search flight and its corrective movement preserve the marker', () => {
  marker.show(place, 10);
  for (const type of ['movestart', 'zoomstart', 'pitchstart', 'rotatestart']) {
    map.emit(type, { memoryPlanetFlight: 10 });
  }
  map.emit('moveend', { memoryPlanetFlight: 10 });
  map.emit('movestart', { memoryPlanetFlight: 10 });
  expect(map.container.children).toHaveLength(1);
});

test.each(['movestart', 'zoomstart', 'pitchstart', 'rotatestart', 'resize'])(
  '%s without the search flight immediately removes the marker',
  (type) => {
    marker.show(place, 10);
    map.emit(type);
    expect(map.container.children).toHaveLength(0);
    expect(markers[0].removals).toBe(1);
  },
);

test('a user gesture interrupts even a tagged flight and a later event cannot restore the marker', () => {
  marker.show(place, 10);
  map.emit('movestart', { memoryPlanetFlight: 10, originalEvent: new Event('pointerdown') });
  map.emit('moveend', { memoryPlanetFlight: 10 });
  expect(map.container.children).toHaveLength(0);
});

test('another navigation clears the destination and replacing it never leaves duplicate markers', () => {
  marker.show(place, 10);
  marker.show({ ...place, label: 'Park' }, 11);
  expect(markers[0].removals).toBe(1);
  expect(map.container.children).toHaveLength(1);
  expect(map.container.textContent).toBe('Park');
  map.emit('movestart', { memoryPlanetFlight: 12 });
  expect(map.container.children).toHaveLength(0);
});

test('disposal removes the marker and every camera listener', () => {
  marker.show(place, 10);
  marker.dispose();
  expect(map.container.children).toHaveLength(0);
  expect([...map.listeners.values()].every((listeners) => listeners.size === 0)).toBe(true);
  marker.dispose();
  expect(markers[0].removals).toBe(1);
});

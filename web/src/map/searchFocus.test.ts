import { expect, test, vi } from 'vitest';
import { measureSearchFocus } from './searchFocus';

type Camera = Parameters<typeof measureSearchFocus>[0];
function camera(width = 1200, height = 800, distance = 8000) {
  const sample = { lng: 69.3, lat: 41.31 };
  const center = { lng: 69.28, lat: 41.31, distanceTo: vi.fn(() => distance) };
  const map = {
    getCenter: () => center,
    getZoom: () => 6.8,
    getCanvas: () => ({ clientWidth: width, clientHeight: height }),
    unproject: vi.fn(() => sample),
  };
  return { map, center, sample };
}

test('measures the visible ground scale from screen coordinates rather than a zoom cutoff', () => {
  const { map, center, sample } = camera();
  expect(measureSearchFocus(map as unknown as Camera)).toEqual({
    lon: 69.28,
    lat: 41.31,
    zoom: 6.8,
    spanKm: 600,
  });
  expect(map.unproject).toHaveBeenCalledWith([616, 400]);
  expect(center.distanceTo).toHaveBeenCalledWith(sample);
});

test('the same zoom on a smaller portrait viewport has a smaller search span', () => {
  const { map } = camera(390, 700);
  expect(measureSearchFocus(map as unknown as Camera).spanKm).toBe(350);
});

test('hidden or invalid measurements fall back to the geographic centre and zoom', () => {
  const hidden = camera(0, 0);
  expect(measureSearchFocus(hidden.map as unknown as Camera)).toEqual({
    lon: 69.28,
    lat: 41.31,
    zoom: 6.8,
  });
  expect(hidden.map.unproject).not.toHaveBeenCalled();
  const invalid = camera(1200, 800, Number.NaN);
  expect(measureSearchFocus(invalid.map as unknown as Camera).spanKm).toBeUndefined();
});

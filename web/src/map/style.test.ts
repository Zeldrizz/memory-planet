// @vitest-environment jsdom
import { expect, test } from 'vitest';
import type { StyleSpecification } from 'maplibre-gl';
import { planetStyle, safeFilter, fallbackPlaceIcon } from './style';
import { fitInitialView, loadView, saveView } from './camera';

test('nullable road shield filter is guarded, with source style and place labels preserved', () => {
  const filter = ['all', ['<=', ['get', 'ref_length'], 6], ['==', ['get', 'network'], 'road']];
  expect(safeFilter(filter)).toEqual([
    'all',
    ['<=', ['to-number', ['get', 'ref_length'], 99], 6],
    ['==', ['get', 'network'], 'road'],
  ]);
  const source: StyleSpecification = {
    version: 8,
    sources: { vector: { type: 'vector', tiles: [] } },
    layers: [
      {
        id: 'poi',
        type: 'symbol',
        source: 'vector',
        'source-layer': 'poi',
        layout: { 'text-field': ['get', 'name'] },
      },
    ],
  };
  const original = structuredClone(source);
  const result = planetStyle(source);
  expect(source).toEqual(original);
  expect(result.layers.find((l) => l.id === 'poi')).toMatchObject({
    layout: { 'text-field': ['get', 'name'] },
  });
  expect(result.layers.find((l) => l.id === 'mp-buildings-3d')).toMatchObject({
    type: 'fill-extrusion',
    minzoom: 13,
  });
  const icon = fallbackPlaceIcon();
  expect(icon.data.length).toBe(icon.width * icon.height * 4);
  expect(icon.data[3]).toBe(0);
  expect([...icon.data].every((value) => value === 0)).toBe(true);
});
test('initial globe fits narrow and short map viewports without overwriting a saved place', () => {
  const portrait = fitInitialView(390, 640);
  const landscape = fitInitialView(844, 230);
  expect(portrait.zoom).toBeLessThan(fitInitialView(1100, 700).zoom);
  expect(landscape.zoom).toBeLessThan(portrait.zoom);
  const chosen = {
    center: [126.978, 37.5665] as [number, number],
    zoom: 16,
    pitch: 50,
    bearing: 30,
  };
  localStorage.removeItem('camera-test');
  expect(loadView('camera-test', portrait)).toEqual(portrait);
  saveView('camera-test', chosen);
  expect(loadView('camera-test', landscape)).toEqual(chosen);
  localStorage.removeItem('camera-test');
});

test('removes decorative POI icons while preserving names and transport shields', () => {
  const source: StyleSpecification = {
    version: 8,
    sources: { vector: { type: 'vector', tiles: [] } },
    layers: [
      {
        id: 'poi-name',
        type: 'symbol',
        source: 'vector',
        'source-layer': 'poi',
        layout: { 'icon-image': 'park-diamond', 'text-field': ['get', 'name'] },
      },
      {
        id: 'poi-only',
        type: 'symbol',
        source: 'vector',
        'source-layer': 'poi',
        layout: { 'icon-image': 'park-diamond' },
      },
      {
        id: 'shield',
        type: 'symbol',
        source: 'vector',
        'source-layer': 'transportation_name',
        layout: { 'icon-image': 'road-shield' },
      },
    ],
  };
  const result = planetStyle(source);
  expect(result.layers.find((layer) => layer.id === 'poi-only')).toBeUndefined();
  expect(result.layers.find((layer) => layer.id === 'poi-name')).toMatchObject({
    layout: { 'text-field': ['get', 'name'] },
  });
  expect(
    (result.layers.find((layer) => layer.id === 'poi-name') as { layout: Record<string, unknown> })
      .layout['icon-image'],
  ).toBeUndefined();
  expect(result.layers.find((layer) => layer.id === 'shield')).toMatchObject({
    layout: { 'icon-image': 'road-shield' },
  });
});

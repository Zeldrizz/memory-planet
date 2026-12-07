import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import {
  cameraLimits,
  constrainCamera,
  initialView,
  loadView,
  minimumGlobeZoom,
  saveView,
} from './camera';
let values: Map<string, string>;
beforeEach(() => {
  values = new Map();
  vi.stubGlobal('localStorage', {
    getItem: (key: string) => values.get(key) ?? null,
    setItem: (key: string, value: string) => values.set(key, value),
  });
});
afterEach(() => vi.unstubAllGlobals());

test('restores negative overview zoom and the same geographic place', () => {
  const view = {
    center: [126.978, 37.5665] as [number, number],
    zoom: -0.2,
    bearing: 17,
    pitch: 0,
  };
  saveView('camera', view);
  expect(loadView('camera')).toEqual(view);
});
test('repairs an old tilted overview without losing its place, scale or bearing', () => {
  const view = { center: [69.24, 41.3] as [number, number], zoom: 0.5, bearing: -47, pitch: 55 };
  saveView('camera', view);
  expect(loadView('camera')).toEqual({ ...view, pitch: 0 });
});
test('restores the actual latitude-adjusted minimum below configured minZoom', () => {
  for (const latitude of [37.5665, 55.75, 85.051129, -85.051129]) {
    const view = {
      ...initialView,
      center: [69.24, latitude] as [number, number],
      zoom: minimumGlobeZoom(latitude),
    };
    expect(view.zoom).toBeLessThan(cameraLimits.minZoom);
    saveView('camera', view);
    expect(loadView('camera')).toEqual(view);
  }
});
test('city pitch remains unchanged and overview is level through the engine range', () => {
  expect(constrainCamera({ zoom: 15.8, pitch: 52 })).toEqual({ pitch: 52 });
  for (const zoom of [cameraLimits.minZoom, -0.5, 0, 1.7, 5]) {
    expect(constrainCamera({ zoom, pitch: 55 })).toEqual({ pitch: 0 });
  }
});
test('pitch allowance changes continuously and never adds unsolicited tilt', () => {
  let previous = 0;
  for (let zoom = 5; zoom < 12; zoom += 0.01) {
    const pitch = constrainCamera({ zoom, pitch: 70 }).pitch;
    expect(pitch).toBeGreaterThanOrEqual(previous);
    expect(pitch - previous).toBeLessThan(0.2);
    expect(constrainCamera({ zoom, pitch: 0 }).pitch).toBe(0);
    previous = pitch;
  }
});
test.each([-6.01, 19.01, NaN])('rejects corrupt/out-of-range saved zoom %s', (zoom) => {
  saveView('camera', { ...initialView, zoom });
  expect(loadView('camera')).toEqual(initialView);
});
test('rejects malformed camera without throwing or preventing initial navigation', () => {
  values.set('camera', '{bad json');
  expect(loadView('camera')).toEqual(initialView);
  values.set('camera', JSON.stringify({ ...initialView, center: [NaN, 0] }));
  expect(loadView('camera')).toEqual(initialView);
});

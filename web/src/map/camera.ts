export interface CameraView {
  center: [number, number];
  zoom: number;
  bearing: number;
  pitch: number;
}
// Keep persistence and the renderer on the same limits. Negative zoom is a
// valid globe overview, particularly on narrow screens.
export const cameraLimits = { minZoom: -2, maxZoom: 19, maxPitch: 70 } as const;
const maxLatitude = 85.051129;
export function minimumGlobeZoom(latitude: number): number {
  // MapLibre's globe keeps its apparent radius stable across latitudes. Its
  // configured minZoom is equatorial; actual getZoom() can be lower near poles.
  return cameraLimits.minZoom + Math.log2(Math.cos((latitude * Math.PI) / 180));
}
export const overviewZoom = 5;
export function constrainCamera({ zoom, pitch }: Pick<CameraView, 'zoom' | 'pitch'>): {
  pitch: number;
} {
  // Repair a saved overview only when loading it. Do not use this as a
  // transformCameraUpdate callback: input must use the same camera as rendering.
  const progress = Math.min(1, Math.max(0, (zoom - overviewZoom) / (12 - overviewZoom)));
  const maxPitch = cameraLimits.maxPitch * progress * progress * (3 - 2 * progress);
  return { pitch: Math.min(pitch, maxPitch) };
}
export const initialView: CameraView = { center: [68, 29], zoom: 1.7, bearing: 0, pitch: 0 };
export function fitInitialView(width: number, height: number): CameraView {
  return {
    ...initialView,
    zoom: Math.min(
      initialView.zoom,
      1.7 + Math.log2((Math.max(120, Math.min(width, height)) * 0.78) / 470),
    ),
  };
}
export function loadView(key: string, fallback = initialView): CameraView {
  try {
    const value = JSON.parse(localStorage.getItem(key) ?? 'null') as CameraView | null;
    if (
      value &&
      Array.isArray(value.center) &&
      value.center.length === 2 &&
      [...value.center, value.zoom, value.bearing, value.pitch].every(Number.isFinite) &&
      Math.abs(value.center[1]) <= maxLatitude &&
      value.zoom >= minimumGlobeZoom(value.center[1]) - 1e-7 &&
      value.zoom <= cameraLimits.maxZoom &&
      value.pitch >= 0 &&
      value.pitch <= cameraLimits.maxPitch
    ) {
      return { ...value, ...constrainCamera(value) };
    }
  } catch {
    /* corrupt or unavailable browser storage does not prevent map navigation */
  }
  return fallback;
}
export function saveView(key: string, view: CameraView) {
  try {
    localStorage.setItem(key, JSON.stringify(view));
  } catch {
    /* private browsing / quota */
  }
}
export function forgetView(key: string) {
  try {
    localStorage.removeItem(key);
  } catch {
    /* unavailable browser storage */
  }
}

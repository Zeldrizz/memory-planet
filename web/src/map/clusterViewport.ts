import { cameraLimits } from './camera';

export interface Viewport {
  west: number;
  east: number;
  south: number;
  north: number;
  zoom: number;
}

// Keep a small overlap between adjacent levels. Reversing a tiny wheel/pinch
// movement must not immediately undo a split that has just completed.
export const clusterZoomSlack = 0.2;
const viewportPadding = 0.25;
const normalize = (lon: number) => ((((lon + 180) % 360) + 360) % 360) - 180;
const width = (v: Viewport) => (v.east >= v.west ? v.east - v.west : 360 + v.east - v.west);

export function clusterLevel(zoom: number, previous?: number): number {
  // The camera cannot cross the usual upper threshold at its maximum zoom.
  // Reach the final level there, then retain the normal reverse-zoom slack.
  // Allow only floating-point rounding, not an extra visible zoom band.
  if (zoom >= cameraLimits.maxZoom - 1e-7) {
    return Math.floor(cameraLimits.maxZoom);
  }
  const next = Math.floor(Math.max(0, zoom));
  if (previous === undefined) {
    return next;
  }
  if (zoom >= previous + 1 + clusterZoomSlack) {
    return Math.floor(zoom - clusterZoomSlack);
  }
  if (zoom < previous - clusterZoomSlack) {
    return Math.max(0, Math.floor(zoom + clusterZoomSlack));
  }
  return previous;
}

export function bufferedViewport(view: Viewport, level: number): Viewport {
  const longitudePadding = width(view) * viewportPadding;
  const latitudePadding = (view.north - view.south) * viewportPadding;
  const fullWorld = width(view) + 2 * longitudePadding >= 360;
  return {
    west: fullWorld ? -180 : normalize(view.west - longitudePadding),
    east: fullWorld ? 180 : normalize(view.east + longitudePadding),
    south: Math.max(-90, view.south - latitudePadding),
    north: Math.min(90, view.north + latitudePadding),
    zoom: level,
  };
}

export function coversViewport(loaded: Viewport, view: Viewport, level: number): boolean {
  if (loaded.zoom !== level || loaded.south > view.south || loaded.north < view.north) {
    return false;
  }
  if (width(loaded) >= 360) {
    return true;
  }
  const offset = (((view.west - loaded.west) % 360) + 360) % 360;
  return offset + width(view) <= width(loaded) + 1e-9;
}

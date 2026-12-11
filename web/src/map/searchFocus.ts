import type { Map as GlobeMap } from 'maplibre-gl';
import type { SearchFocus } from './placeResults';

type SearchCamera = Pick<GlobeMap, 'getCenter' | 'getZoom' | 'getCanvas' | 'unproject'>;

// Sample the ground near the visual centre. This accounts for latitude,
// viewport size and projection without treating the distant tilted horizon
// as the area the user wants to search.
export function measureSearchFocus(map: SearchCamera): SearchFocus {
  const center = map.getCenter();
  const focus: SearchFocus = { lon: center.lng, lat: center.lat, zoom: map.getZoom() };
  const { clientWidth: width, clientHeight: height } = map.getCanvas();
  if (width <= 0 || height <= 0) {
    return focus;
  }
  const offset = Math.min(16, width / 4);
  const sample = map.unproject([width / 2 + offset, height / 2]);
  const metresPerPixel = center.distanceTo(sample) / offset;
  const spanKm = (metresPerPixel * Math.max(width, height)) / 1000;
  return Number.isFinite(spanKm) && spanKm > 0 ? { ...focus, spanKm } : focus;
}

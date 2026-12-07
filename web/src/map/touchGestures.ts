import type { Map as MapInstance } from 'maplibre-gl';

// MapLibre shares its pinch handler with one-finger double-tap-and-drag zoom.
// A second finger must start a pinch, even when it joins just after a tap.
// Reset through the public API before the native touchstart handler runs;
// leave all movement, rotation, pitch and inertia to MapLibre itself.
export function bindTouchGestures(map: Pick<MapInstance, 'getCanvas' | 'touchZoomRotate'>) {
  const canvas = map.getCanvas();
  let contacts = 0;
  const start = (event: TouchEvent) => {
    const next = event.touches.length;
    if (contacts < 2 && next >= 2 && map.touchZoomRotate.isEnabled()) {
      map.touchZoomRotate.disable();
      map.touchZoomRotate.enable();
    }
    contacts = next;
  };
  const finish = (event: TouchEvent) => {
    contacts = event.touches.length;
  };
  const options = { capture: true, passive: true };
  canvas.addEventListener('touchstart', start, options);
  canvas.addEventListener('touchend', finish, options);
  canvas.addEventListener('touchcancel', finish, options);
  return () => {
    canvas.removeEventListener('touchstart', start, options);
    canvas.removeEventListener('touchend', finish, options);
    canvas.removeEventListener('touchcancel', finish, options);
  };
}

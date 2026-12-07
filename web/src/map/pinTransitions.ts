import type { Pin } from './Globe';
import { mapItemKey } from './previewMarkers';

export const pinTransitionDuration = 300;
type Point = [number, number];
export interface PinFrame {
  pin: Pin;
  position: Point;
  opacity: number;
  interactive: boolean;
}
interface Change {
  pin: Pin;
  from: Point;
  to: Point;
  fromOpacity: number;
  entering: boolean;
  leaving: boolean;
}
const point = (pin: Pin): Point => [pin.lon, pin.lat];
const bounds = (pin: Pin) =>
  pin.bounds ?? { west: pin.lon, east: pin.lon, south: pin.lat, north: pin.lat };

// Nested grid cells give us parent/child containment without exposing memory
// IDs in cluster responses. Only authorized, already displayed geometry is used.
function parent(pin: Pin, candidates: Pin[]): Pin | undefined {
  const child = bounds(pin);
  let closest: Pin | undefined;
  let area = Infinity;
  for (const candidate of candidates) {
    const b = bounds(candidate);
    if (
      b.west <= child.west &&
      b.east >= child.east &&
      b.south <= child.south &&
      b.north >= child.north
    ) {
      const size = (b.east - b.west) * (b.north - b.south);
      if (size < area) {
        closest = candidate;
        area = size;
      }
    }
  }
  return closest;
}

export function planPinTransition(
  previous: Pin[],
  next: Pin[],
  current: PinFrame[] = [],
): Change[] {
  const rendered = new Map(current.map((frame) => [mapItemKey(frame.pin), frame]));
  const position = (pin: Pin): Point => rendered.get(mapItemKey(pin))?.position ?? point(pin);
  const before = new Map(previous.map((pin) => [mapItemKey(pin), pin]));
  const after = new Set(next.map(mapItemKey));
  const changes: Change[] = next.map((pin) => {
    const existing = before.get(mapItemKey(pin));
    return {
      pin,
      from: position(existing ?? parent(pin, previous) ?? pin),
      fromOpacity: existing ? (rendered.get(mapItemKey(pin))?.opacity ?? 1) : 0,
      to: point(pin),
      entering: !existing,
      leaving: false,
    };
  });
  for (const pin of previous) {
    if (!after.has(mapItemKey(pin))) {
      changes.push({
        pin,
        from: position(pin),
        to: point(parent(pin, next) ?? pin),
        fromOpacity: rendered.get(mapItemKey(pin))?.opacity ?? 1,
        entering: false,
        leaving: true,
      });
    }
  }
  return changes;
}

export function transitionFrames(changes: Change[], progress: number): PinFrame[] {
  const value = Math.max(0, Math.min(1, progress));
  const eased = value * value * (3 - 2 * value);
  return changes.map(({ pin, from, to, fromOpacity, leaving }) => ({
    pin,
    position: [from[0] + (to[0] - from[0]) * eased, from[1] + (to[1] - from[1]) * eased],
    opacity: fromOpacity + ((leaving ? 0 : 1) - fromOpacity) * eased,
    interactive: !leaving,
  }));
}

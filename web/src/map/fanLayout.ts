export interface ScreenPoint {
  x: number;
  y: number;
}
export interface ScreenRect {
  left: number;
  top: number;
  right: number;
  bottom: number;
}

export const fanMarkerSize = 54;
export const fanSpacing = 88;
const clearance = fanMarkerSize / 2 + 8;
const distance = (a: ScreenPoint, b: ScreenPoint) => Math.hypot(a.x - b.x, a.y - b.y);

// Positions are presentation-only pixels. No geographic coordinate is changed.
// A circle reads well for small groups; a staggered lattice makes better use of
// a narrow screen for larger groups. A group is never partially displayed.
export function fanLayout(
  count: number,
  anchor: ScreenPoint,
  area: ScreenRect,
  obstacles: ScreenRect[] = [],
): ScreenPoint[] | undefined {
  if (
    ![anchor.x, anchor.y, ...Object.values(area)].every(Number.isFinite) ||
    !Number.isSafeInteger(count) ||
    count < 2 ||
    area.right <= area.left ||
    area.bottom <= area.top
  ) {
    return;
  }
  const free = (point: ScreenPoint) =>
    point.x >= area.left &&
    point.x <= area.right &&
    point.y >= area.top &&
    point.y <= area.bottom &&
    obstacles.every(
      (b) =>
        point.x < b.left - clearance ||
        point.x > b.right + clearance ||
        point.y < b.top - clearance ||
        point.y > b.bottom + clearance,
    );
  const radius = Math.max(fanSpacing * 0.8, fanSpacing / (2 * Math.sin(Math.PI / count)));
  if (radius * 2 <= area.right - area.left && radius * 2 <= area.bottom - area.top) {
    const center = {
      x: Math.max(area.left + radius, Math.min(area.right - radius, anchor.x)),
      y: Math.max(area.top + radius, Math.min(area.bottom - radius, anchor.y)),
    };
    const circle = Array.from({ length: count }, (_, i) => ({
      x: center.x + radius * Math.cos(-Math.PI / 2 + (i * 2 * Math.PI) / count),
      y: center.y + radius * Math.sin(-Math.PI / 2 + (i * 2 * Math.PI) / count),
    }));
    if (circle.every(free)) {
      return circle;
    }
  }
  const candidates: ScreenPoint[] = [];
  const stepY = (fanSpacing * Math.sqrt(3)) / 2;
  const origin = {
    x: Math.max(area.left, Math.min(area.right, anchor.x)),
    y: Math.max(area.top, Math.min(area.bottom, anchor.y)),
  };
  for (
    let row = Math.floor((area.top - origin.y) / stepY);
    row <= Math.ceil((area.bottom - origin.y) / stepY);
    row++
  ) {
    const offset = (Math.abs(row % 2) * fanSpacing) / 2;
    for (
      let col = Math.floor((area.left - origin.x) / fanSpacing) - 1;
      col <= Math.ceil((area.right - origin.x) / fanSpacing);
      col++
    ) {
      const point = { x: origin.x + col * fanSpacing + offset, y: origin.y + row * stepY };
      if (distance(point, anchor) >= fanSpacing * 0.75 && free(point)) {
        candidates.push(point);
      }
    }
  }
  if (candidates.length < count) {
    return;
  }
  return candidates
    .sort((a, b) => distance(a, anchor) - distance(b, anchor) || a.y - b.y || a.x - b.x)
    .slice(0, count);
}

export interface PhotoTransform {
  scale: number;
  x: number;
  y: number;
}
export interface PhotoSize {
  width: number;
  height: number;
}
export const initialPhotoTransform: PhotoTransform = { scale: 1, x: 0, y: 0 };
// The image may be smaller than its viewport in either axis. Keep its edges
// inside that viewport without permitting a pan into empty background.
export function constrainPhoto(
  transform: PhotoTransform,
  image: PhotoSize,
  viewport: PhotoSize,
): PhotoTransform {
  const scale = Math.min(6, Math.max(1, transform.scale));
  const x = Math.max(0, (image.width * scale - viewport.width) / 2);
  const y = Math.max(0, (image.height * scale - viewport.height) / 2);
  return {
    scale,
    x: x ? Math.min(x, Math.max(-x, transform.x)) : 0,
    y: y ? Math.min(y, Math.max(-y, transform.y)) : 0,
  };
}
export function zoomPhoto(
  start: PhotoTransform,
  factor: number,
  anchor: { x: number; y: number },
  current = anchor,
): PhotoTransform {
  const scale = Math.min(6, Math.max(1, start.scale * factor));
  const ratio = scale / start.scale;
  return {
    scale,
    x: current.x - (anchor.x - start.x) * ratio,
    y: current.y - (anchor.y - start.y) * ratio,
  };
}

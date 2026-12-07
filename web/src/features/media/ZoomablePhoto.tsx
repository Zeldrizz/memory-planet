import {
  useCallback,
  useEffect,
  useRef,
  useState,
  type PointerEvent as ReactPointerEvent,
} from 'react';
import {
  constrainPhoto,
  initialPhotoTransform,
  zoomPhoto,
  type PhotoTransform,
} from './photoTransform';
type Point = { x: number; y: number };
type Gesture = { points: Point[]; start: PhotoTransform; pinched: boolean; background: boolean };
const distance = (points: Point[]) =>
  Math.hypot(points[1].x - points[0].x, points[1].y - points[0].y);
const midpoint = (points: Point[]) => ({
  x: (points[0].x + points[1].x) / 2,
  y: (points[0].y + points[1].y) / 2,
});

// Pointer capture keeps a pinch local to the image, including when a finger
// crosses its edge. The surrounding controls and the browser viewport never scale.
export function ZoomablePhoto({
  src,
  alt,
  previous,
  next,
  onBackdrop,
}: {
  src: string;
  alt: string;
  previous: () => void;
  next: () => void;
  onBackdrop: () => void;
}) {
  const stage = useRef<HTMLDivElement>(null);
  const image = useRef<HTMLImageElement>(null);
  const pointers = useRef(new Map<number, Point>());
  const gesture = useRef<Gesture | null>(null);
  const transform = useRef(initialPhotoTransform);
  const [position, setPosition] = useState(initialPhotoTransform);
  const apply = useCallback((value: PhotoTransform) => {
    if (!stage.current || !image.current) {
      return;
    }
    const bounded = constrainPhoto(
      value,
      { width: image.current.clientWidth, height: image.current.clientHeight },
      { width: stage.current.clientWidth, height: stage.current.clientHeight },
    );
    transform.current = bounded;
    setPosition(bounded);
  }, []);
  const point = (event: Pick<ReactPointerEvent, 'clientX' | 'clientY'>): Point => {
    const box = stage.current!.getBoundingClientRect();
    return {
      x: event.clientX - box.left - box.width / 2,
      y: event.clientY - box.top - box.height / 2,
    };
  };
  const begin = (pinched: boolean, background = gesture.current?.background ?? false) => {
    gesture.current = {
      points: [...pointers.current.values()],
      start: transform.current,
      pinched,
      background,
    };
  };
  useEffect(() => {
    const observer = new ResizeObserver(() => apply(transform.current));
    if (stage.current) {
      observer.observe(stage.current);
    }
    return () => observer.disconnect();
  }, [apply]);
  return (
    <div
      ref={stage}
      className="lightbox-image-stage"
      onPointerDown={(event) => {
        if (event.pointerType === 'mouse' && event.button !== 0) {
          return;
        }
        event.preventDefault();
        event.currentTarget.setPointerCapture(event.pointerId);
        pointers.current.set(event.pointerId, point(event));
        begin(
          pointers.current.size > 1 || !!gesture.current?.pinched,
          event.target === event.currentTarget,
        );
      }}
      onPointerMove={(event) => {
        if (!pointers.current.has(event.pointerId) || !gesture.current) {
          return;
        }
        pointers.current.set(event.pointerId, point(event));
        const points = [...pointers.current.values()];
        const start = gesture.current;
        if (points.length >= 2 && start.points.length >= 2) {
          const length = distance(start.points);
          if (length > 0) {
            apply(
              zoomPhoto(
                start.start,
                distance(points) / length,
                midpoint(start.points),
                midpoint(points),
              ),
            );
          }
        } else if (points.length === 1 && start.start.scale > 1) {
          apply({
            ...start.start,
            x: start.start.x + points[0].x - start.points[0].x,
            y: start.start.y + points[0].y - start.points[0].y,
          });
        }
      }}
      onPointerUp={(event) => {
        const start = gesture.current;
        if (!start || !pointers.current.has(event.pointerId)) {
          return;
        }
        const last = point(event);
        pointers.current.delete(event.pointerId);
        if (!pointers.current.size) {
          gesture.current = null;
          if (!start.pinched && start.start.scale === 1) {
            const dx = last.x - start.points[0].x;
            const dy = last.y - start.points[0].y;
            if (start.background && Math.hypot(dx, dy) < 6) {
              onBackdrop();
              return;
            }
            if (Math.abs(dx) > 60 && Math.abs(dx) > Math.abs(dy) * 1.4) {
              if (dx > 0) {
                previous();
              } else {
                next();
              }
            }
          }
        } else {
          begin(true);
        }
      }}
      onPointerCancel={() => {
        pointers.current.clear();
        gesture.current = null;
      }}
      onLostPointerCapture={(event) => {
        pointers.current.delete(event.pointerId);
        if (!pointers.current.size) {
          gesture.current = null;
        }
      }}
      onDoubleClick={(event) => {
        event.preventDefault();
        apply(
          transform.current.scale > 1
            ? initialPhotoTransform
            : zoomPhoto(transform.current, 2, point(event)),
        );
      }}
    >
      <img
        ref={image}
        src={src}
        alt={alt}
        draggable={false}
        onLoad={() => apply(initialPhotoTransform)}
        style={{
          transform: `translate3d(${position.x}px, ${position.y}px, 0) scale(${position.scale})`,
        }}
      />
    </div>
  );
}

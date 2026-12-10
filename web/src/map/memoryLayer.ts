import type { Map as GlobeMap, GeoJSONSource } from 'maplibre-gl';
import type { FeatureCollection, Point } from 'geojson';
import type { Pin } from './Globe';
import type { ResourceRef } from '../api/owner';
import { ClusterFan } from './clusterFan';
import { fanSpacing } from './fanLayout';
import { cameraLimits } from './camera';
import { MapPreviewMarkers, mapItemKey } from './previewMarkers';
import {
  pinTransitionDuration,
  planPinTransition,
  transitionFrames,
  type PinFrame,
} from './pinTransitions';

type Collection = FeatureCollection<Point>;

// One clock coordinates canvas pins and DOM photo markers. Source writes are
// serialized and coalesced: a slow map worker cannot apply stale frames later.
export class MemoryMapLayer {
  private previews: MapPreviewMarkers;
  private fan: ClusterFan;
  private available: Pin[] = [];
  private pins: Pin[] = [];
  private frames: PinFrame[] = [];
  private scope = '';
  private picking = false;
  private pending: Pin[] | undefined;
  private animation: number | undefined;
  private queued: Collection | undefined;
  private writing = false;
  private disposed = false;
  private lastSourceFrame = -Infinity;
  private motion = window.matchMedia('(prefers-reduced-motion: reduce)');

  constructor(
    private map: GlobeMap,
    select: (memory: ResourceRef) => void,
    openCluster: (token: string) => void,
    private reportError: () => void,
  ) {
    const selectMemory = (memory: ResourceRef) => {
      this.fan.close(false);
      select(memory);
    };
    this.previews = new MapPreviewMarkers(map, selectMemory, (token) => this.openCluster(token));
    this.fan = new ClusterFan(map, selectMemory, openCluster, (key) =>
      this.previews.setExpanded(key),
    );
    map.on('movestart', this.onMoveStart);
    map.on('moveend', this.onMoveEnd);
    this.motion.addEventListener('change', this.settle);
  }

  update(pins: Pin[], picking: boolean, scope: string) {
    const reset = scope !== this.scope || picking !== this.picking || pins.length === 0;
    this.available = pins;
    this.fan.update(pins, picking, reset);
    this.scope = scope;
    this.picking = picking;
    if (reset) {
      // Audience/account changes must remove old content immediately, including
      // outgoing animation frames. Never fade private records across filters.
      this.pending = undefined;
      this.cancel();
      this.previews.clear();
      this.pins = pins;
      this.commit();
      return;
    }
    if (this.map.isMoving() && !this.map.isZooming()) {
      this.pending = pins;
      return;
    }
    this.animate(pins);
  }

  openCluster(token: string) {
    const pin = this.available.find((pin) => pin.type === 'cluster' && pin.cluster_token === token);
    if (!pin) {
      return;
    }
    if (pin.bounds) {
      const { west, south, east, north } = pin.bounds;
      const corners = [
        [west, south],
        [west, north],
        [east, south],
        [east, north],
      ].map(([lon, lat]) => this.map.project([lon, lat]));
      const width =
        Math.max(...corners.map((point) => point.x)) - Math.min(...corners.map((point) => point.x));
      const height =
        Math.max(...corners.map((point) => point.y)) - Math.min(...corners.map((point) => point.y));
      if (Math.hypot(width, height) > fanSpacing) {
        // An explicit cluster tap frames all members, rather than zooming into
        // its centroid until the members have left the screen.
        this.map.fitBounds(
          [
            [west, south],
            [east, north],
          ],
          {
            padding: { top: 88, bottom: 72, left: 56, right: 56 },
            maxZoom: cameraLimits.maxZoom,
            duration: 650,
            pitch: 0,
          },
        );
        return;
      }
    }
    this.fan.open(pin);
  }

  closeFan() {
    this.fan.close();
  }

  private onMoveStart = () => {
    // An already visible transition may finish during the next gesture. Do not
    // snap its markers to the endpoint; discard only queued old-camera data.
    this.pending = undefined;
  };
  private onMoveEnd = () => {
    if (this.pending) {
      const pins = this.pending;
      this.pending = undefined;
      this.animate(pins);
    }
  };

  private cancel() {
    if (this.animation !== undefined) {
      cancelAnimationFrame(this.animation);
      this.animation = undefined;
    }
  }

  private settle = () => {
    this.cancel();
    this.commit();
  };

  private commit() {
    this.previews.update(this.pins, this.picking);
    const frames = this.pins.map((pin): PinFrame => ({
      pin,
      position: [pin.lon, pin.lat],
      opacity: 1,
      interactive: true,
    }));
    this.frames = frames;
    this.previews.present(frames);
    this.queueSource(frames);
  }

  private animate(pins: Pin[]) {
    this.cancel();
    const visible = this.frames.filter((frame) => frame.opacity > 0);
    const changes = planPinTransition(
      visible.map((frame) => frame.pin),
      pins,
      visible,
    );
    this.pins = pins;
    const stationary = changes.every(
      (change) =>
        !change.entering &&
        !change.leaving &&
        change.fromOpacity === 1 &&
        change.from[0] === change.to[0] &&
        change.from[1] === change.to[1],
    );
    if (stationary || this.motion.matches || document.hidden || this.picking) {
      this.commit();
      return;
    }
    this.previews.update(
      changes.map((change) => change.pin),
      false,
    );
    const started = performance.now();
    this.lastSourceFrame = -Infinity;
    const draw = (now: number) => {
      const progress = Math.min(1, Math.max(0, (now - started) / pinTransitionDuration));
      const frames = transitionFrames(changes, progress);
      this.frames = frames;
      this.previews.present(frames);
      // DOM markers run at display refresh rate; GeoJSON work is bounded to
      // 30 updates/second for the existing maximum of 500 map groups.
      if (now - this.lastSourceFrame >= 1000 / 30 || progress === 1) {
        this.lastSourceFrame = now;
        this.queueSource(frames);
      }
      if (progress < 1) {
        this.animation = requestAnimationFrame(draw);
      } else {
        this.animation = undefined;
        this.commit();
      }
    };
    draw(started);
  }

  private queueSource(frames: PinFrame[]) {
    this.queued = {
      type: 'FeatureCollection',
      features: frames.map(({ pin, position, opacity, interactive }) => ({
        type: 'Feature',
        id: mapItemKey(pin),
        properties: {
          map_key: mapItemKey(pin),
          id: pin.id,
          owner_id: pin.owner_id,
          title: pin.title,
          count: pin.count ?? 1,
          cluster_token: pin.cluster_token,
          opacity,
          interactive,
        },
        geometry: { type: 'Point', coordinates: position },
      })),
    };
    void this.flush();
  }

  private async flush() {
    if (this.writing || this.disposed) {
      return;
    }
    this.writing = true;
    try {
      while (this.queued && !this.disposed) {
        const data = this.queued;
        this.queued = undefined;
        const source = this.map.getSource('mp-memories') as GeoJSONSource | undefined;
        if (!source) {
          break;
        }
        await source.setData(data);
      }
    } catch {
      if (!this.disposed) {
        this.reportError();
      }
    } finally {
      this.writing = false;
    }
  }

  dispose() {
    this.disposed = true;
    this.cancel();
    this.queued = undefined;
    this.map.off('movestart', this.onMoveStart);
    this.map.off('moveend', this.onMoveEnd);
    this.motion.removeEventListener('change', this.settle);
    this.fan.dispose();
    this.previews.dispose();
  }
}

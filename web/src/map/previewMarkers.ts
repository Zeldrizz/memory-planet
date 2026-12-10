import { Marker, type Map as GlobeMap } from 'maplibre-gl';
import { t } from '../i18n/locale';
import { ClusterPreviewPages, type ClusterPreviewFeed } from './clusterPreviewPages';
import { previewURL, type Preview } from '../features/media/preview';
import type { Pin } from './Globe';
import { resourceKey, type ResourceRef } from '../api/owner';
import type { PinFrame } from './pinTransitions';

export const previewZoom = 8;
export const previewInterval = 2000;
const imageConcurrency = 4;
const imageStartInterval = 180;

type Frame = {
  image: HTMLImageElement;
  url: string;
  state: 'idle' | 'queued' | 'loading' | 'ready' | 'failed';
};
type Entry = {
  pin: Pin;
  key: string;
  marker: Marker;
  button: HTMLButtonElement;
  frames: Frame[];
  index: number;
  target: number;
  shownAt: number;
  paused: boolean;
  feed?: ClusterPreviewFeed;
  outgoing?: Frame;
};

// Tokens expire and change between responses. Geometry identifies a cluster
// across refreshes so that its carousel and MapLibre feature state survive.
export function mapItemKey(pin: Pin): string {
  if (pin.type !== 'cluster') {
    return resourceKey(pin);
  }
  const b = pin.bounds;
  return 'cluster:' + (b ? [b.west, b.south, b.east, b.north] : [pin.lon, pin.lat]).join(':');
}

function covers(pin: Pin): Preview[] {
  return pin.type === 'cluster' ? (pin.previews ?? []) : pin.preview ? [pin.preview] : [];
}

// Only thumbnails are loaded. A shared timer rotates cached image elements;
// revisiting a frame never starts another authenticated media request.
export class MapPreviewMarkers {
  private pins: Pin[] = [];
  private presentation = new Map<string, PinFrame>();
  private picking = false;
  private expanded: string | undefined;
  private markers = new Map<string, Entry>();
  private reducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)');
  private timer: ReturnType<typeof setInterval>;
  private loader: ReturnType<typeof setTimeout> | undefined;
  private activeImages = 0;
  private lastImageStart = -Infinity;
  private pages: ClusterPreviewPages;
  private disposed = false;

  constructor(
    private map: GlobeMap,
    private select: (memory: ResourceRef) => void,
    private openCluster: (token: string) => void,
  ) {
    this.pages = new ClusterPreviewPages(
      () => document.hidden || this.reducedMotion.matches || this.map.isMoving(),
    );
    map.on('moveend', this.refresh);
    map.on('zoomend', this.refresh);
    map.on('movestart', this.pausePages);
    document.addEventListener('visibilitychange', this.activityChanged);
    this.reducedMotion.addEventListener('change', this.activityChanged);
    this.timer = setInterval(this.rotate, 100);
  }

  update(pins: Pin[], picking: boolean) {
    this.pins = pins;
    this.picking = picking;
    this.refresh();
  }

  setExpanded(key: string | undefined) {
    this.expanded = key;
    for (const entry of this.markers.values()) {
      this.place(entry);
    }
  }

  present(frames: PinFrame[]) {
    this.presentation = new Map(frames.map((frame) => [mapItemKey(frame.pin), frame]));
    for (const entry of this.markers.values()) {
      this.place(entry);
    }
  }

  private place(entry: Entry) {
    const frame = this.presentation.get(mapItemKey(entry.pin));
    entry.marker.setLngLat(frame?.position ?? [entry.pin.lon, entry.pin.lat]);
    entry.button.style.opacity = String(frame?.opacity ?? 1);
    entry.button.style.visibility = mapItemKey(entry.pin) === this.expanded ? 'hidden' : '';
    entry.button.disabled = frame?.interactive === false;
    entry.button.style.pointerEvents = frame?.interactive === false ? 'none' : '';
  }

  private refresh = () => {
    const container = this.map.getContainer();
    const center = { x: container.clientWidth / 2, y: container.clientHeight / 2 };
    const choices =
      !this.picking && this.map.getZoom() >= previewZoom
        ? this.pins
            .filter((pin) => covers(pin).length > 0)
            .map((pin) => ({ pin, point: this.map.project([pin.lon, pin.lat]) }))
            .filter(
              ({ point }) =>
                point.x >= 0 &&
                point.y >= 0 &&
                point.x <= container.clientWidth &&
                point.y <= container.clientHeight,
            )
            .sort(
              (a, b) =>
                Math.hypot(a.point.x - center.x, a.point.y - center.y) -
                Math.hypot(b.point.x - center.x, b.point.y - center.y),
            )
            .map(({ pin }) => pin)
        : [];
    const keep = new Set(choices.map(mapItemKey));
    for (const [id, entry] of this.markers) {
      if (!keep.has(id)) {
        this.remove(entry);
        this.markers.delete(id);
      }
    }
    for (const pin of choices) {
      const id = mapItemKey(pin);
      const previews = covers(pin);
      const key = previews.map(previewURL).join('|');
      let entry = this.markers.get(id);
      if (entry?.key !== key) {
        if (entry) {
          this.remove(entry);
        }
        entry = this.create(pin, previews, key);
        this.markers.set(id, entry);
      }
      entry.pin = pin;
      this.updateFeed(entry, previews);
      this.place(entry);
      const label =
        pin.type === 'cluster'
          ? t('Воспоминания в этом месте') + ': ' + pin.count
          : pin.title || t('Воспоминание');
      entry.button.title = label;
      entry.button.setAttribute('aria-label', label);
      const badge = entry.button.querySelector('.memory-map-count');
      if (badge) {
        badge.textContent = String(pin.count);
      }
    }
    this.pump();
  };

  private create(pin: Pin, previews: Preview[], key: string): Entry {
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'memory-map-preview';
    button.hidden = true;
    const frames: Frame[] = previews.map((preview) => {
      const image = document.createElement('img');
      image.alt = '';
      image.decoding = 'async';
      image.hidden = true;
      button.append(image);
      return { image, url: previewURL(preview), state: 'idle' };
    });
    if (pin.type === 'cluster') {
      const badge = document.createElement('span');
      badge.className = 'memory-map-count';
      badge.setAttribute('aria-hidden', 'true');
      button.append(badge);
    }
    const marker = new Marker({ element: button, anchor: 'bottom', offset: [0, -10] })
      .setLngLat([pin.lon, pin.lat])
      .addTo(this.map);
    const entry: Entry = {
      pin,
      key,
      marker,
      button,
      frames,
      index: -1,
      target: 0,
      shownAt: 0,
      paused: false,
    };
    frames[0].state = 'queued';
    button.addEventListener('pointerdown', (event) => event.stopPropagation());
    button.addEventListener('pointerenter', () => {
      entry.paused = true;
    });
    button.addEventListener('pointerleave', () => {
      entry.paused = document.activeElement === button;
    });
    button.addEventListener('focus', () => {
      entry.paused = true;
    });
    button.addEventListener('blur', () => {
      entry.paused = button.matches(':hover');
    });
    button.addEventListener('click', (event) => {
      event.stopPropagation();
      if (entry.pin.type === 'cluster') {
        if (entry.pin.cluster_token) {
          this.openCluster(entry.pin.cluster_token);
        }
      } else {
        this.select({ id: entry.pin.id, owner_id: entry.pin.owner_id });
      }
    });
    return entry;
  }

  // Retain one page and one prefetched page per visible cluster. Paging is
  // unbounded in total: reaching the end starts a fresh traversal, not a cap
  // on how many different memories the carousel can show.
  private updateFeed(entry: Entry, initial: Preview[]) {
    const token = entry.pin.cluster_token;
    const eligible =
      entry.pin.type === 'cluster' && token && initial.length === 1 && (entry.pin.count ?? 0) > 1;
    if (!eligible) {
      this.pages.remove(entry.feed);
      entry.feed = undefined;
      return;
    }
    if (entry.feed?.token === token) {
      return;
    }
    if (entry.feed) {
      this.pages.remove(entry.feed);
      this.replaceFrames(entry, initial);
    }
    entry.feed = this.pages.add(
      token,
      () =>
        (entry.index >= 0 || entry.frames.every((frame) => frame.state === 'failed')) &&
        !entry.paused,
      () => {
        entry.button.hidden = true;
        this.featureState(entry, false);
        this.replaceFrames(entry, []);
      },
    );
  }

  private replaceFrames(entry: Entry, previews: Preview[]) {
    const previous = entry.frames[entry.index];
    const old = entry.frames;
    const frames = previews.map((preview) => {
      const url = previewURL(preview);
      const existing = old.find((frame) => frame.url === url);
      if (existing) {
        return existing;
      }
      const image = document.createElement('img');
      image.alt = '';
      image.decoding = 'async';
      image.hidden = true;
      entry.button.prepend(image);
      return { image, url, state: 'idle' as const };
    });
    if (entry.outgoing) {
      this.releaseFrame(entry.outgoing);
    }
    entry.outgoing = frames.length && previous && !frames.includes(previous) ? previous : undefined;
    for (const frame of old) {
      if (!frames.includes(frame) && frame !== entry.outgoing) {
        this.releaseFrame(frame);
      }
    }
    entry.frames = frames;
    entry.index = previous ? frames.indexOf(previous) : -1;
    entry.target =
      entry.index < 0 ? frames.findIndex((frame) => frame.state !== 'failed') : this.next(entry);
    if (
      entry.target >= 0 &&
      entry.target !== entry.index &&
      entry.frames[entry.target].state === 'ready'
    ) {
      this.show(entry, entry.target);
    } else {
      this.queue(entry, entry.target);
    }
  }

  private activityChanged = () => {
    if (document.hidden || this.reducedMotion.matches) {
      this.pausePages();
    }
    this.pump();
    this.pages.pump();
  };

  private pausePages = () => this.pages.pause();

  private next(entry: Entry): number {
    for (let step = 1; step <= entry.frames.length; step++) {
      const index = (Math.max(0, entry.index) + step) % entry.frames.length;
      if (entry.frames[index].state !== 'failed') {
        return index;
      }
    }
    return -1;
  }

  private show(entry: Entry, index: number) {
    const previous = entry.index;
    if (previous >= 0 && entry.outgoing) {
      this.releaseFrame(entry.outgoing);
      entry.outgoing = undefined;
    }
    entry.button.classList.toggle(
      'has-transition',
      (previous >= 0 && previous !== index) || Boolean(entry.outgoing),
    );
    if (entry.outgoing) {
      entry.outgoing.image.classList.remove('is-current');
      entry.outgoing.image.classList.add('is-previous');
    }
    entry.frames.forEach((frame, i) => {
      frame.image.classList.toggle('is-current', i === index);
      frame.image.classList.toggle('is-previous', i === previous && previous !== index);
    });
    entry.index = index;
    entry.shownAt = Date.now();
    entry.button.hidden = false;
    this.featureState(entry, true);
    if (!this.reducedMotion.matches) {
      this.queue(entry, this.next(entry));
    }
  }

  private queue(entry: Entry, index: number) {
    if (index >= 0 && entry.frames[index].state === 'idle') {
      entry.frames[index].state = 'queued';
    }
  }

  private rotate = () => {
    if (document.hidden || this.reducedMotion.matches || this.map.isMoving()) {
      return;
    }
    for (const entry of this.markers.values()) {
      const exhausted =
        entry.frames.length > 0 && entry.frames.every((frame) => frame.state === 'failed');
      if (
        entry.paused ||
        (entry.index < 0 && !exhausted) ||
        Date.now() - entry.shownAt < previewInterval
      ) {
        continue;
      }
      if (entry.feed && (entry.index === entry.frames.length - 1 || exhausted)) {
        if (entry.feed.next) {
          const covers = this.pages.take(entry.feed);
          if (covers) {
            this.replaceFrames(entry, covers);
          }
        } else if (!entry.feed.singlePage && !entry.feed.stopped) {
          continue;
        }
      }
      const index = entry.index < 0 ? entry.target : this.next(entry);
      if (index < 0 || index === entry.index) {
        continue;
      }
      entry.target = index;
      if (entry.frames[index].state === 'ready') {
        this.show(entry, index);
      } else {
        this.queue(entry, index);
      }
    }
    this.pump();
    this.pages.pump();
  };

  // Bound both concurrency and request rate. Large views must not flood the
  // media gateway while all covers and the next carousel frames are warming.
  private pump = () => {
    if (this.disposed || this.loader || document.hidden || this.activeImages >= imageConcurrency) {
      return;
    }
    const entries = [...this.markers.values()];
    const entry =
      entries.find((item) => item.index < 0 && item.frames.some((f) => f.state === 'queued')) ??
      entries.find((item) => item.frames.some((f) => f.state === 'queued'));
    if (!entry) {
      return;
    }
    const delay = imageStartInterval - (Date.now() - this.lastImageStart);
    if (delay > 0) {
      this.loader = setTimeout(() => {
        this.loader = undefined;
        this.pump();
      }, delay);
      return;
    }
    const frame = entry.frames.find((f) => f.state === 'queued')!;
    frame.state = 'loading';
    this.activeImages++;
    this.lastImageStart = Date.now();
    frame.image.onload = () => this.loaded(entry, frame, true);
    frame.image.onerror = () => this.loaded(entry, frame, false);
    frame.image.src = frame.url;
    this.pump();
  };

  private loaded(entry: Entry, frame: Frame, success: boolean) {
    if (frame.state !== 'loading' || this.disposed) {
      return;
    }
    this.activeImages--;
    frame.state = success ? 'ready' : 'failed';
    frame.image.hidden = !success;
    frame.image.onload = null;
    frame.image.onerror = null;
    const index = entry.frames.indexOf(frame);
    if (success && (entry.index < 0 || entry.target === index)) {
      this.show(entry, index);
    } else if (!success) {
      this.queue(entry, this.next(entry));
    }
    this.pump();
  }

  private featureState(entry: Entry, visible: boolean) {
    if (entry.pin.type === 'cluster' && this.map.getSource('mp-memories')) {
      this.map.setFeatureState(
        { source: 'mp-memories', id: mapItemKey(entry.pin) },
        { 'preview-visible': visible },
      );
    }
  }

  private remove(entry: Entry) {
    this.featureState(entry, false);
    this.pages.remove(entry.feed);
    for (const frame of entry.frames) {
      this.releaseFrame(frame);
    }
    if (entry.outgoing) {
      this.releaseFrame(entry.outgoing);
    }
    entry.marker.remove();
  }

  private releaseFrame(frame: Frame) {
    if (frame.state === 'loading') {
      this.activeImages--;
    }
    frame.state = 'failed';
    frame.image.onload = null;
    frame.image.onerror = null;
    frame.image.removeAttribute('src');
    frame.image.remove();
  }

  clear() {
    for (const entry of this.markers.values()) {
      this.remove(entry);
    }
    this.markers.clear();
    this.presentation.clear();
  }

  dispose() {
    this.disposed = true;
    clearInterval(this.timer);
    clearTimeout(this.loader);
    document.removeEventListener('visibilitychange', this.activityChanged);
    this.reducedMotion.removeEventListener('change', this.activityChanged);
    this.map.off('movestart', this.pausePages);
    this.map.off('moveend', this.refresh);
    this.map.off('zoomend', this.refresh);
    this.clear();
  }
}

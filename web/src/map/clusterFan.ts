import type { Map as GlobeMap } from 'maplibre-gl';
import { t } from '../i18n/locale';
import { previewURL } from '../features/media/preview';
import { cameraLimits } from './camera';
import type { MemoryPin, Pin } from './Globe';
import type { ResourceRef } from '../api/owner';
import { clusterLeaves } from './clusterLeaves';
import {
  fanLayout,
  fanMarkerSize,
  fanSpacing,
  type ScreenPoint,
  type ScreenRect,
} from './fanLayout';
import { mapItemKey } from './previewMarkers';

const duration = 360;
const svgNS = 'http://www.w3.org/2000/svg';
type Leaf = {
  pin: MemoryPin;
  button: HTMLButtonElement;
  line: SVGLineElement;
  offset: ScreenPoint;
  image?: HTMLImageElement;
};

// A screen-space overlay: expanding a fan never rewrites the map source or
// stores displaced geographic positions. Only one group can be open at a time.
export class ClusterFan {
  private root = document.createElement('div');
  private lines = document.createElementNS(svgNS, 'svg');
  private toolbar = document.createElement('div');
  private status = document.createElement('span');
  private pin: Pin | undefined;
  private leaves: Leaf[] = [];
  private pins: Pin[] = [];
  private request: AbortController | undefined;
  private frame: number | undefined;
  private automatic: ReturnType<typeof setTimeout> | undefined;
  private autoRequested = false;
  private attempted = new Set<string>();
  private lastZoom: number;
  private progress = 0;
  private closing = false;
  private enabled = true;
  private disposed = false;
  private motion = window.matchMedia('(prefers-reduced-motion: reduce)');

  constructor(
    private map: GlobeMap,
    private select: (memory: ResourceRef) => void,
    private openList: (token: string) => void,
    private expanded: (key: string | undefined) => void,
  ) {
    this.lastZoom = map.getZoom();
    this.root.className = 'memory-fan';
    this.root.hidden = true;
    this.root.setAttribute('role', 'group');
    this.root.setAttribute('aria-label', t('Воспоминания рядом на карте'));
    this.lines.setAttribute('aria-hidden', 'true');
    this.toolbar.className = 'memory-fan-toolbar';
    this.status.setAttribute('role', 'status');
    this.status.textContent = t('Загружаем воспоминания…');
    this.toolbar.append(
      this.status,
      this.control(t('Открыть список воспоминаний'), t('Списком'), () => {
        const token = this.pin?.cluster_token;
        this.close(false);
        if (token) {
          this.openList(token);
        }
      }),
      this.control(t('Свернуть метки'), '×', () => this.close()),
    );
    this.root.append(this.lines, this.toolbar);
    map.getContainer().append(this.root);
    map.on('movestart', this.onMoveStart);
    map.on('moveend', this.onMoveEnd);
    map.on('move', this.draw);
    map.on('resize', this.onResize);
    map.getContainer().addEventListener('keydown', this.onKey);
    this.motion.addEventListener('change', this.onMotion);
  }

  private control(label: string, text: string, action: () => void) {
    const button = document.createElement('button');
    button.type = 'button';
    button.textContent = text;
    button.setAttribute('aria-label', label);
    button.addEventListener('click', (event) => {
      event.stopPropagation();
      action();
    });
    for (const type of ['pointerdown', 'mousedown', 'touchstart']) {
      button.addEventListener(type, (event) => event.stopPropagation(), { passive: true });
    }
    return button;
  }

  update(pins: Pin[], picking: boolean, reset: boolean) {
    this.pins = pins;
    this.enabled = !picking;
    if (reset || picking) {
      this.autoRequested = false;
      this.close(false);
    } else if (this.pin && !pins.some((pin) => pin.cluster_token === this.pin?.cluster_token)) {
      this.close(false, true);
    }
    if (this.autoRequested) {
      this.scheduleAutomatic();
    }
  }

  open(pin: Pin, manual = true) {
    if (this.disposed || !this.enabled) {
      return;
    }
    if (this.pin?.cluster_token === pin.cluster_token) {
      this.close();
      return;
    }
    if (manual) {
      this.cancelAutomatic();
    }
    this.close(false, true);
    const positions = this.layout(pin);
    if (!positions || !pin.cluster_token) {
      if (manual && pin.cluster_token) {
        this.openList(pin.cluster_token);
      }
      return;
    }
    this.pin = pin;
    const request = new AbortController();
    this.request = request;
    this.root.hidden = false;
    this.root.setAttribute('aria-busy', 'true');
    this.status.hidden = false;
    void clusterLeaves(pin, request.signal)
      .then((pins) => {
        if (request.signal.aborted || this.request !== request || this.disposed) {
          return;
        }
        this.request = undefined;
        const current = this.layout(pin);
        if (!pins || !current || pins.length !== current.length) {
          this.close(false);
          if (manual) {
            this.openList(pin.cluster_token!);
          }
          return;
        }
        const anchor = this.map.project([pin.lon, pin.lat]);
        this.status.hidden = true;
        this.root.setAttribute('aria-busy', 'false');
        this.leaves = pins.map((leaf, i) =>
          this.createLeaf(leaf, i, { x: current[i].x - anchor.x, y: current[i].y - anchor.y }),
        );
        this.featureState(true);
        this.expanded(mapItemKey(pin));
        this.animate(1);
        this.loadImages();
      })
      .catch(() => {
        if (!request.signal.aborted && !this.disposed) {
          this.close(false);
          if (manual) {
            this.openList(pin.cluster_token!);
          }
        }
      });
  }

  private layout(pin: Pin): ScreenPoint[] | undefined {
    const container = this.map.getContainer();
    const anchor = this.map.project([pin.lon, pin.lat]);
    if (
      anchor.x < 0 ||
      anchor.y < 0 ||
      anchor.x > container.clientWidth ||
      anchor.y > container.clientHeight
    ) {
      return;
    }
    if (pin.bounds && this.map.getZoom() < cameraLimits.maxZoom - 1e-7) {
      const points = [
        [pin.bounds.west, pin.bounds.south],
        [pin.bounds.west, pin.bounds.north],
        [pin.bounds.east, pin.bounds.south],
        [pin.bounds.east, pin.bounds.north],
      ].map(([lon, lat]) => this.map.project([lon, lat]));
      const width = Math.max(...points.map((p) => p.x)) - Math.min(...points.map((p) => p.x));
      const height = Math.max(...points.map((p) => p.y)) - Math.min(...points.map((p) => p.y));
      if (Math.hypot(width, height) > fanSpacing) {
        return;
      }
    }
    const area = {
      left: 36,
      right: container.clientWidth - 36,
      top: 76,
      bottom: container.clientHeight - 46,
    };
    const box = container.getBoundingClientRect();
    const obstacles: ScreenRect[] = [];
    for (const node of container.parentElement?.querySelectorAll(
      '.map-tools, .map-coordinate, .maplibregl-ctrl',
    ) ?? []) {
      const b = node.getBoundingClientRect();
      if (b.width && b.height) {
        obstacles.push({
          left: b.left - box.left,
          top: b.top - box.top,
          right: b.right - box.left,
          bottom: b.bottom - box.top,
        });
      }
    }
    for (const other of this.pins) {
      if (mapItemKey(other) === mapItemKey(pin)) {
        continue;
      }
      const point = this.map.project([other.lon, other.lat]);
      obstacles.push({
        left: point.x - fanMarkerSize / 2,
        right: point.x + fanMarkerSize / 2,
        top: point.y - fanMarkerSize - 10,
        bottom: point.y + 12,
      });
    }
    return fanLayout(pin.count ?? 0, anchor, area, obstacles);
  }

  private createLeaf(pin: MemoryPin, index: number, offset: ScreenPoint): Leaf {
    const button = this.control(pin.title || t('Воспоминание'), '', () => {
      this.close(false);
      this.select({ id: pin.id, owner_id: pin.owner_id });
    });
    button.className = 'memory-fan-leaf';
    button.title = pin.title || t('Воспоминание');
    const number = document.createElement('span');
    number.className = 'memory-fan-number';
    number.textContent = String(index + 1);
    button.append(number);
    let image: HTMLImageElement | undefined;
    if (pin.preview) {
      image = document.createElement('img');
      image.alt = '';
      image.decoding = 'async';
      button.prepend(image);
    }
    const line = document.createElementNS(svgNS, 'line');
    this.lines.append(line);
    this.root.append(button);
    return { pin, button, line, offset, image };
  }

  private loadImages() {
    const pending = this.leaves.filter((leaf) => leaf.image && leaf.pin.preview);
    const current = this.leaves;
    let active = 0;
    const pump = () => {
      if (this.leaves !== current || this.disposed || this.closing) {
        return;
      }
      while (active < 4 && pending.length) {
        const leaf = pending.shift()!;
        const image = leaf.image!;
        active++;
        const finish = () => {
          image.onload = image.onerror = null;
          active--;
          pump();
        };
        image.onload = () => {
          image.classList.add('is-ready');
          finish();
        };
        image.onerror = () => {
          image.hidden = true;
          finish();
        };
        image.src = previewURL(leaf.pin.preview!);
      }
    };
    pump();
  }

  private animate(target: number) {
    if (this.frame !== undefined) {
      cancelAnimationFrame(this.frame);
    }
    this.closing = target === 0;
    const from = this.progress;
    const started = performance.now();
    const tick = (now: number) => {
      const elapsed =
        this.motion.matches || document.hidden ? 1 : Math.min(1, (now - started) / duration);
      const eased = elapsed * elapsed * (3 - 2 * elapsed);
      this.progress = from + (target - from) * eased;
      this.draw();
      if (elapsed < 1) {
        this.frame = requestAnimationFrame(tick);
      } else {
        this.frame = undefined;
        if (target === 0) {
          this.clear();
        }
      }
    };
    tick(started);
  }

  private draw = () => {
    if (!this.pin || !this.leaves.length) {
      return;
    }
    const anchor = this.map.project([this.pin.lon, this.pin.lat]);
    for (const leaf of this.leaves) {
      const origin = this.map.project([leaf.pin.lon, leaf.pin.lat]);
      const x = origin.x + (anchor.x + leaf.offset.x - origin.x) * this.progress;
      const y = origin.y + (anchor.y + leaf.offset.y - origin.y) * this.progress;
      leaf.button.style.transform = `translate3d(${x}px, ${y}px, 0) translate(-50%, -50%)`;
      leaf.button.style.opacity = String(this.progress);
      leaf.button.disabled = this.closing || this.progress < 1;
      leaf.line.setAttribute('x1', String(origin.x));
      leaf.line.setAttribute('y1', String(origin.y));
      leaf.line.setAttribute('x2', String(x));
      leaf.line.setAttribute('y2', String(y));
      leaf.line.style.opacity = String(this.progress * 0.6);
    }
  };

  close(animated = true, keepAutomatic = false) {
    if (!keepAutomatic) {
      this.cancelAutomatic();
    }
    this.request?.abort();
    this.request = undefined;
    if (this.leaves.length && animated && !this.closing) {
      this.animate(0);
    } else if (!animated || !this.leaves.length) {
      this.clear();
    }
  }

  private clear() {
    if (this.frame !== undefined) {
      cancelAnimationFrame(this.frame);
    }
    this.frame = undefined;
    const restoreFocus = this.root.contains(document.activeElement);
    this.featureState(false);
    this.expanded(undefined);
    for (const leaf of this.leaves) {
      if (leaf.image) {
        leaf.image.onload = leaf.image.onerror = null;
        leaf.image.removeAttribute('src');
      }
      leaf.button.remove();
      leaf.line.remove();
    }
    this.leaves = [];
    this.pin = undefined;
    this.progress = 0;
    this.closing = false;
    if (restoreFocus) {
      this.map.getCanvas().focus({ preventScroll: true });
    }
    this.root.hidden = true;
  }

  private featureState(open: boolean) {
    if (this.pin && this.map.getSource('mp-memories')) {
      this.map.setFeatureState(
        { source: 'mp-memories', id: mapItemKey(this.pin) },
        { 'fan-open': open },
      );
    }
  }

  private scheduleAutomatic() {
    if (this.automatic) {
      clearTimeout(this.automatic);
    }
    this.automatic = setTimeout(() => {
      this.automatic = undefined;
      if (
        !this.autoRequested ||
        this.disposed ||
        !this.enabled ||
        this.pin ||
        this.map.isMoving()
      ) {
        return;
      }
      const container = this.map.getContainer();
      const candidates = this.pins
        .filter((pin) => pin.type === 'cluster' && !this.attempted.has(pin.cluster_token ?? ''))
        .sort((a, b) => {
          const distance = (pin: Pin) => {
            const p = this.map.project([pin.lon, pin.lat]);
            return Math.hypot(p.x - container.clientWidth / 2, p.y - container.clientHeight / 2);
          };
          return distance(a) - distance(b);
        });
      const candidate = candidates.find((pin) => this.layout(pin));
      if (candidate) {
        this.attempted.add(candidate.cluster_token!);
        this.open(candidate, false);
      }
    }, 180);
  }

  private cancelAutomatic() {
    this.autoRequested = false;
    this.attempted.clear();
    if (this.automatic) {
      clearTimeout(this.automatic);
    }
    this.automatic = undefined;
  }

  private onMoveStart = () => this.close();
  private onMoveEnd = () => {
    const zoom = this.map.getZoom();
    this.autoRequested = zoom > this.lastZoom + 0.01 && zoom >= cameraLimits.maxZoom - 1e-7;
    this.lastZoom = zoom;
    if (this.autoRequested) {
      this.scheduleAutomatic();
    }
  };
  private onResize = () => {
    this.autoRequested = false;
    this.close(false);
  };
  private onMotion = () => {
    if (this.frame !== undefined && this.motion.matches) {
      this.animate(this.closing ? 0 : 1);
    }
  };
  private onKey = (event: KeyboardEvent) => {
    if (event.key === 'Escape' && this.pin) {
      event.stopPropagation();
      this.close();
    }
  };

  dispose() {
    this.disposed = true;
    if (this.automatic) {
      clearTimeout(this.automatic);
    }
    this.close(false);
    this.map.off('movestart', this.onMoveStart);
    this.map.off('moveend', this.onMoveEnd);
    this.map.off('move', this.draw);
    this.map.off('resize', this.onResize);
    this.map.getContainer().removeEventListener('keydown', this.onKey);
    this.motion.removeEventListener('change', this.onMotion);
    this.root.remove();
  }
}

import { createPortal } from 'react-dom';
import { t } from '../i18n/locale';
import { useCallback, useEffect, useRef, useState } from 'react';
import * as maplibregl from 'maplibre-gl';
import type { StyleSpecification, Map as MapInstance, SymbolLayerSpecification } from 'maplibre-gl';
import workerUrl from 'maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url';
import { Compass, Crosshair, Minus, Plus, RotateCcw, View, SlidersHorizontal } from 'lucide-react';
import type { Location, MapConfig, MapPreferences } from '../api/client';
import type { ResourceRef } from '../api/owner';
import {
  loadView,
  saveView,
  forgetView,
  fitInitialView,
  cameraLimits,
  overviewZoom,
  type CameraView,
} from './camera';
import { clusterLevel } from './clusterViewport';
import { bindTouchGestures } from './touchGestures';
import { planetStyle, fallbackPlaceIcon } from './style';
import { requestPosition } from './geolocation';
import { MemoryMapLayer } from './memoryLayer';
import { SearchPlaceMarker } from './searchMarker';
import { measureSearchFocus } from './searchFocus';
import type { SearchFocus } from './placeResults';
import type { Preview } from '../features/media/preview';
import { MapResourceHealth, classifyMapResourceError, type ResourceIssue } from './resourceHealth';

// Vite must bundle the worker together with its relative shared module (MapLibre v6).
maplibregl.setWorkerUrl(workerUrl);

export interface MapCommand {
  id: number;
  lon: number;
  lat: number;
  zoom?: number;
  label?: string;
  highlight?: boolean;
}
interface PinPosition {
  id: string;
  title: string;
  lon: number;
  lat: number;
  count?: number;
  cluster_token?: string;
  preview?: Preview;
  previews?: Preview[];
  bounds?: { west: number; south: number; east: number; north: number };
}
export type MemoryPin = PinPosition & ResourceRef & { type?: 'pin' };
export type Pin = MemoryPin | (PinPosition & { type: 'cluster'; owner_id?: never });
interface Props {
  config: MapConfig;
  preferences?: MapPreferences;
  cameraKey: string;
  command: MapCommand | null;
  pins: Pin[];
  picking: boolean;
  candidate?: Location | null;
  onCamera?: (camera: SearchFocus) => void;
  onMapMoveStart: () => void;
  pinsScope: string;
  onPick: (location: Location) => void;
  onSelect: (memory: ResourceRef) => void;
  onCluster: (token: string) => void;
  onViewport: (bounds: {
    west: number;
    east: number;
    south: number;
    north: number;
    zoom: number;
  }) => void;
}

const view = (m: MapInstance): CameraView => ({
  center: [m.getCenter().lng, m.getCenter().lat],
  zoom: m.getZoom(),
  bearing: m.getBearing(),
  pitch: m.getPitch(),
});

export function Globe(props: Props) {
  const element = useRef<HTMLDivElement>(null);
  const map = useRef<MapInstance | null>(null);
  const memoryLayer = useRef<MemoryMapLayer | null>(null);
  const searchMarker = useRef<SearchPlaceMarker | null>(null);
  const callbacks = useRef(props);
  callbacks.current = props;
  const lastCommand = useRef(0);
  const history = useRef<CameraView[]>([]);
  const recoveredView = useRef<CameraView | null>(null);
  const originalLabels = useRef(
    new Map<string, NonNullable<SymbolLayerSpecification['layout']>['text-field']>(),
  );
  const [epoch, setEpoch] = useState(0);
  const [contextLost, setContextLost] = useState(false);
  const [ready, setReady] = useState(false);
  const [tilesLoading, setTilesLoading] = useState(true);
  const [error, setError] = useState('');
  const [resourceIssue, setResourceIssue] = useState<ResourceIssue | null>(null);
  const resourceHealth = useRef(new MapResourceHealth());
  const [position, setPosition] = useState('');
  const [locating, setLocating] = useState(false);
  const [toolsExpanded, setToolsExpanded] = useState(false);
  const [canTilt, setCanTilt] = useState(false);
  const cancelPosition = useRef<(() => void) | null>(null);
  const positionMarker = useRef<maplibregl.Marker | null>(null);
  const flightSequence = useRef(0);
  const flight = useRef<{ id: number; target: CameraView } | null>(null);
  const stopLocating = (explain = false) => {
    if (!cancelPosition.current) {
      return;
    }
    cancelPosition.current();
    cancelPosition.current = null;
    setLocating(false);
    if (explain) {
      setError(t('Определение местоположения отменено: вы переместили карту.'));
    }
  };
  const navigate = useCallback(
    (
      m: MapInstance,
      target: Partial<CameraView>,
      duration: number,
      highlight?: { lon: number; lat: number; label?: string },
    ) => {
      // stop() also emits moveend. Invalidate the old destination before it fires.
      flight.current = null;
      searchMarker.current?.clear();
      m.stop();
      const next = {
        id: ++flightSequence.current,
        target: { ...view(m), ...target },
      };
      flight.current = next;
      if (highlight) {
        searchMarker.current?.show(highlight, next.id);
      }
      m.flyTo({ ...next.target, duration, essential: false }, { memoryPlanetFlight: next.id });
    },
    [],
  );

  useEffect(() => {
    if (!element.current) {
      return;
    }
    setReady(false);
    setTilesLoading(true);
    setError('');
    setContextLost(false);
    const health = resourceHealth.current;
    health.clear();
    setResourceIssue(null);
    const abort = new AbortController();
    let disposed = false;
    let resizeObserver: ResizeObserver | undefined;
    let unbindTouchGestures: (() => void) | undefined;
    const initialize = async () => {
      try {
        const response = await fetch(props.config.style_url, {
          signal: abort.signal,
        });
        if (!response.ok) {
          throw new Error('style unavailable');
        }
        const source = (await response.json()) as StyleSpecification;
        if (disposed || !element.current) {
          return;
        }
        const bounds = element.current.getBoundingClientRect();
        const fallback = fitInitialView(bounds.width, bounds.height);
        const initial =
          recoveredView.current ??
          (callbacks.current.preferences?.remember_view === false
            ? fallback
            : loadView(props.cameraKey, fallback));
        // The constructor temporarily uses Mercator and clamps zoom to its
        // equatorial minimum before switching to globe. Restore the accepted
        // latitude-adjusted overview once the actual projection has loaded.
        let restoreGlobeOverview = initial.zoom < cameraLimits.minZoom;
        recoveredView.current = null;
        const instance = new maplibregl.Map({
          container: element.current,
          style: planetStyle(source),
          ...initial,
          attributionControl: { compact: true },
          ...cameraLimits,
          trackResize: false,
          // Let the native handlers anchor a pinch between the fingers. Changing
          // pitch in transformCameraUpdate leaves gesture calculations using a
          // different camera from the rendered one, especially across zooms.
          dragPan: { linearity: 0.2, maxSpeed: 600, deceleration: 3500 },
          canvasContextAttributes: { antialias: true },
        });
        map.current = instance;
        unbindTouchGestures = bindTouchGestures(instance);
        // Search reads this lightweight ref while a gesture/flight is still
        // in progress. Memory groups refresh at scale boundaries and moveend.
        const reportSearchCamera = () => callbacks.current.onCamera?.(measureSearchFocus(instance));
        instance.on('move', reportSearchCamera);
        instance.on('resize', reportSearchCamera);
        searchMarker.current = new SearchPlaceMarker(instance);
        const missing = new Set<string>();
        instance.setMissingStyleImageResolver((id) => {
          if (instance.hasImage(id) || missing.size >= 256) {
            return;
          }
          missing.add(id);
          instance.addImage(id, fallbackPlaceIcon());
        });
        resizeObserver = new ResizeObserver(() => {
          if (!disposed) {
            instance.resize(undefined, false);
          }
        });
        resizeObserver.observe(element.current);
        const interruptNavigation = () => {
          searchMarker.current?.clear();
          restoreGlobeOverview = false;
          const wasFlying = flight.current !== null;
          flight.current = null;
          if (wasFlying) {
            instance.stop();
          }
          stopLocating(true);
        };
        instance.getCanvas().addEventListener('pointerdown', interruptNavigation, {
          passive: true,
          capture: true,
        });
        instance.getCanvas().addEventListener('wheel', interruptNavigation, {
          passive: true,
          capture: true,
        });
        instance.getCanvas().addEventListener('keydown', interruptNavigation, { capture: true });
        instance.on('movestart', (event) => {
          if (event.originalEvent) {
            interruptNavigation();
          }
        });
        instance.on('movestart', () => {
          setTilesLoading(true);
          callbacks.current.onMapMoveStart();
        });
        instance.on('dataloading', () => setTilesLoading(true));
        instance.on('idle', () => {
          setTilesLoading(false);
          setResourceIssue(health.settle());
        });
        instance.on('sourcedata', (event) => setResourceIssue(health.recover(event)));
        instance.on('load', () => {
          if (restoreGlobeOverview) {
            restoreGlobeOverview = false;
            instance.jumpTo(initial);
          }
          originalLabels.current.clear();
          for (const layer of instance.getStyle().layers) {
            if (
              layer.type === 'symbol' &&
              /name/.test(JSON.stringify(layer.layout?.['text-field']))
            ) {
              originalLabels.current.set(layer.id, layer.layout?.['text-field']);
            }
          }
          setReady(true);
          setError('');
          setCanTilt(instance.getZoom() > overviewZoom);
          instance.addSource('mp-memories', {
            type: 'geojson',
            promoteId: 'map_key',
            data: { type: 'FeatureCollection', features: [] },
          });
          const memoryOpacity: import('maplibre-gl').ExpressionSpecification = [
            'case',
            ['boolean', ['feature-state', 'fan-open'], false],
            0,
            ['get', 'opacity'],
          ];
          instance.addLayer({
            id: 'mp-pin-halo',
            type: 'circle',
            source: 'mp-memories',
            paint: {
              'circle-radius': 15,
              'circle-color': '#774eb1',
              'circle-opacity': ['*', 0.13, memoryOpacity],
            },
          });
          instance.addLayer({
            id: 'mp-pins',
            type: 'circle',
            source: 'mp-memories',
            paint: {
              'circle-radius': 7,
              'circle-color': '#9b4cac',
              'circle-stroke-color': '#fffef8',
              'circle-stroke-width': 2.5,
              'circle-opacity': memoryOpacity,
              'circle-stroke-opacity': memoryOpacity,
            },
          });
          instance.addLayer({
            id: 'mp-cluster-count',
            type: 'symbol',
            source: 'mp-memories',
            filter: ['>', ['get', 'count'], 1],
            layout: {
              'text-field': ['to-string', ['get', 'count']],
              'text-font': ['Noto Sans Regular'],
              'text-size': 12,
              'text-allow-overlap': true,
            },
            paint: {
              'text-color': '#ffffff',
              'text-halo-color': '#305b4a',
              'text-halo-width': 2,
              'text-opacity': [
                'case',
                ['boolean', ['feature-state', 'preview-visible'], false],
                0,
                memoryOpacity,
              ],
            },
          });
          instance.addLayer({
            id: 'mp-memory-titles',
            type: 'symbol',
            source: 'mp-memories',
            minzoom: 7,
            filter: ['==', ['get', 'count'], 1],
            layout: {
              'text-field': ['get', 'title'],
              'text-font': ['Noto Sans Regular'],
              'text-size': 13,
              'text-anchor': 'top',
              'text-offset': [0, 1.1],
              'text-max-width': 12,
            },
            paint: {
              'text-color': '#42295f',
              'text-halo-color': '#ffffff',
              'text-halo-width': 2,
              'text-opacity': memoryOpacity,
            },
          });
          updateViewport();
        });
        let reportedLevel: number | undefined;
        const updateViewport = () => {
          reportedLevel = clusterLevel(instance.getZoom(), reportedLevel);
          reportSearchCamera();
          const bounds = instance.getBounds();
          const normalize = (lon: number) => ((((lon + 180) % 360) + 360) % 360) - 180;
          const width = bounds.getEast() - bounds.getWest();
          callbacks.current.onViewport({
            west: width >= 360 ? -180 : normalize(bounds.getWest()),
            east: width >= 360 ? 180 : normalize(bounds.getEast()),
            south: Math.max(-90, bounds.getSouth()),
            north: Math.min(90, bounds.getNorth()),
            zoom: instance.getZoom(),
          });
        };
        // A long pinch/flight must not carry a world-sized cluster into a city.
        // Refresh only at a level boundary, retaining hysteresis on reversals.
        instance.on('zoom', () => {
          const next = clusterLevel(instance.getZoom(), reportedLevel);
          if (readyForViewport && next !== reportedLevel) {
            updateViewport();
          }
        });
        let readyForViewport = false;
        instance.on('load', () => {
          readyForViewport = true;
        });
        instance.on('moveend', (event) => {
          const destination = flight.current;
          if (
            destination &&
            'memoryPlanetFlight' in event &&
            event.memoryPlanetFlight === destination.id
          ) {
            flight.current = null;
            // flyTo caches its screen offset; resizing during an animation can
            // leave the final center displaced. Snap only an uninterrupted flight.
            const center = instance.getCenter();
            if (
              Math.abs(center.lng - destination.target.center[0]) > 1e-7 ||
              Math.abs(center.lat - destination.target.center[1]) > 1e-7
            ) {
              instance.jumpTo(destination.target, {
                memoryPlanetFlight: destination.id,
              });
              return;
            }
          }
          if (callbacks.current.preferences?.remember_view !== false) {
            saveView(callbacks.current.cameraKey, view(instance));
          }
          setCanTilt(instance.getZoom() > overviewZoom);
          const center = instance.getCenter();
          setPosition(
            instance.getZoom() < 5
              ? ''
              : `${Math.abs(center.lat).toFixed(3)}° ${center.lat >= 0 ? 'N' : 'S'}  ·  ${Math.abs(center.lng).toFixed(3)}° ${center.lng >= 0 ? 'E' : 'W'}`,
          );
          updateViewport();
        });
        instance.on('click', (event) => {
          // Give small visual pins a finger-sized hit area, resolving overlap
          // by the nearest actual location rather than the paint order.
          const targets = instance.getLayer('mp-pins')
            ? instance
                .queryRenderedFeatures(
                  [
                    [event.point.x - 16, event.point.y - 16],
                    [event.point.x + 16, event.point.y + 16],
                  ],
                  { layers: ['mp-pins', 'mp-memory-titles'] },
                )
                .filter(
                  (feature) =>
                    feature.properties?.interactive !== false &&
                    feature.properties?.opacity > 0.1 &&
                    feature.state?.['fan-open'] !== true,
                )
                .sort((a, b) => {
                  const distance = (feature: typeof a) => {
                    if (feature.geometry.type !== 'Point') {
                      return Infinity;
                    }
                    const p = instance.project(feature.geometry.coordinates as [number, number]);
                    return Math.hypot(p.x - event.point.x, p.y - event.point.y);
                  };
                  return distance(a) - distance(b);
                })
            : [];
          if (!callbacks.current.picking && targets[0]?.properties?.count > 1) {
            memoryLayer.current?.openCluster(String(targets[0].properties.cluster_token));
            return;
          }
          memoryLayer.current?.closeFan();
          const properties = targets[0]?.properties;
          if (
            !callbacks.current.picking &&
            typeof properties?.id === 'string' &&
            typeof properties.owner_id === 'string' &&
            properties.id &&
            properties.owner_id
          ) {
            callbacks.current.onSelect({ id: properties.id, owner_id: properties.owner_id });
            return;
          }
          if (callbacks.current.picking) {
            const poi = instance
              .queryRenderedFeatures(event.point)
              .find((feature) => feature.properties?.name && feature.layer.type === 'symbol');
            callbacks.current.onPick({
              lon: event.lngLat.lng,
              lat: event.lngLat.lat,
              source: 'MANUAL',
              place_label: poi?.properties?.name ? String(poi.properties.name) : undefined,
            });
          }
        });
        instance.on('error', (event) => {
          const issue = classifyMapResourceError(event);
          if (!issue) {
            return;
          }
          console.warn('Memory Planet map error', {
            kind: issue.kind,
            error: event.error,
          });
          setResourceIssue(health.fail(event));
        });
        instance.getCanvas().addEventListener('webglcontextlost', () => {
          // remove() intentionally loses the old context. Its asynchronous DOM
          // event must not mark the replacement map as broken after Retry.
          if (disposed || map.current !== instance) {
            return;
          }
          recoveredView.current = view(instance);
          setContextLost(true);
          setError(
            t(
              'Карта приостановлена: графический контекст потерян. Можно восстановить её, сохранив ракурс и открытый черновик.',
            ),
          );
        });
        instance.getCanvas().addEventListener('webglcontextrestored', () => {
          if (disposed || map.current !== instance) {
            return;
          }
          setContextLost(false);
          setError('');
        });
      } catch (failure) {
        if (!disposed) {
          setResourceIssue(health.fail({ error: failure, resourceType: 'style' }));
        }
      }
    };
    void initialize();
    return () => {
      disposed = true;
      flight.current = null;
      abort.abort();
      resizeObserver?.disconnect();
      unbindTouchGestures?.();
      cancelPosition.current?.();
      cancelPosition.current = null;
      positionMarker.current?.remove();
      positionMarker.current = null;
      searchMarker.current?.dispose();
      searchMarker.current = null;
      map.current?.remove();
      map.current = null;
      health.clear();
      setReady(false);
      setLocating(false);
    };
    // The map is independent of selection, panels, polling and camera commands.
  }, [props.config.style_url, props.cameraKey, epoch]);

  useEffect(() => {
    if (props.preferences?.remember_view === false) {
      forgetView(props.cameraKey);
    }
    const m = map.current;
    if (!ready || !m) {
      return;
    }
    if (m.getLayer('mp-buildings-3d')) {
      m.setLayoutProperty(
        'mp-buildings-3d',
        'visibility',
        props.preferences?.simplified ? 'none' : 'visible',
      );
    }
    const language = props.preferences?.labels ?? 'local';
    for (const [id, original] of originalLabels.current) {
      if (!m.getLayer(id)) {
        continue;
      }
      m.setLayoutProperty(
        id,
        'text-field',
        language === 'local'
          ? original
          : ['coalesce', ['get', 'name:' + language], ['get', 'name'], ''],
      );
    }
  }, [ready, props.preferences, props.cameraKey]);

  useEffect(() => {
    const m = map.current;
    const c = props.command;
    if (!ready || !m || !c || c.id === lastCommand.current) {
      return;
    }
    lastCommand.current = c.id;
    stopLocating();
    history.current.push(view(m));
    if (history.current.length > 20) {
      history.current.shift();
    }
    navigate(
      m,
      {
        center: [c.lon, c.lat],
        zoom: c.zoom ?? 15.5,
        pitch: (c.zoom ?? 15.5) > 12 ? 52 : 0,
      },
      1400,
      c.highlight ? c : undefined,
    );
  }, [props.command, ready, navigate]);

  useEffect(() => {
    const instance = map.current;
    if (!ready || !instance) {
      return;
    }
    const layer = new MemoryMapLayer(
      instance,
      (id) => callbacks.current.onSelect(id),
      (token) => callbacks.current.onCluster(token),
      () => setError(t('Не удалось обновить метки на карте. Попробуйте переместить карту.')),
    );
    memoryLayer.current = layer;
    return () => {
      layer.dispose();
      memoryLayer.current = null;
    };
  }, [ready]);

  useEffect(() => {
    memoryLayer.current?.update(props.pins, props.picking, props.pinsScope);
  }, [props.pins, props.picking, props.pinsScope, ready]);

  useEffect(() => {
    const m = map.current;
    if (!ready || !m) {
      return;
    }
    m.getCanvas().style.cursor = props.picking ? 'crosshair' : '';
    // Quick repeated taps reposition a candidate, rather than triggering zoom.
    if (props.picking) {
      searchMarker.current?.clear();
      m.doubleClickZoom.disable();
    } else {
      m.doubleClickZoom.enable();
    }
    const selectCenter = (event: KeyboardEvent) => {
      if (!props.picking || event.key !== 'Enter') {
        return;
      }
      event.preventDefault();
      const center = m.getCenter();
      callbacks.current.onPick({
        lon: center.lng,
        lat: center.lat,
        source: 'MANUAL',
      });
    };
    m.getCanvas().addEventListener('keydown', selectCenter);
    return () => m.getCanvas().removeEventListener('keydown', selectCenter);
  }, [props.picking, ready]);

  useEffect(() => {
    const m = map.current;
    const point = props.candidate;
    if (!ready || !m || !point) {
      return;
    }
    const element = document.createElement('div');
    element.className = 'candidate-marker';
    element.setAttribute('role', 'img');
    element.setAttribute('aria-label', t('Выбранное место'));
    const marker = new maplibregl.Marker({ element, anchor: 'bottom' })
      .setLngLat([point.lon, point.lat])
      .addTo(m);
    return () => {
      marker.remove();
    };
  }, [ready, props.candidate]);

  const control = (action: (m: MapInstance) => void) => {
    const m = map.current;
    if (m) {
      searchMarker.current?.clear();
      flight.current = null;
      stopLocating();
      action(m);
    }
  };
  const locate = () => {
    if (!navigator.geolocation) {
      setError(t('Этот браузер не поддерживает геолокацию. Найдите место поиском.'));
      return;
    }
    if (!window.isSecureContext) {
      setError(t('Для геолокации откройте приложение по HTTPS или localhost.'));
      return;
    }
    const m = map.current;
    if (!m || !ready || cancelPosition.current) {
      return;
    }
    searchMarker.current?.clear();
    flight.current = null;
    m.stop();
    setError('');
    setLocating(true);
    setToolsExpanded(false);
    cancelPosition.current = requestPosition(
      navigator.geolocation,
      (result) => {
        cancelPosition.current = null;
        setLocating(false);
        if (map.current !== m) {
          return;
        }
        history.current.push(view(m));
        if (history.current.length > 20) {
          history.current.shift();
        }
        positionMarker.current?.remove();
        const marker = document.createElement('div');
        marker.className = 'location-marker';
        marker.setAttribute('role', 'img');
        marker.setAttribute('aria-label', t('Ваше местоположение'));
        marker.title = t('Точность: ±') + Math.round(result.coords.accuracy) + t(' м');
        positionMarker.current = new maplibregl.Marker({ element: marker })
          .setLngLat([result.coords.longitude, result.coords.latitude])
          .addTo(m);
        navigate(
          m,
          {
            center: [result.coords.longitude, result.coords.latitude],
            zoom: 15,
            pitch: 50,
          },
          1000,
        );
      },
      (reason) => {
        cancelPosition.current = null;
        setLocating(false);
        if (map.current !== m) {
          return;
        }
        setError(
          reason === 'permission_denied'
            ? t(
                'Доступ к местоположению запрещён. Разрешите его в настройках браузера и устройства.',
              )
            : reason === 'timeout'
              ? t(
                  'Время ожидания местоположения истекло. Повторите попытку или найдите место поиском.',
                )
              : t(
                  'Браузер не смог определить координаты. Проверьте геолокацию устройства или найдите место поиском.',
                ),
        );
      },
    );
  };

  const notice = error || (resourceIssue ? t(resourceIssue.message) : '');
  const retryMap = () => {
    if (map.current) {
      recoveredView.current = view(map.current);
    }
    setEpoch((value) => value + 1);
  };
  const dismissNotice = () => {
    // A GPS/context message can temporarily cover a resource failure. Closing
    // the visible message must not acknowledge an unseen failure underneath.
    if (error) {
      setError('');
    } else {
      setResourceIssue(null);
      resourceHealth.current.clear();
    }
  };
  return (
    <div className={'globe-stage' + (props.picking ? ' picking' : '')}>
      <div
        className="map-canvas"
        ref={element}
        role="region"
        aria-label={t('Трёхмерная карта мира')}
        aria-busy={!ready || tilesLoading}
      />
      {!ready && !notice && (
        <div className="map-loading">
          <span className="orbit-loader" />
          {t('Загружаем вашу планету')}
        </div>
      )}
      {notice &&
        createPortal(
          <div className="map-notice" role="status">
            <span className="map-notice-message">{notice}</span>
            {(contextLost || !ready || (!error && resourceIssue)) && (
              <button className="text-button" onClick={retryMap}>
                {t('Восстановить карту')}
              </button>
            )}
            <button
              className="map-notice-close"
              aria-label={t('Закрыть уведомление карты')}
              onClick={dismissNotice}
            >
              ×
            </button>
          </div>,
          document.body,
        )}
      <div
        className={'map-tools' + (toolsExpanded ? ' is-expanded' : '')}
        aria-label={t('Управление картой')}
      >
        <div className="map-extra-tools" id="map-extra-tools">
          <button
            disabled={!ready}
            title={t('Приблизить')}
            aria-label={t('Приблизить карту')}
            onClick={() => control((m) => m.zoomIn())}
          >
            <Plus size={19} />
          </button>
          <button
            disabled={!ready}
            title={t('Отдалить')}
            aria-label={t('Отдалить карту')}
            onClick={() => control((m) => m.zoomOut())}
          >
            <Minus size={19} />
          </button>
          <span />
          <button
            disabled={!ready}
            title={t('Север сверху')}
            aria-label={t('Повернуть на север')}
            onClick={() => control((m) => m.resetNorth())}
          >
            <Compass size={19} />
          </button>
          <button
            disabled={!ready || !canTilt}
            title={canTilt ? t('Объёмный вид') : t('Приблизьте карту, чтобы включить наклон')}
            aria-label={t('Переключить наклон карты')}
            onClick={() =>
              control((m) => m.easeTo({ pitch: m.getPitch() > 0 ? 0 : 55, duration: 500 }))
            }
          >
            <View size={19} />
          </button>
          <button
            disabled={!ready}
            title={t('Назад к предыдущему виду')}
            aria-label={t('Вернуться к предыдущему виду карты')}
            onClick={() =>
              control((m) => {
                const previous = history.current.pop();
                if (previous) {
                  navigate(m, previous, 900);
                }
              })
            }
          >
            <RotateCcw size={18} />
          </button>
        </div>
        <button
          title={t('Моё местоположение')}
          aria-label={t('Перейти к моему местоположению')}
          className={locating ? 'busy' : ''}
          disabled={!ready || locating}
          onClick={locate}
        >
          <Crosshair size={19} />
        </button>
        <button
          className="map-tools-toggle"
          title={t('Настроить карту')}
          aria-label={t('Настроить карту')}
          aria-expanded={toolsExpanded}
          aria-controls="map-extra-tools"
          onClick={() => setToolsExpanded((value) => !value)}
        >
          <SlidersHorizontal size={19} />
        </button>
      </div>
      {locating && (
        <div className="location-progress" role="status">
          {t('Определяем местоположение…')}
          <button onClick={() => stopLocating()}>{t('Отмена')}</button>
        </div>
      )}
      <div className="map-coordinate">
        <span className="live-dot" />
        {position || t('Земля · вся ваша история')}
      </div>
      <div className="map-hint">{t('Вращайте планету · приблизьте любимое место')}</div>
    </div>
  );
}

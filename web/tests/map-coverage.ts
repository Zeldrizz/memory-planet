// Acceptance harness: the production style adapter and pinned renderer, live
// public data. No authentication, private pins or application fixtures are sent.
import * as maplibre from 'maplibre-gl';
import workerUrl from 'maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url';
import 'maplibre-gl/dist/maplibre-gl.css';
import { planetStyle } from '../src/map/style';

maplibre.setWorkerUrl(workerUrl);
const style = await (await fetch('https://tiles.openfreemap.org/styles/liberty')).json();
const map = new maplibre.Map({
  container: 'map',
  style: planetStyle(style),
  center: [126.978, 37.5665],
  zoom: 2,
  pitch: 0,
  canvasContextAttributes: { preserveDrawingBuffer: true },
  attributionControl: { compact: false },
});
const errors: string[] = [];
map.on('error', (event) => errors.push(String(event.error?.message).slice(0, 150)));
await new Promise<void>((resolve) => map.once('load', () => resolve()));
Object.assign(window, {
  mapAcceptance: {
    async scene(lon: number, lat: number, zoom: number) {
      errors.length = 0;
      map.jumpTo({ center: [lon, lat], zoom, pitch: zoom > 12 ? 52 : 0, bearing: -15 });
      await new Promise<void>((resolve) => {
        const timeout = setTimeout(resolve, 15000);
        map.once('idle', () => {
          clearTimeout(timeout);
          resolve();
        });
      });
      // Extrusion hit-testing under globe projection does not enumerate every
      // visible building. Inspect loaded source polygons as a separate measure.
      await new Promise<void>((resolve) =>
        requestAnimationFrame(() => requestAnimationFrame(() => resolve())),
      );
      const renderedBuildings = map.queryRenderedFeatures({ layers: ['mp-buildings-3d'] });
      const source = Object.entries(map.getStyle().sources).find(
        ([, spec]) => spec.type === 'vector',
      )?.[0];
      const bounds = map.getBounds();
      const unique = new Map<string, maplibre.MapGeoJSONFeature>();
      if (source && zoom > 12)
        for (const feature of map.querySourceFeatures(source, { sourceLayer: 'building' })) {
          const coordinates =
            feature.geometry.type === 'Polygon'
              ? feature.geometry.coordinates.flat()
              : feature.geometry.type === 'MultiPolygon'
                ? feature.geometry.coordinates.flat(2)
                : [];
          if (!coordinates.some(([lon, lat]) => bounds.contains([lon, lat]))) continue;
          unique.set(JSON.stringify(feature.geometry), feature);
        }
      const buildings = [...unique.values()];
      const symbols = map
        .queryRenderedFeatures()
        .filter((f) => f.layer.type === 'symbol' && f.properties?.name);
      const names = Array.from(new Set(symbols.map((f) => String(f.properties.name)))).slice(0, 20);
      const heights = buildings
        .map((f) => f.properties.render_height)
        .filter((v) => typeof v === 'number');
      return {
        center: [lon, lat],
        zoom,
        projection: map.getProjection(),
        buildings: buildings.length,
        extrusionHitTestCount: renderedBuildings.length,
        renderHeightPresent: heights.length,
        heightRange: heights.length ? [Math.min(...heights), Math.max(...heights)] : null,
        namedSymbols: symbols.length,
        names,
        rasterSources: Object.values(map.getStyle().sources).filter((s) => s.type === 'raster')
          .length,
        errors: [...errors],
        styleVersion: style.version,
        sources: map.getStyle().sources,
      };
    },
  },
});

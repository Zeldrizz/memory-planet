import type { StyleSpecification, LayerSpecification } from 'maplibre-gl';

// OpenMapTiles adapter: data and attribution remain provider-owned; the visual style is ours.
export function planetStyle(source: StyleSpecification): StyleSpecification {
  const style = structuredClone(source);
  for (const [name, value] of Object.entries(style.sources)) {
    if (value.type === 'raster' || value.type === 'raster-dem') {
      delete style.sources[name];
    }
  }
  style.name = 'Memory Planet / Bright Earth';
  style.projection = { type: 'globe' };
  style.sky = {
    'sky-color': '#182b45',
    'horizon-color': '#8fcce9',
    'fog-color': '#e9f4fc',
    'sky-horizon-blend': 0.3,
    'horizon-fog-blend': 0.6,
    'fog-ground-blend': 0.8,
  };
  const layers: LayerSpecification[] = [];
  for (const layer of style.layers) {
    if (layer.type === 'raster' || layer.type === 'fill-extrusion') {
      continue;
    }
    // POI names remain searchable/readable; dense decorative diamonds are not
    // memories and must not look like another layer of memory clusters.
    if (layer.type === 'symbol' && layer['source-layer'] === 'poi') {
      if (!layer.layout?.['text-field']) {
        continue;
      }
      delete layer.layout['icon-image'];
    }
    if (layer.type === 'background') {
      layer.paint = { ...layer.paint, 'background-color': '#f0f2ed' };
    }
    if (layer.type === 'fill') {
      const name = layer.id.toLowerCase();
      const color = /water/.test(name)
        ? '#47b1e2'
        : /park|wood|forest|grass|green/.test(name)
          ? '#b8dfa0'
          : /building/.test(name)
            ? '#e1e1e7'
            : /sand|beach/.test(name)
              ? '#fff0c9'
              : '#f0f2ed';
      layer.paint = { ...layer.paint, 'fill-color': color };
    }
    if (layer.type === 'line') {
      const name = layer.id.toLowerCase();
      if (/road|highway|motorway|street|transport/.test(name)) {
        layer.paint = {
          ...layer.paint,
          'line-color': /casing/.test(name) ? '#c7cbdc' : '#ffffff',
        };
      }
      if (/boundar/.test(name)) {
        layer.paint = {
          ...layer.paint,
          'line-color': '#798d8b',
          'line-opacity': 0.45,
        };
      }
    }
    if (layer.type === 'symbol' && layer.layout?.['text-field']) {
      layer.paint = {
        ...layer.paint,
        'text-color': '#3c5365',
        'text-halo-color': '#ffffff',
        'text-halo-width': 1.1,
      };
    }
    layers.push(layer);
  }
  const buildingSource = Object.entries(style.sources).find(
    ([, value]) => value.type === 'vector',
  )?.[0];
  if (buildingSource) {
    const buildings: LayerSpecification = {
      id: 'mp-buildings-3d',
      type: 'fill-extrusion',
      source: buildingSource,
      'source-layer': 'building',
      minzoom: 13,
      filter: ['!=', ['get', 'hide_3d'], true],
      paint: {
        'fill-extrusion-color': '#f8f8fa',
        'fill-extrusion-height': [
          'max',
          0,
          ['min', 1000, ['to-number', ['get', 'render_height'], 8]],
        ],
        'fill-extrusion-base': [
          'max',
          0,
          [
            'min',
            ['to-number', ['get', 'render_height'], 8],
            ['to-number', ['get', 'render_min_height'], 0],
          ],
        ],
        'fill-extrusion-opacity': 0.94,
      },
    };
    const firstLabel = layers.findIndex((layer) => layer.type === 'symbol');
    layers.splice(firstLabel < 0 ? layers.length : firstLabel, 0, buildings);
  }
  for (const layer of layers) {
    if ('filter' in layer && layer.filter) {
      layer.filter = safeFilter(layer.filter) as typeof layer.filter;
    }
  }
  style.layers = layers;
  style.light = {
    anchor: 'viewport',
    color: '#fffafa',
    intensity: 0.38,
    position: [1.5, 210, 45],
  };
  return style;
}

// Liberty uses a numeric comparison for a tile property which can be absent.
// Six is the largest supported road shield; absent/non-numeric lengths match none.
export function safeFilter(value: unknown): unknown {
  if (!Array.isArray(value)) {
    return value;
  }
  if (value[0] === 'get' && value[1] === 'ref_length') {
    return ['to-number', value, 99];
  }
  return value.map(safeFilter);
}

// Missing provider sprites must not become invented green markers. A transparent
// placeholder preserves the label without presenting meaningless icon geometry.
export function fallbackPlaceIcon() {
  return { width: 1, height: 1, data: new Uint8Array(4) };
}

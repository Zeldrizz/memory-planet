import { expect, test } from 'vitest';
import { cityFocus, photonPlaces, rankedPlaces, type Place } from './placeResults';

const focus = { lon: 69.28, lat: 41.31, zoom: 12 };
const place = (patch: Partial<Place> = {}): Place => ({
  id: 'photon:N:1',
  name: 'Bon',
  detail: 'Кафе · Ташкент',
  lon: 69.28,
  lat: 41.31,
  source: 'PHOTON',
  kind: 'place',
  zoom: 16,
  ...patch,
});
const feature = (properties: Record<string, unknown>, coordinates: unknown = [69.28, 41.31]) => ({
  geometry: { type: 'Point', coordinates },
  properties,
});

test('a local cafe wins over a namesake city, while an exact distant city beats a partial local match', () => {
  const cafe = place();
  const namesake = place({ id: 'geonames:1', source: 'GEONAMES', kind: 'city', lon: 7, lat: 50 });
  expect(rankedPlaces([namesake, cafe], 'Bon', focus)[0]).toEqual(cafe);
  const city = place({ id: 'geonames:2', name: 'Nairobi', kind: 'city', lon: 36.817, lat: -1.289 });
  const local = place({ name: 'Nairobi Coffee' });
  expect(rankedPlaces([local, city], 'Nairobi', focus)[0]).toEqual(city);
});

test('a better name match beats a partial city name on world overview', () => {
  const cafe = place({ lon: 36.81, lat: -1.28 });
  const city = place({
    id: 'geonames:1',
    name: 'Bonn',
    kind: 'city',
    source: 'GEONAMES',
    lon: 7,
    lat: 50,
  });
  expect(rankedPlaces([cafe, city], 'Bon')).toEqual([cafe, city]);
});

test('the same OSM object is deduplicated, but neighboring branches with the same name remain', () => {
  const first = place();
  const second = place({ id: 'photon:N:2', lon: 69.2802 });
  expect(rankedPlaces([first, second, { ...first }], 'Bon', focus)).toEqual([first, second]);
});

test('only matching cities are deduplicated across GeoNames and Photon', () => {
  const city = place({ kind: 'city' });
  const duplicate = place({ id: 'geonames:1', source: 'GEONAMES', kind: 'city', lon: 69.281 });
  const cafe = place({ id: 'photon:N:3', kind: 'place' });
  expect(rankedPlaces([city, duplicate, cafe], 'Bon', focus)).toEqual([cafe, city]);
});

test('a city in a longer query remains relevant, and nearby matches across the dateline are close', () => {
  const cafe = place({ lon: -179.99, lat: 0 });
  const far = place({ id: 'photon:N:2', lon: 170, lat: 0 });
  expect(rankedPlaces([far, cafe], 'Bon Ташкент', { lon: 179.99, lat: 0, zoom: 12 })[0]).toEqual(
    cafe,
  );
});

test('world overview does not bias the search and wrapped longitudes stay valid', () => {
  expect(cityFocus({ ...focus, zoom: 2 })).toBeUndefined();
  expect(cityFocus({ ...focus, lon: Number.NaN })).toBeUndefined();
  expect(cityFocus({ ...focus, lat: 91 })).toBeUndefined();
  expect(cityFocus({ lon: 181, lat: 0, zoom: 19 })).toEqual({ lon: -179, lat: 0, zoom: 16 });
});

test('POIs reported as house features remain cafes and show their address without raw OSM tags', () => {
  const [cafe] = photonPlaces({
    features: [
      feature({
        name: 'Bon',
        osm_type: 'N',
        osm_id: 42,
        osm_key: 'amenity',
        osm_value: 'cafe',
        type: 'house',
        street: 'Навои',
        housenumber: '15',
        city: 'Ташкент',
        country: 'Узбекистан',
      }),
    ],
  });
  expect(cafe).toMatchObject({
    id: 'photon:N:42',
    kind: 'place',
    zoom: 16,
    detail: 'Кафе · Навои 15, Ташкент, Узбекистан',
  });
});

test('malformed and non-point features are ignored without losing valid results', () => {
  const valid = feature({ name: 'Bon' });
  const items = photonPlaces({
    features: [
      null,
      {},
      feature({ name: 'Bad' }, ['69', 41]),
      feature({ name: 'Bad' }, [181, 41]),
      feature({ name: 'Bad' }, [69, Number.NaN]),
      feature({ name: {} }),
      { ...valid, geometry: { type: 'LineString', coordinates: [69, 41] } },
      valid,
    ],
  });
  expect(items).toHaveLength(1);
  expect(items[0].name).toBe('Bon');
  expect(() => photonPlaces({ features: null })).toThrow('invalid place response');
});

test('cities, countries and addresses get useful zoom levels and stable IDs', () => {
  const items = photonPlaces({
    features: [
      feature({ name: 'Kenya', type: 'country', osm_type: 'R', osm_id: '192798' }),
      feature({ name: 'Nairobi', type: 'city', osm_type: 'N', osm_id: 123 }),
      feature({ street: 'Навои', housenumber: '15', type: 'house' }),
    ],
  });
  expect(items.map((item) => item.zoom)).toEqual([4, 11, 17]);
  expect(items[0].id).toBe('photon:R:192798');
  expect(items[2].detail).toContain('Навои 15');
});

test('a named cafe is preferred to a generic nearby polygon describing the same site', () => {
  const generic = place({ id: 'photon:W:1', kind: 'other', detail: 'Место · Ташкент' });
  const cafe = place({ lon: 69.2801 });
  expect(rankedPlaces([generic, cafe], 'Bon', focus)[0]).toEqual(cafe);
});

test('Latin fallback matches compete with native names on equal terms, and city aliases collapse', () => {
  const cafe = place();
  const far = place({ id: 'photon:N:2', name: 'Бон', lon: 40, lat: 55 });
  expect(rankedPlaces([far, cafe], ['Бон', 'Bon'], focus)[0]).toEqual(cafe);
  const native = place({ id: 'geonames:1', source: 'GEONAMES', kind: 'city', name: 'Ташкент' });
  const latin = place({ id: 'photon:N:3', kind: 'city', name: 'Tashkent' });
  expect(rankedPlaces([native, latin], ['Ташкент', 'Tashkent'], focus)).toHaveLength(1);
});

test('a city wins over a namesake district on world overview across both scripts', () => {
  const district = place({ id: 'photon:N:1', kind: 'region', name: 'Ташкент', lon: 40, lat: 55 });
  const city = place({ id: 'geonames:1', kind: 'city', name: 'Tashkent' });
  expect(rankedPlaces([district, city], ['Ташкент', 'Tashkent'])[0]).toEqual(city);
});

test('city and regional views below zoom seven keep context using their actual ground span', () => {
  const wide = { ...focus, zoom: 6.8, spanKm: 700 };
  expect(cityFocus(wide)).toMatchObject({ lat: wide.lat, zoom: wide.zoom, spanKm: wide.spanKm });
  expect(cityFocus(wide)?.lon).toBeCloseTo(wide.lon, 10);
  expect(cityFocus({ ...focus, zoom: 4, spanKm: 250 })).toBeDefined();
  expect(cityFocus({ ...focus, zoom: 12, spanKm: 12000 })).toBeUndefined();
  expect(cityFocus({ ...focus, spanKm: Number.NaN })).toBeUndefined();
  expect(cityFocus({ ...focus, spanKm: 0 })).toBeUndefined();
});

test('a visible cafe outside the central neighborhood still beats a namesake on another continent', () => {
  const wide = { ...focus, zoom: 6.8, spanKm: 700 };
  const cafe = place({ lon: 70.28 });
  const city = place({ id: 'geonames:1', kind: 'city', source: 'GEONAMES', lon: 7, lat: 50 });
  expect(rankedPlaces([city, cafe], 'Bon', wide)[0]).toEqual(cafe);
  const distant = place({ id: 'geonames:2', name: 'Nairobi', kind: 'city', lon: 36.8, lat: -1.3 });
  const nearby = place({ name: 'Nairobi Coffee' });
  expect(rankedPlaces([nearby, distant], 'Nairobi', wide)[0]).toEqual(distant);
});

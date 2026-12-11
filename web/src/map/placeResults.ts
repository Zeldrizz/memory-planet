import { t } from '../i18n/locale';
import { latinVariant } from './searchQuery';

export interface SearchFocus {
  lon: number;
  lat: number;
  zoom: number;
  spanKm?: number;
}

export interface Place {
  id: string;
  name: string;
  detail: string;
  lon: number;
  lat: number;
  source: 'GEONAMES' | 'PHOTON';
  kind: 'city' | 'street' | 'address' | 'place' | 'region' | 'other';
  zoom: number;
}

const object = (value: unknown): Record<string, unknown> | undefined =>
  value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
const text = (value: unknown): string => (typeof value === 'string' ? value.trim() : '');
const normalized = (value: string): string =>
  value
    .normalize('NFKD')
    .toLowerCase()
    .replace(/\p{M}/gu, '')
    .replace(/[^\p{L}\p{N}]+/gu, ' ')
    .trim();

// Use the visible ground scale rather than an arbitrary zoom threshold.
// A continent/world overview stays global. Regional views provide a soft
// preference, never a bounding-box restriction on distant cities.
export function cityFocus(focus?: SearchFocus): SearchFocus | undefined {
  if (
    !focus ||
    ![focus.lon, focus.lat, focus.zoom].every(Number.isFinite) ||
    Math.abs(focus.lat) > 90
  ) {
    return undefined;
  }
  // Older callers without a measured viewport get a conservative estimate
  // for a 1024px-wide map. The renderer supplies an actual ground span.
  const span = focus.spanKm ?? (40075 * 2) / 2 ** focus.zoom;
  if (!Number.isFinite(span) || span <= 0 || span > 5000) {
    return undefined;
  }
  return {
    ...focus,
    lon: ((((focus.lon + 180) % 360) + 360) % 360) - 180,
    lat: focus.lat,
    zoom: Math.min(16, focus.zoom),
  };
}

function classification(
  properties: Record<string, unknown>,
): Pick<Place, 'kind' | 'zoom'> & { label: string } {
  const key = text(properties.osm_key);
  const value = text(properties.osm_value);
  const labels: Record<string, string> = {
    'amenity:cafe': t('Кафе'),
    'amenity:restaurant': t('Ресторан'),
    'amenity:fast_food': t('Быстрое питание'),
    'amenity:bar': t('Бар'),
    'amenity:pub': t('Паб'),
    'amenity:cinema': t('Кинотеатр'),
    'amenity:theatre': t('Театр'),
    'amenity:pharmacy': t('Аптека'),
    'amenity:hospital': t('Больница'),
    'amenity:school': t('Школа'),
    'amenity:university': t('Университет'),
    'amenity:library': t('Библиотека'),
    'amenity:bank': t('Банк'),
    'amenity:fuel': t('Заправка'),
    'leisure:park': t('Парк'),
    'leisure:garden': t('Сад'),
    'leisure:playground': t('Детская площадка'),
    'leisure:sports_centre': t('Спортивный центр'),
    'tourism:museum': t('Музей'),
    'tourism:hotel': t('Отель'),
    'tourism:attraction': t('Достопримечательность'),
    'tourism:viewpoint': t('Смотровая площадка'),
    'tourism:zoo': t('Зоопарк'),
  };
  const label = labels[key + ':' + value];
  if (label || ['amenity', 'leisure', 'tourism', 'shop'].includes(key)) {
    return {
      kind: 'place',
      label: label ?? (key === 'shop' ? t('Магазин') : t('Место')),
      zoom: 16,
    };
  }
  switch (properties.type) {
    case 'country':
      return { kind: 'region', label: t('Страна'), zoom: 4 };
    case 'state':
    case 'county':
      return { kind: 'region', label: t('Регион'), zoom: 8 };
    case 'city':
      return { kind: 'city', label: t('Город'), zoom: 11 };
    case 'district':
    case 'locality':
      return { kind: 'region', label: t('Район'), zoom: 13 };
    case 'street':
      return { kind: 'street', label: t('Улица'), zoom: 15 };
    case 'house':
      return { kind: 'address', label: t('Адрес'), zoom: 17 };
    default:
      return { kind: 'other', label: t('Место'), zoom: 15 };
  }
}

export function photonPlaces(response: unknown): Place[] {
  const features = object(response)?.features;
  if (!Array.isArray(features)) {
    throw new Error('invalid place response');
  }
  return features.slice(0, 30).flatMap((value): Place[] => {
    const feature = object(value);
    const geometry = object(feature?.geometry);
    const coordinates = geometry?.coordinates;
    const properties = object(feature?.properties);
    if (
      !properties ||
      (geometry?.type !== undefined && geometry.type !== 'Point') ||
      !Array.isArray(coordinates) ||
      coordinates.length < 2
    ) {
      return [];
    }
    const [lon, lat] = coordinates as unknown[];
    if (
      typeof lon !== 'number' ||
      typeof lat !== 'number' ||
      !Number.isFinite(lon) ||
      !Number.isFinite(lat) ||
      Math.abs(lon) > 180 ||
      Math.abs(lat) > 90
    ) {
      return [];
    }
    const name = text(properties.name) || text(properties.street);
    if (!name) {
      return [];
    }
    const { kind, label, zoom } = classification(properties);
    const street = [text(properties.street), text(properties.housenumber)]
      .filter(Boolean)
      .join(' ');
    const address = [
      ...new Set(
        [
          street,
          text(properties.district),
          text(properties.city),
          text(properties.state),
          text(properties.country),
        ].filter((part) => part && normalized(part) !== normalized(name)),
      ),
    ].join(', ');
    const osmType = text(properties.osm_type).toUpperCase();
    const osmID = properties.osm_id;
    const stableID =
      ['N', 'W', 'R'].includes(osmType) &&
      ((typeof osmID === 'number' && Number.isSafeInteger(osmID) && osmID > 0) ||
        (typeof osmID === 'string' && /^[1-9]\d*$/.test(osmID)));
    return [
      {
        id: stableID ? `photon:${osmType}:${osmID}` : `photon:${lon}:${lat}:${name}`,
        name,
        detail: [label, address].filter(Boolean).join(' · '),
        lon,
        lat,
        source: 'PHOTON',
        kind,
        zoom,
      },
    ];
  });
}

function distance(a: Pick<Place, 'lon' | 'lat'>, b: Pick<Place, 'lon' | 'lat'>): number {
  const radians = (degrees: number) => (degrees * Math.PI) / 180;
  const sinLat = Math.sin(radians(b.lat - a.lat) / 2);
  const sinLon = Math.sin(radians(b.lon - a.lon) / 2);
  const value = sinLat ** 2 + Math.cos(radians(a.lat)) * Math.cos(radians(b.lat)) * sinLon ** 2;
  return 12742 * Math.asin(Math.sqrt(Math.min(1, Math.max(0, value))));
}

function nameQuality(place: Place, query: string): number {
  const name = normalized(place.name);
  if (name === query) {
    return 4;
  }
  if (
    name.startsWith(query + ' ') ||
    (name.length >= 3 && (' ' + query + ' ').includes(' ' + name + ' '))
  ) {
    return 3;
  }
  const terms = query.split(' ');
  const corpus = name + ' ' + normalized(place.detail);
  if (terms.every((term) => corpus.includes(term))) {
    return 2;
  }
  return terms.some((term) => name.includes(term)) ? 1 : 0;
}

export function hasStrongOriginalMatch(
  items: Place[],
  query: string,
  focus?: SearchFocus,
): boolean {
  const term = normalized(query);
  return items.some((place) => {
    const quality = nameQuality(place, term);
    return quality === 4 && (focus ? distance(place, focus) < 50 : place.kind === 'city');
  });
}

function relevance(place: Place, terms: string[], focus?: SearchFocus): number {
  const quality = Math.max(...terms.map((term) => nameQuality(place, term)));
  // Name quality wins over proximity: searching Nairobi from Tashkent must
  // still find Nairobi, rather than only a nearby cafe with a similar name.
  const radiusKm = Math.max(50, Math.min(1000, (focus?.spanKm ?? 100) / 2));
  const proximity = focus ? Math.max(0, 1 - distance(place, focus) / radiusKm) : 0;
  const worldCity = !focus && place.kind === 'city' ? 2 : 0;
  return quality * 100 + proximity * (place.kind === 'place' ? 17 : 15) + worldCity;
}

export function rankedPlaces(
  items: Place[],
  query: string | readonly string[],
  focus?: SearchFocus,
): Place[] {
  const seen = new Set<string>();
  const unique: Place[] = [];
  for (const item of items) {
    if (seen.has(item.id)) {
      continue;
    }
    seen.add(item.id);
    // GeoNames and Photon may describe the same city. Distinct OSM IDs are
    // retained: branches of the same cafe can be only a few doors apart.
    if (
      unique.some(
        (other) =>
          other.kind === 'city' &&
          item.kind === 'city' &&
          other.source !== item.source &&
          (normalized(other.name) === normalized(item.name) ||
            normalized(latinVariant(other.name) ?? other.name) ===
              normalized(latinVariant(item.name) ?? item.name)) &&
          distance(other, item) < 3,
      )
    ) {
      continue;
    }
    unique.push(item);
  }
  const terms = (typeof query === 'string' ? [query] : query).map(normalized).filter(Boolean);
  return unique
    .map((place, index) => ({
      place,
      index,
      score: relevance(place, terms.length ? terms : [''], focus),
    }))
    .sort((a, b) => b.score - a.score || a.index - b.index)
    .slice(0, 12)
    .map(({ place }) => place);
}

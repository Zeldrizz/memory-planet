import { api, type MapConfig } from '../api/client';
import { currentLocale, t } from '../i18n/locale';
import {
  cityFocus,
  hasStrongOriginalMatch,
  photonPlaces,
  rankedPlaces,
  type Place,
  type SearchFocus,
} from './placeResults';
import { prepareSearchQuery } from './searchQuery';

export type { Place, SearchFocus } from './placeResults';

interface City {
  id: string;
  name: string;
  country: string;
  lon: number;
  lat: number;
}
interface CachedPlaces {
  items: Place[];
  expires: number;
}
const cacheLifetime = 5 * 60_000;
const cacheLimit = 64;
const providerTimeout = 10_000;
const placeTags = ['amenity', 'leisure', 'tourism', 'shop'];

async function citySearch(query: string, signal: AbortSignal): Promise<Place[]> {
  const result = await api<{ items: City[] }>('/map/cities?q=' + encodeURIComponent(query), {
    signal,
  });
  const countries = new Intl.DisplayNames([currentLocale()], { type: 'region' });
  return result.items.flatMap((city): Place[] => {
    if (
      !Number.isFinite(city.lon) ||
      !Number.isFinite(city.lat) ||
      Math.abs(city.lon) > 180 ||
      Math.abs(city.lat) > 90
    ) {
      return [];
    }
    let country = city.country;
    if (/^[A-Z]{2}$/.test(country)) {
      country = countries.of(country) ?? country;
    }
    return [
      { ...city, kind: 'city', source: 'GEONAMES', detail: t('Город') + ' · ' + country, zoom: 11 },
    ];
  });
}

// A searcher owns a bounded, in-memory cache of public place results. It stores
// no account data, persists nothing in the browser and never caches failures.
export function createPlaceSearcher() {
  const cache = new Map<string, CachedPlaces>();

  async function photonSearch(
    config: MapConfig,
    query: string,
    signal: AbortSignal,
    focus?: SearchFocus,
    tags: readonly string[] = [],
  ): Promise<Place[]> {
    signal.throwIfAborted();
    const locale = currentLocale();
    const url = new URL(config.search.endpoint);
    if (query) {
      url.searchParams.set('q', query);
    }
    url.searchParams.set('limit', '12');
    if (focus) {
      url.searchParams.set('lon', focus.lon.toFixed(4));
      url.searchParams.set('lat', focus.lat.toFixed(4));
      // Photon accepts integer zoom only; wheel/pinch gestures produce fractions.
      url.searchParams.set('zoom', String(Math.max(0, Math.round(focus.zoom))));
      url.searchParams.set('location_bias_scale', '0.2');
    }
    // One comma-separated include is OR. Repeating include would require
    // an object to be a cafe, park, museum and shop simultaneously.
    if (tags.length) {
      url.searchParams.set('include', tags.map((tag) => 'osm.' + tag.replace(':', '.')).join(','));
    }
    const key = JSON.stringify([locale, url.href]);
    const cached = cache.get(key);
    if (cached && cached.expires > Date.now()) {
      return cached.items.map((place) => ({ ...place }));
    }
    cache.delete(key);
    const response = await fetch(url, {
      signal,
      credentials: 'omit',
      // Negotiate supported languages: explicit lang=ru is rejected by Photon.
      headers: { 'Accept-Language': locale === 'ru' ? 'ru,en;q=0.8' : 'en' },
      referrerPolicy: 'no-referrer',
    });
    if (!response.ok) {
      throw new Error('place provider unavailable');
    }
    const items = photonPlaces(await response.json());
    signal.throwIfAborted();
    // A locale change during a request must not put differently translated
    // labels under the old locale's key.
    if (locale === currentLocale()) {
      if (cache.size >= cacheLimit) {
        const oldest = cache.keys().next().value;
        if (oldest !== undefined) {
          cache.delete(oldest);
        }
      }
      cache.set(key, {
        items: items.map((place) => ({ ...place })),
        expires: Date.now() + cacheLifetime,
      });
    }
    return items;
  }

  return async function searchPlaces(
    config: MapConfig,
    query: string,
    signal: AbortSignal,
    camera?: SearchFocus,
  ): Promise<{ items: Place[]; partial: boolean }> {
    signal.throwIfAborted();
    const plan = prepareSearchQuery(query);
    if (plan.original.length < 2 || plan.original.length > 200) {
      return { items: [], partial: false };
    }
    const focus = cityFocus(camera);
    const requestSignal = AbortSignal.any([signal, AbortSignal.timeout(providerTimeout)]);
    const tags = plan.tag ? [plan.tag] : [];
    const requests = [
      photonSearch(config, plan.name, requestSignal, focus, tags),
      plan.tag ? Promise.resolve<Place[]>([]) : citySearch(plan.original, requestSignal),
    ];
    if (focus && !plan.tag) {
      requests.push(photonSearch(config, plan.name, requestSignal, focus, placeTags));
    }
    const results = await Promise.allSettled(requests);
    signal.throwIfAborted();
    const originalPhoton = results.filter((_, index) => index !== 1);
    const native = originalPhoton.flatMap((result) =>
      result.status === 'fulfilled' ? result.value : [],
    );
    // At most one fallback with its own bounded deadline: a slow original
    // response must not use up the fallback's time. Two phases take at most
    // 20 seconds. A provider outage is not retried with another spelling.
    if (
      plan.latin &&
      originalPhoton.some((result) => result.status === 'fulfilled') &&
      !hasStrongOriginalMatch(native, plan.name, focus)
    ) {
      const [fallback] = await Promise.allSettled([
        photonSearch(
          config,
          plan.latin,
          AbortSignal.any([signal, AbortSignal.timeout(providerTimeout)]),
          focus,
          tags,
        ),
      ]);
      results.push(fallback);
    }
    signal.throwIfAborted();
    // A skipped city lookup cannot make a completely failed POI search succeed.
    const sources = results.filter((_, index) => !plan.tag || index !== 1);
    if (sources.every((result) => result.status === 'rejected')) {
      throw new Error('place search unavailable');
    }
    return {
      items: rankedPlaces(
        results.flatMap((result) => (result.status === 'fulfilled' ? result.value : [])),
        plan.terms,
        focus,
      ),
      partial: sources.some((result) => result.status === 'rejected'),
    };
  };
}

export const searchPlaces = createPlaceSearcher();

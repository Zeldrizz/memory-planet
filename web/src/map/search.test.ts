import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { api, type MapConfig } from '../api/client';
import { createPlaceSearcher } from './search';
import { setLocale } from '../i18n/locale';

let searchPlaces: ReturnType<typeof createPlaceSearcher>;

vi.mock('../api/client', () => ({ api: vi.fn() }));
const config = { search: { endpoint: 'https://photon.komoot.io/api/' } } as MapConfig;
const focus = { lon: 69.28, lat: 41.31, zoom: 12 };
const fetcher = vi.fn<typeof fetch>();
const cafe = {
  geometry: { type: 'Point', coordinates: [69.28, 41.31] },
  properties: {
    name: 'Bon',
    osm_type: 'N',
    osm_id: 1,
    osm_key: 'amenity',
    osm_value: 'cafe',
    type: 'house',
    city: 'Ташкент',
  },
};
const city = { id: 'geonames:1', name: 'Bon', country: 'DE', lon: 7, lat: 50 };
const reply = (features: unknown[]) => new Response(JSON.stringify({ features }), { status: 200 });
beforeEach(() => {
  vi.resetAllMocks();
  searchPlaces = createPlaceSearcher();
  vi.stubGlobal('fetch', fetcher);
  vi.mocked(api).mockResolvedValue({ items: [city] });
  fetcher.mockImplementation(async (input) =>
    reply(new URL(String(input)).searchParams.has('include') ? [cafe] : []),
  );
});
afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
  vi.useRealTimers();
  setLocale('ru');
});

test('a city-scale search finds POIs separately, keeps unrestricted search, and omits credentials and referrer', async () => {
  const result = await searchPlaces(config, 'Bon', new AbortController().signal, focus);
  expect(result.partial).toBe(false);
  expect(result.items[0].id).toBe('photon:N:1');
  expect(fetcher).toHaveBeenCalledTimes(2);
  const urls = fetcher.mock.calls.map(([input]) => new URL(String(input)));
  expect(
    urls.every((url) => url.searchParams.get('lon') === '69.2800' && !url.searchParams.has('bbox')),
  ).toBe(true);
  expect(urls[1].searchParams.get('include')).toBe('osm.amenity,osm.leisure,osm.tourism,osm.shop');
  expect(urls.every((url) => !url.searchParams.has('lang'))).toBe(true);
  expect(fetcher.mock.calls[0][1]).toMatchObject({
    credentials: 'omit',
    referrerPolicy: 'no-referrer',
    headers: { 'Accept-Language': 'ru,en;q=0.8' },
  });
});

test('world overview sends one global Photon request and matches a city by name', async () => {
  const result = await searchPlaces(config, 'Bon', new AbortController().signal, {
    ...focus,
    zoom: 2,
  });
  expect(fetcher).toHaveBeenCalledTimes(1);
  const url = new URL(String(fetcher.mock.calls[0][0]));
  expect(url.searchParams.has('lat')).toBe(false);
  expect(url.searchParams.has('include')).toBe(false);
  expect(result.items[0].id).toBe(city.id);
});

test('an offline Photon leaves city search usable and reports partial results', async () => {
  fetcher.mockRejectedValue(new TypeError('network unavailable'));
  const result = await searchPlaces(config, 'Bon', new AbortController().signal, focus);
  expect(result).toMatchObject({ partial: true, items: [{ id: city.id }] });
});

test('an unavailable city catalog does not hide Photon places', async () => {
  vi.mocked(api).mockRejectedValue(new Error('city catalog unavailable'));
  const result = await searchPlaces(config, 'Bon', new AbortController().signal, focus);
  expect(result).toMatchObject({ partial: true, items: [{ id: 'photon:N:1' }] });
});

test('a rejected POI enhancement still leaves addresses and cities usable', async () => {
  fetcher
    .mockResolvedValueOnce(reply([cafe]))
    .mockResolvedValueOnce(new Response('', { status: 429 }));
  const result = await searchPlaces(config, 'Bon', new AbortController().signal, focus);
  expect(result.partial).toBe(true);
  expect(result.items[0].id).toBe('photon:N:1');
});

test('when all sources fail, search reports failure rather than an empty successful response', async () => {
  vi.mocked(api).mockRejectedValue(new Error('offline'));
  fetcher.mockResolvedValue(new Response('{bad json', { status: 200 }));
  await expect(searchPlaces(config, 'Bon', new AbortController().signal)).rejects.toThrow(
    'place search unavailable',
  );
});

test('aborting prevents even already-resolved results from appearing', async () => {
  const abort = new AbortController();
  fetcher.mockImplementation(async () => {
    abort.abort();
    return reply([cafe]);
  });
  await expect(searchPlaces(config, 'Bon', abort.signal, focus)).rejects.toMatchObject({
    name: 'AbortError',
  });
});

test('English UI negotiates English, and city metadata does not require a valid ISO country code', async () => {
  setLocale('en');
  vi.mocked(api).mockResolvedValue({ items: [{ ...city, country: '?' }] });
  const result = await searchPlaces(config, 'Bon', new AbortController().signal);
  expect(result.items[0].detail).toBe('City · ?');
  expect(fetcher.mock.calls[0][1]?.headers).toEqual({ 'Accept-Language': 'en' });
});

test('a weak Cyrillic search makes only one Latin fallback and ranks both spellings equally', async () => {
  const far = {
    ...cafe,
    geometry: { type: 'Point', coordinates: [40, 55] },
    properties: { ...cafe.properties, name: 'Бон', osm_id: 2 },
  };
  fetcher.mockImplementation(async (input) =>
    reply(new URL(String(input)).searchParams.get('q') === 'Bon' ? [cafe] : [far]),
  );
  const result = await searchPlaces(config, 'Бон', new AbortController().signal, focus);
  expect(fetcher.mock.calls.map(([input]) => new URL(String(input)).searchParams.get('q'))).toEqual(
    ['Бон', 'Бон', 'Bon'],
  );
  expect(result.items[0].id).toBe('photon:N:1');
  expect(result.items.some((place) => place.name === 'Бон')).toBe(true);
});

test('a strong nearby native match does not cause a transliterated request', async () => {
  fetcher.mockImplementation(async () =>
    reply([{ ...cafe, properties: { ...cafe.properties, name: 'Сказка' } }]),
  );
  const result = await searchPlaces(config, 'Сказка', new AbortController().signal, focus);
  expect(fetcher).toHaveBeenCalledTimes(2);
  expect(result.items[0].name).toBe('Сказка');
});

test('explicit Russian place types filter by OSM tag and keep the brand in both scripts', async () => {
  fetcher.mockImplementation(async (input) =>
    reply(new URL(String(input)).searchParams.get('q') === 'Bon' ? [cafe] : []),
  );
  const result = await searchPlaces(config, 'кафе Бон', new AbortController().signal, focus);
  expect(vi.mocked(api)).not.toHaveBeenCalled();
  const urls = fetcher.mock.calls.map(([input]) => new URL(String(input)));
  expect(urls.map((url) => url.searchParams.get('q'))).toEqual(['Бон', 'Bon']);
  expect(urls.every((url) => url.searchParams.get('include') === 'osm.amenity.cafe')).toBe(true);
  expect(result.items[0].name).toBe('Bon');
});

test('a category without a name searches nearby places without transliterating the category word', async () => {
  fetcher.mockImplementation(async () => reply([cafe]));
  const result = await searchPlaces(config, 'кафе', new AbortController().signal, focus);
  expect(fetcher).toHaveBeenCalledTimes(1);
  const url = new URL(String(fetcher.mock.calls[0][0]));
  expect(url.searchParams.has('q')).toBe(false);
  expect(url.searchParams.get('include')).toBe('osm.amenity.cafe');
  expect(result.items[0].name).toBe('Bon');
});

test('a skipped city lookup does not hide complete failure of a typed place search', async () => {
  fetcher.mockRejectedValue(new TypeError('offline'));
  await expect(
    searchPlaces(config, 'кафе Бон', new AbortController().signal, focus),
  ).rejects.toThrow('place search unavailable');
  expect(fetcher).toHaveBeenCalledTimes(1);
});

test('a provider outage is not retried with another spelling', async () => {
  fetcher.mockRejectedValue(new TypeError('offline'));
  const result = await searchPlaces(config, 'Бон', new AbortController().signal, focus);
  expect(fetcher).toHaveBeenCalledTimes(2);
  expect(result.partial).toBe(true);
});

test('failure of the Latin fallback retains the original results and reports partial coverage', async () => {
  fetcher.mockImplementation(async (input) => {
    if (new URL(String(input)).searchParams.get('q') === 'Bon') {
      return new Response('', { status: 503 });
    }
    return reply([]);
  });
  const result = await searchPlaces(config, 'Бон', new AbortController().signal, focus);
  expect(result.partial).toBe(true);
  expect(result.items[0].id).toBe(city.id);
});

test('cached queries preserve independent returned records and expire after five minutes', async () => {
  vi.useFakeTimers();
  const first = await searchPlaces(config, 'Bon', new AbortController().signal, focus);
  first.items[0].name = 'Changed outside the cache';
  const second = await searchPlaces(config, 'Bon', new AbortController().signal, focus);
  expect(second.items[0].name).toBe('Bon');
  expect(fetcher).toHaveBeenCalledTimes(2);
  vi.advanceTimersByTime(5 * 60_000 + 1);
  await searchPlaces(config, 'Bon', new AbortController().signal, focus);
  expect(fetcher).toHaveBeenCalledTimes(4);
});

test('cache entries do not cross locale, provider or city boundaries', async () => {
  await searchPlaces(config, 'Bon', new AbortController().signal, focus);
  setLocale('en');
  await searchPlaces(config, 'Bon', new AbortController().signal, focus);
  await searchPlaces(config, 'Bon', new AbortController().signal, { ...focus, lon: 70 });
  await searchPlaces(
    { ...config, search: { ...config.search, endpoint: 'https://example.test/api/' } },
    'Bon',
    new AbortController().signal,
    focus,
  );
  expect(fetcher).toHaveBeenCalledTimes(8);
});

test('failures are not cached, so another submit can recover immediately', async () => {
  fetcher.mockRejectedValueOnce(new Error('offline'));
  await searchPlaces(config, 'Bon', new AbortController().signal);
  await searchPlaces(config, 'Bon', new AbortController().signal);
  expect(fetcher).toHaveBeenCalledTimes(2);
});

test('an aborted cached search still rejects instead of returning stale results', async () => {
  await searchPlaces(config, 'Bon', new AbortController().signal, focus);
  const abort = new AbortController();
  abort.abort();
  await expect(searchPlaces(config, 'Bon', abort.signal, focus)).rejects.toMatchObject({
    name: 'AbortError',
  });
  expect(fetcher).toHaveBeenCalledTimes(2);
});

test('cancellation during the Latin fallback prevents stale results from being returned', async () => {
  const abort = new AbortController();
  fetcher.mockImplementation(async (input) => {
    if (new URL(String(input)).searchParams.get('q') === 'Bon') {
      abort.abort();
      return reply([cafe]);
    }
    return reply([]);
  });
  await expect(searchPlaces(config, 'Бон', abort.signal, focus)).rejects.toMatchObject({
    name: 'AbortError',
  });
  expect(fetcher).toHaveBeenCalledTimes(3);
});

test('the public-result cache is bounded when many different queries are submitted', async () => {
  for (let index = 0; index < 65; index++) {
    await searchPlaces(config, 'Place' + index, new AbortController().signal);
  }
  await searchPlaces(config, 'Place0', new AbortController().signal);
  expect(fetcher).toHaveBeenCalledTimes(66);
});

test('a partial native brand name does not suppress an exact Latin brand fallback', async () => {
  fetcher.mockImplementation(async (input) =>
    reply(
      new URL(String(input)).searchParams.get('q') === 'Bon'
        ? [cafe]
        : [{ ...cafe, properties: { ...cafe.properties, osm_id: 2, name: 'Бон Аппетит' } }],
    ),
  );
  const result = await searchPlaces(config, 'Бон', new AbortController().signal, focus);
  expect(fetcher).toHaveBeenCalledTimes(3);
  expect(result.items[0].name).toBe('Bon');
});

test('a slow original response leaves a full bounded deadline for the Latin fallback', async () => {
  vi.useFakeTimers();
  vi.spyOn(AbortSignal, 'timeout').mockImplementation((milliseconds) => {
    const controller = new AbortController();
    setTimeout(() => controller.abort(new DOMException('Timed out', 'TimeoutError')), milliseconds);
    return controller.signal;
  });
  fetcher.mockImplementation((input, options) => {
    const latin = new URL(String(input)).searchParams.get('q') === 'Bon';
    return new Promise((resolve, reject) => {
      const onAbort = () => {
        clearTimeout(timer);
        reject(options?.signal?.reason);
      };
      const timer = setTimeout(
        () => {
          options?.signal?.removeEventListener('abort', onAbort);
          resolve(reply(latin ? [cafe] : []));
        },
        latin ? 3000 : 9000,
      );
      options?.signal?.addEventListener('abort', onAbort, { once: true });
    });
  });
  const pending = searchPlaces(config, 'Бон', new AbortController().signal, focus);
  await vi.advanceTimersByTimeAsync(9000);
  expect(fetcher).toHaveBeenCalledTimes(3);
  await vi.advanceTimersByTimeAsync(3000);
  const result = await pending;
  expect(result.partial).toBe(false);
  expect(result.items[0]).toMatchObject({ id: 'photon:N:1', name: 'Bon' });
  expect(AbortSignal.timeout).toHaveBeenCalledTimes(2);
  expect(AbortSignal.timeout).toHaveBeenNthCalledWith(2, 10_000);
});

test.each([6.8, 10.4, 10.999999999])(
  'fractional zoom %s sends valid integer Photon parameters and retains local POIs',
  async (zoom) => {
    const result = await searchPlaces(config, 'Bon', new AbortController().signal, {
      ...focus,
      zoom,
      spanKm: 700,
    });
    expect(result.partial).toBe(false);
    expect(result.items[0].id).toBe('photon:N:1');
    expect(fetcher).toHaveBeenCalledTimes(2);
    for (const [input] of fetcher.mock.calls) {
      const url = new URL(String(input));
      expect(url.searchParams.get('zoom')).toBe(String(Math.round(zoom)));
      expect(url.searchParams.get('lat')).toBe('41.3100');
      expect(url.searchParams.has('bbox')).toBe(false);
    }
  },
);

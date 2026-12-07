import transliterate from '@sindresorhus/transliterate';

const placeTypes: Record<string, string> = {
  кафе: 'amenity:cafe',
  кофейня: 'amenity:cafe',
  ресторан: 'amenity:restaurant',
  бар: 'amenity:bar',
  парк: 'leisure:park',
  музей: 'tourism:museum',
  отель: 'tourism:hotel',
  гостиница: 'tourism:hotel',
  магазин: 'shop',
};

export function latinVariant(value: string): string | undefined {
  if (!/\p{Script=Cyrillic}/u.test(value)) {
    return undefined;
  }
  const latin = transliterate(value);
  return latin !== value ? latin : undefined;
}

export function prepareSearchQuery(value: string) {
  const original = value.trim().replace(/\s+/g, ' ');
  const [first, ...rest] = original.split(' ');
  const type = first.toLowerCase().replace(/:$/, '');
  const tag = Object.hasOwn(placeTypes, type) ? placeTypes[type] : undefined;
  const name = tag ? rest.join(' ') : original;
  const latin = latinVariant(name);
  return {
    original,
    name,
    latin,
    tag,
    terms: [...new Set([original, name, latin].filter((term): term is string => !!term))],
  };
}

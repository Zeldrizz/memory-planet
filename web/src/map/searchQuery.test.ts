import { expect, test } from 'vitest';
import { latinVariant, prepareSearchQuery } from './searchQuery';

test('transliteration is optional and retains existing Latin brand names', () => {
  expect(latinVariant('Бон')).toBe('Bon');
  expect(latinVariant('PotterVille Ташкент')).toBe('PotterVille Tashkent');
  expect(latinVariant('Bon')).toBeUndefined();
});

test('Russian categories become filters while the original query remains available for ranking', () => {
  expect(prepareSearchQuery('  кафе:   Бон  ')).toEqual({
    original: 'кафе: Бон',
    name: 'Бон',
    latin: 'Bon',
    tag: 'amenity:cafe',
    terms: ['кафе: Бон', 'Бон', 'Bon'],
  });
  expect(prepareSearchQuery('парк Ташкент').tag).toBe('leisure:park');
  expect(prepareSearchQuery('музей').name).toBe('');
  expect(prepareSearchQuery('музей').latin).toBeUndefined();
});

test('ordinary brand words and prototype property names are not mistaken for place types', () => {
  for (const text of ['constructor', '__proto__', 'toString', 'Кафетерий Бон', 'Bon']) {
    expect(prepareSearchQuery(text).tag).toBeUndefined();
    expect(prepareSearchQuery(text).name).toBe(text);
  }
});

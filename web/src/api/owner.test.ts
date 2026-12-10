import { expect, test } from 'vitest';
import { ownedPath } from './owner';

const owner = '00000000-0000-4000-8000-000000000001';

test('adds one explicit owner while preserving existing query values', () => {
  const path = ownedPath(
    '/uploads/u/part-urls?limit=2&cursor=a%3Fb&owner_id=wrong&owner_id=old',
    owner,
  );
  const url = new URL(path, 'https://memoryplanet.test');
  expect(url.pathname).toBe('/uploads/u/part-urls');
  expect(url.searchParams.get('limit')).toBe('2');
  expect(url.searchParams.get('cursor')).toBe('a?b');
  expect(url.searchParams.getAll('owner_id')).toEqual([owner]);
});

test('a missing owner never produces a request for the current account', () => {
  expect(() => ownedPath('/memories/m', '')).toThrow(TypeError);
});

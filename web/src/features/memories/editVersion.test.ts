import { expect, it } from 'vitest';
import type { Memory } from '../../api/client';
import { memoryEditVersion } from './editVersion';
const record = {
  id: 'memory',
  owner_id: 'owner',
  title: 'Original',
  body_markdown: 'Text',
  state: 'PUBLISHED',
  category_id: 'private',
  tag_ids: ['a', 'b'],
  collection_ids: [],
  version: 1,
  media: [],
  location: { lon: 69.28, lat: 41.31, source: 'MANUAL' },
  capture_time: null,
} as unknown as Memory;
it('accepts an attachment-only version change without discarding the text being edited', () => {
  expect(
    memoryEditVersion(record, {
      ...record,
      version: 3,
      media: [{ id: 'ready' }] as Memory['media'],
    }),
  ).toBe(3);
});
it.each([
  { title: 'Another edit' },
  { body_markdown: 'Changed' },
  { location: null },
  { state: 'DRAFT' as const },
  { category_id: 'shared' },
  { tag_ids: [] },
  { collection_ids: ['album'] },
  { owner_id: 'friend' },
  { id: 'another' },
])('rejects a conflicting edit or lifecycle change: %j', (patch) => {
  expect(() => memoryEditVersion(record, { ...record, ...patch, version: 2 })).toThrow(
    'version_conflict',
  );
});
it('compares membership as sets without mutating the baseline', () => {
  expect(memoryEditVersion(record, { ...record, tag_ids: ['b', 'a'], version: 2 })).toBe(2);
  expect(record.tag_ids).toEqual(['a', 'b']);
});

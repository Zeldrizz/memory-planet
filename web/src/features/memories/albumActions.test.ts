import { afterEach, expect, test, vi } from 'vitest';
import { api, type Memory } from '../../api/client';
import { removeMemoryFromAlbum } from './albumActions';
vi.mock('../../api/client', () => ({ api: vi.fn() }));
afterEach(() => vi.resetAllMocks());

test('removes an album from the actual storage owner while retaining the other memberships', async () => {
  await removeMemoryFromAlbum(
    {
      id: 'memory',
      owner_id: 'album-owner',
      version: 3,
      collection_ids: ['remove', 'retain'],
    } as Memory,
    'remove',
  );
  expect(api).toHaveBeenCalledWith('/memories/memory?owner_id=album-owner', {
    method: 'PATCH',
    version: { kind: 'memory', id: 'memory', value: 3 },
    body: { collection_ids: ['retain'] },
  });
});

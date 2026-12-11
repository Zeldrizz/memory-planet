import { afterEach, expect, test, vi } from 'vitest';
import { api } from '../api/client';
import type { Pin } from './Globe';
import { clusterLeaves } from './clusterLeaves';
vi.mock('../api/client', () => ({ api: vi.fn() }));
const cluster: Pin = {
  id: '',
  title: '',
  lon: 1,
  lat: 2,
  type: 'cluster',
  count: 2,
  cluster_token: 'signed-actor-and-filters',
};
const record = (id: string) => ({
  id,
  owner_id: 'owner-' + id,
  title: id,
  location: { lon: 1, lat: 2 },
  cover: { owner_id: 'owner-' + id, asset_id: id, variant_id: 'thumb-' + id },
});
afterEach(() => vi.resetAllMocks());

test('loads every authorized page with the same signed token and cancellation signal', async () => {
  vi.mocked(api)
    .mockResolvedValueOnce({ items: [record('b')], next_cursor: 'next' })
    .mockResolvedValueOnce({ items: [record('a')] });
  const signal = new AbortController().signal;
  const leaves = await clusterLeaves(cluster, signal);
  expect(leaves?.map((p) => [p.id, p.owner_id])).toEqual([
    ['a', 'owner-a'],
    ['b', 'owner-b'],
  ]);
  expect(leaves?.[0].preview).toEqual({
    owner_id: 'owner-a',
    asset_id: 'a',
    variant_id: 'thumb-a',
  });
  expect(api).toHaveBeenNthCalledWith(2, '/map/clusters/expand', {
    method: 'POST',
    body: { cluster_token: cluster.cluster_token, cursor: 'next', limit: 100 },
    signal,
  });
});

test('does not render partial, stale, invalid or repeated pages', async () => {
  vi.mocked(api).mockResolvedValue({ items: [record('a')] });
  expect(await clusterLeaves(cluster, new AbortController().signal)).toBeUndefined();
  vi.mocked(api).mockResolvedValue({ items: [record('a')], next_cursor: 'loop' });
  expect(await clusterLeaves(cluster, new AbortController().signal)).toBeUndefined();
  vi.mocked(api).mockResolvedValue({
    items: [{ ...record('a'), location: undefined }, record('b')],
  });
  expect(await clusterLeaves(cluster, new AbortController().signal)).toBeUndefined();
  vi.mocked(api).mockResolvedValue({ items: [record('a'), record('b'), record('c')] });
  expect(await clusterLeaves(cluster, new AbortController().signal)).toBeUndefined();
  const cancelled = new AbortController();
  cancelled.abort();
  vi.mocked(api).mockResolvedValue({ items: [record('a'), record('b')] });
  expect(await clusterLeaves(cluster, cancelled.signal)).toBeUndefined();
});

test('retains two distinct storage owners when their memory IDs coincide', async () => {
  vi.mocked(api).mockResolvedValue({
    items: [
      { ...record('same'), owner_id: 'a' },
      { ...record('same'), owner_id: 'b' },
    ],
  });
  const leaves = await clusterLeaves(cluster, new AbortController().signal);
  expect(leaves?.map((p) => p.owner_id)).toEqual(['a', 'b']);
});

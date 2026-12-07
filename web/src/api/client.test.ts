import { afterEach, describe, expect, it, vi } from 'vitest';
import { directory } from './client';

afterEach(() => vi.unstubAllGlobals());
const response = (value: unknown) =>
  new Response(JSON.stringify(value), { headers: { 'Content-Type': 'application/json' } });
describe('complete directories', () => {
  it('follows every page, keeps query/body and deduplicates renamed entries', async () => {
    const fetch = vi
      .fn()
      .mockResolvedValueOnce(response({ items: [{ id: 'a', name: 'Old' }], next_cursor: 'next' }))
      .mockResolvedValueOnce(
        response({
          items: [
            { id: 'a', name: 'New' },
            { id: 'b', name: 'Private', is_private_system: true },
          ],
          next_cursor: '',
        }),
      );
    vi.stubGlobal('fetch', fetch);
    const body = { proposed_group_ids: ['g'] };
    const result = await directory('/preview?direction=incoming', { method: 'POST', body });
    expect(result.items).toEqual([
      { id: 'b', name: 'Private', is_private_system: true },
      { id: 'a', name: 'New' },
    ]);
    expect(fetch.mock.calls[1][0]).toBe('/api/v1/preview?direction=incoming&limit=100&cursor=next');
    expect(fetch.mock.calls[1][1].body).toBe(JSON.stringify(body));
  });
  it('rejects a failed continuation instead of presenting a partial audience', async () => {
    vi.stubGlobal(
      'fetch',
      vi
        .fn()
        .mockResolvedValueOnce(response({ items: [{ user_id: 'a' }], next_cursor: 'next' }))
        .mockResolvedValueOnce(new Response('{"code":"dependency_unavailable"}', { status: 503 })),
    );
    await expect(directory('/friends')).rejects.toMatchObject({ code: 'dependency_unavailable' });
  });
  it('propagates cancellation and rejects repeated continuations', async () => {
    const controller = new AbortController();
    controller.abort();
    const fetch = vi.fn().mockRejectedValueOnce(new DOMException('Cancelled', 'AbortError'));
    vi.stubGlobal('fetch', fetch);
    await expect(directory('/friends', { signal: controller.signal })).rejects.toMatchObject({
      name: 'AbortError',
    });
    expect(fetch.mock.calls[0][1].signal).toBe(controller.signal);
    vi.stubGlobal(
      'fetch',
      vi
        .fn()
        .mockImplementation(() => Promise.resolve(response({ items: [], next_cursor: 'same' }))),
    );
    await expect(directory('/friends')).rejects.toMatchObject({ code: 'invalid_cursor' });
  });
});

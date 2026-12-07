// @vitest-environment jsdom
import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { api } from '../api/client';
import { ClusterPreviewPages } from './clusterPreviewPages';
vi.mock('../api/client', async (original) => ({
  ...(await original<typeof import('../api/client')>()),
  api: vi.fn(),
}));

let pages: ClusterPreviewPages;
beforeEach(() => {
  vi.useFakeTimers();
  pages = new ClusterPreviewPages(() => false);
  vi.mocked(api)
    .mockReset()
    .mockImplementation(
      (_path, options) =>
        new Promise<never>((_resolve, reject) => {
          options?.signal?.addEventListener('abort', () =>
            reject(new DOMException('Aborted', 'AbortError')),
          );
        }),
    );
});
afterEach(() => {
  pages.pause();
  vi.useRealTimers();
});

test('times out a stalled request, backs off, then releases its deadline when removed', async () => {
  const feed = pages.add('token', () => true, vi.fn());
  pages.pump();
  const signal = vi.mocked(api).mock.calls[0][1]!.signal!;
  await vi.advanceTimersByTimeAsync(4999);
  expect(signal.aborted).toBe(false);
  await vi.advanceTimersByTimeAsync(1);
  expect(signal.aborted).toBe(true);
  pages.pump();
  expect(api).toHaveBeenCalledTimes(1);
  await vi.advanceTimersByTimeAsync(1000);
  pages.pump();
  expect(api).toHaveBeenCalledTimes(2);
  pages.remove(feed);
  expect(vi.mocked(api).mock.calls[1][1]!.signal!.aborted).toBe(true);
  expect(vi.getTimerCount()).toBe(0);
});

test('pausing navigation cancels a request without counting it as a dependency failure', async () => {
  const feed = pages.add('token', () => true, vi.fn());
  pages.pump();
  pages.pause();
  await vi.advanceTimersByTimeAsync(250);
  expect(feed.failures).toBe(0);
  pages.pump();
  expect(api).toHaveBeenCalledTimes(2);
  pages.remove(feed);
});

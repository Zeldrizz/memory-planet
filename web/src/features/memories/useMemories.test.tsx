// @vitest-environment jsdom
import { act, cleanup, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import type { Session } from '../../api/client';
import { useMemories } from './useMemories';
import { cameraLimits } from '../../map/camera';
const mocks = vi.hoisted(() => ({ api: vi.fn(), directory: vi.fn() }));
vi.mock('../../api/client', async (original) => ({
  ...(await original<object>()),
  api: mocks.api,
  directory: mocks.directory,
}));
const session = { user: { id: 'owner' } } as Session;
const viewport = { west: -180, east: 180, south: -80, north: 80, zoom: 0 };
type Response = {
  items: { id: string; title: string; lon: number; lat: number }[];
  viewport_id: string;
};
let pending: { scope: string; signal: AbortSignal; resolve: (id: string) => void }[];
beforeEach(() => {
  vi.useFakeTimers();
  pending = [];
  mocks.directory.mockResolvedValue({ items: [] });
  mocks.api.mockImplementation((path: string, options: { signal: AbortSignal }) => {
    if (path.startsWith('/map/memories?')) {
      const params = new URLSearchParams(path.split('?')[1]);
      return new Promise<Response>((resolve) =>
        pending.push({
          scope: params.get('owner')!,
          signal: options.signal,
          // Intentionally resolve even after abort to model late, buffered replies.
          resolve: (id) =>
            resolve({
              items: [{ id, title: id, lon: 0, lat: 0 }],
              viewport_id: params.get('viewport_id')!,
            }),
        }),
      );
    }
    return Promise.resolve(
      path.startsWith('/memory-filters')
        ? { authors: [], categories: [], tags: [], collections: [], next_cursor: '' }
        : { items: [] },
    );
  });
});
afterEach(() => {
  cleanup();
  vi.useRealTimers();
  mocks.api.mockReset();
  mocks.directory.mockReset();
});

it('removes previous authors immediately and ignores late replies after rapid audience changes', async () => {
  const { result } = renderHook(() => useMemories(session, vi.fn()));
  act(() => result.current.onViewport(viewport));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  await act(async () => pending[0].resolve('all-pin'));
  expect(result.current.pins.map((pin) => pin.id)).toEqual(['all-pin']);
  act(() => result.current.setOwner('me'));
  expect(result.current.pins).toEqual([]);
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  act(() => result.current.setOwner('friends'));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  expect(pending.map((request) => request.scope)).toEqual(['all', 'me', 'friends']);
  expect(pending[1].signal.aborted).toBe(true);
  await act(async () => pending[2].resolve('friend-pin'));
  await act(async () => pending[1].resolve('late-own-pin'));
  expect(result.current.pins.map((pin) => pin.id)).toEqual(['friend-pin']);
});

it('hides pins immediately on account change or opening drafts', async () => {
  const { result, rerender } = renderHook(({ user }) => useMemories(user, vi.fn()), {
    initialProps: { user: session },
  });
  act(() => result.current.onViewport(viewport));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  await act(async () => pending[0].resolve('account-one'));
  rerender({ user: { user: { id: 'second-owner' } } as Session });
  expect(result.current.pins).toEqual([]);
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  await act(async () => pending[1].resolve('account-two'));
  expect(result.current.pins.map((pin) => pin.id)).toEqual(['account-two']);
  act(() => result.current.setState('draft'));
  expect(result.current.pins).toEqual([]);
});

it('does not let an old paging request clear the loading state of a new filter', async () => {
  let finishPaging!: (value: { items: never[] }) => void;
  let finishFiltered!: (value: { items: never[] }) => void;
  const fallback = mocks.api.getMockImplementation()!;
  mocks.api.mockImplementation((path: string, options: { signal: AbortSignal }) => {
    if (path.startsWith('/memories?')) {
      const params = new URLSearchParams(path.split('?')[1]);
      if (params.has('cursor')) {
        return new Promise((resolve) => {
          finishPaging = resolve;
        });
      }
      if (params.get('owner') === 'friends') {
        return new Promise((resolve) => {
          finishFiltered = resolve;
        });
      }
      return Promise.resolve({ items: [], next_cursor: 'page-two' });
    }
    return fallback(path, options);
  });
  const { result } = renderHook(() => useMemories(session, vi.fn()));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(300);
  });
  let paging!: Promise<void>;
  act(() => {
    paging = result.current.loadMore();
  });
  act(() => result.current.setOwner('friends'));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(300);
  });
  await act(async () => {
    finishPaging({ items: [] });
    await paging;
  });
  expect(result.current.loading).toBe(true);
  await act(async () => finishFiltered({ items: [] }));
  expect(result.current.loading).toBe(false);
});

it('ignores an old account directory even if its response arrives after cancellation', async () => {
  let finish!: (value: { items: { id: string; name: string }[] }) => void;
  mocks.directory.mockImplementationOnce(
    () =>
      new Promise((resolve) => {
        finish = resolve;
      }),
  );
  const { result, rerender } = renderHook(({ user }) => useMemories(user, vi.fn()), {
    initialProps: { user: session },
  });
  rerender({ user: { user: { id: 'other' } } as Session });
  await act(async () => {
    await vi.advanceTimersByTimeAsync(300);
  });
  await act(async () => finish({ items: [{ id: 'private-old-category', name: 'Old account' }] }));
  expect(result.current.categories).toEqual([]);
});

it('hides the previous account classification immediately while the new directory is loading', async () => {
  mocks.directory.mockResolvedValue({
    items: [{ id: 'private-category', name: 'Only account one' }],
  });
  const { result, rerender } = renderHook(({ user }) => useMemories(user, vi.fn()), {
    initialProps: { user: session },
  });
  await act(async () => {
    await vi.advanceTimersByTimeAsync(300);
  });
  expect(result.current.categories).toHaveLength(1);
  mocks.directory.mockReturnValue(new Promise(() => {}));
  rerender({ user: { user: { id: 'other' } } as Session });
  expect(result.current.categories).toEqual([]);
  expect(result.current.tags).toEqual([]);
  expect(result.current.collections).toEqual([]);
});

it('cancels map requests as soon as a new gesture starts and ignores replies during movement', async () => {
  const { result } = renderHook(() => useMemories(session, vi.fn()));
  act(() => result.current.onViewport(viewport));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  act(() => result.current.onMapMoveStart());
  expect(pending[0].signal.aborted).toBe(true);
  await act(async () => pending[0].resolve('stale-during-gesture'));
  expect(result.current.pins).toEqual([]);
  act(() => result.current.onViewport({ ...viewport, zoom: 14 }));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  await act(async () => pending[1].resolve('settled'));
  expect(result.current.pins.map((pin) => pin.id)).toEqual(['settled']);
});

it('retains a buffered region through small pans and zoom reversals but refreshes after leaving it', async () => {
  const { result } = renderHook(() => useMemories(session, vi.fn()));
  const city = { west: 69.2, east: 69.3, south: 41.2, north: 41.4, zoom: 14.9 };
  act(() => result.current.onViewport(city));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  await act(async () => pending[0].resolve('stable-group'));
  act(() => result.current.onMapMoveStart());
  act(() => result.current.onViewport({ ...city, west: 69.21, east: 69.31, zoom: 15.1 }));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  expect(pending).toHaveLength(1);
  expect(result.current.pins[0].id).toBe('stable-group');
  act(() => result.current.onViewport({ ...city, zoom: 15.3 }));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  expect(pending).toHaveLength(2);
  await act(async () => pending[1].resolve('split-group'));
  act(() => result.current.onViewport({ ...city, zoom: 14.9 }));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  expect(pending).toHaveLength(2);
  act(() => result.current.onViewport({ ...city, zoom: 14.7 }));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  expect(pending).toHaveLength(3);
});

it('reloads the map after returning from drafts instead of reusing an emptied cache', async () => {
  const { result } = renderHook(() => useMemories(session, vi.fn()));
  act(() => result.current.onViewport(viewport));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  await act(async () => pending[0].resolve('published'));
  act(() => result.current.setState('draft'));
  expect(result.current.pins).toEqual([]);
  act(() => result.current.setState(''));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  expect(pending).toHaveLength(2);
  await act(async () => pending[1].resolve('published-again'));
  expect(result.current.pins[0].id).toBe('published-again');
});

it('requests the final map level at maximum zoom instead of reusing the coarser cache', async () => {
  const { result } = renderHook(() => useMemories(session, vi.fn()));
  const city = { west: 69.28, east: 69.281, south: 41.31, north: 41.311 };
  act(() => result.current.onViewport({ ...city, zoom: cameraLimits.maxZoom - 0.2 }));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  await act(async () => pending[0].resolve('nearby-cluster'));
  act(() => result.current.onMapMoveStart());
  act(() => result.current.onViewport({ ...city, zoom: cameraLimits.maxZoom }));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  expect(pending).toHaveLength(2);
  const queries = mocks.api.mock.calls
    .map(([path]) => String(path))
    .filter((path) => path.startsWith('/map/memories?'))
    .map((path) => new URLSearchParams(path.split('?')[1]).get('zoom'));
  expect(queries).toEqual([String(cameraLimits.maxZoom - 1), String(cameraLimits.maxZoom)]);
  await act(async () => pending[1].resolve('separate-pins'));
  expect(result.current.pins[0].id).toBe('separate-pins');
  act(() => result.current.onMapMoveStart());
  act(() => result.current.onViewport({ ...city, zoom: cameraLimits.maxZoom - 0.1 }));
  await act(async () => {
    await vi.advanceTimersByTimeAsync(110);
  });
  expect(pending).toHaveLength(2);
});

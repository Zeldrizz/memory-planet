// @vitest-environment jsdom
import { act, cleanup, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import type { MapConfig } from '../api/client';
import { searchPlaces, type Place } from './search';
import { usePlaceSearch } from './usePlaceSearch';

vi.mock('./search', () => ({ searchPlaces: vi.fn() }));
const find = vi.mocked(searchPlaces);
const config = { search: { endpoint: 'https://photon.komoot.io/api/' } } as MapConfig;
const focus = { current: { lon: 69.28, lat: 41.31, zoom: 12 } };
const cafe: Place = {
  id: 'photon:N:1',
  name: 'Bon!',
  detail: 'Кафе',
  lon: 69.28,
  lat: 41.31,
  kind: 'place',
  source: 'PHOTON',
  zoom: 16,
};
const found = { items: [cafe], partial: false };
function deferred() {
  let resolve!: (value: typeof found) => void;
  let reject!: (error: Error) => void;
  const promise = new Promise<typeof found>((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
}
async function pause(milliseconds: number) {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(milliseconds);
  });
}
beforeEach(() => {
  vi.useFakeTimers();
  find.mockReset();
  find.mockResolvedValue(found);
});
afterEach(() => {
  cleanup();
  vi.useRealTimers();
});

test('suggests after a 500ms pause, starting at three trimmed characters', async () => {
  const { result } = renderHook(() => usePlaceSearch(config, focus));
  act(() => result.current.changeQuery(' Бо '));
  await pause(700);
  expect(find).not.toHaveBeenCalled();
  act(() => result.current.changeQuery(' Бон '));
  await pause(499);
  expect(find).not.toHaveBeenCalled();
  await pause(1);
  expect(find).toHaveBeenCalledExactlyOnceWith(
    config,
    'Бон',
    expect.any(AbortSignal),
    focus.current,
  );
  expect(result.current.items).toEqual([cafe]);
  expect(result.current.query).toBe(' Бон ');
});

test('rapid typing restarts the timer and looks up only the latest text', async () => {
  const { result } = renderHook(() => usePlaceSearch(config, focus));
  act(() => result.current.changeQuery('Tash'));
  await pause(400);
  act(() => result.current.changeQuery('Tashkent'));
  await pause(400);
  expect(find).not.toHaveBeenCalled();
  await pause(100);
  expect(find).toHaveBeenCalledTimes(1);
  expect(find.mock.calls[0][1]).toBe('Tashkent');
});

test('manual submit runs immediately for two characters and cancels the pending timer', async () => {
  const { result } = renderHook(() => usePlaceSearch(config, focus));
  act(() => result.current.changeQuery('Бо'));
  await act(async () => {
    await result.current.submit();
  });
  expect(find).toHaveBeenCalledTimes(1);
  act(() => result.current.changeQuery('Бон'));
  await pause(100);
  await act(async () => {
    await result.current.submit();
  });
  await pause(700);
  expect(find).toHaveBeenCalledTimes(2);
});

test('manual submit reuses an automatic request already in flight', async () => {
  const pending = deferred();
  find.mockReturnValue(pending.promise);
  const { result } = renderHook(() => usePlaceSearch(config, focus));
  act(() => result.current.changeQuery('Бон'));
  await pause(500);
  await act(async () => {
    await result.current.submit();
  });
  expect(find).toHaveBeenCalledTimes(1);
  expect(result.current.searching).toBe(true);
  await act(async () => {
    pending.resolve(found);
  });
  expect(result.current.items).toEqual([cafe]);
});

test('editing aborts immediately and a late old response cannot replace the newer result', async () => {
  const old = deferred();
  find.mockReturnValueOnce(old.promise);
  const { result } = renderHook(() => usePlaceSearch(config, focus));
  act(() => result.current.changeQuery('Old'));
  await pause(500);
  const signal = find.mock.calls[0][2];
  act(() => result.current.changeQuery('New'));
  expect(signal.aborted).toBe(true);
  await pause(500);
  await act(async () => {
    old.resolve({ items: [{ ...cafe, name: 'Old' }], partial: false });
  });
  expect(result.current.items[0].name).toBe('Bon!');
  expect(result.current.searching).toBe(false);
});

test('clearing cancels pending suggestions and ignores errors from the previous request', async () => {
  const old = deferred();
  find.mockReturnValue(old.promise);
  const { result } = renderHook(() => usePlaceSearch(config, focus));
  act(() => result.current.changeQuery('Bon'));
  await pause(500);
  act(() => result.current.changeQuery(''));
  await act(async () => {
    old.reject(new Error('Late network failure'));
  });
  await pause(700);
  expect(find).toHaveBeenCalledTimes(1);
  expect(result.current.items).toEqual([]);
  expect(result.current.message).toBe('');
  expect(result.current.searching).toBe(false);
});

test('selection or Escape dismisses results and prevents them reopening until another edit', async () => {
  const { result } = renderHook(() => usePlaceSearch(config, focus));
  act(() => result.current.changeQuery('Bon'));
  await pause(500);
  act(() => result.current.dismiss());
  await pause(700);
  expect(result.current.items).toEqual([]);
  expect(result.current.query).toBe('Bon');
  expect(find).toHaveBeenCalledTimes(1);
  act(() => result.current.changeQuery('Bon!'));
  await pause(500);
  expect(find).toHaveBeenCalledTimes(2);
});

test('dismissing a pending timer or request never opens suggestions later', async () => {
  const old = deferred();
  find.mockReturnValue(old.promise);
  const { result } = renderHook(() => usePlaceSearch(config, focus));
  act(() => result.current.changeQuery('Bon'));
  act(() => result.current.dismiss());
  await pause(700);
  expect(find).not.toHaveBeenCalled();
  act(() => result.current.changeQuery('Bon!'));
  await pause(500);
  act(() => result.current.dismiss());
  await act(async () => {
    old.resolve(found);
  });
  expect(result.current.items).toEqual([]);
  expect(result.current.searching).toBe(false);
});

test('IME composition waits for confirmation, including manual submit', async () => {
  const { result } = renderHook(() => usePlaceSearch(config, focus));
  act(() => {
    result.current.changeComposition(true);
    result.current.changeQuery('東京駅');
  });
  await pause(700);
  await act(async () => {
    await result.current.submit();
  });
  expect(find).not.toHaveBeenCalled();
  act(() => result.current.changeComposition(false));
  await pause(500);
  expect(find).toHaveBeenCalledTimes(1);
});

test('an inactive search cancels work and resumes only when enabled again', async () => {
  const old = deferred();
  find.mockReturnValue(old.promise);
  const { result, rerender } = renderHook(({ enabled }) => usePlaceSearch(config, focus, enabled), {
    initialProps: { enabled: true },
  });
  act(() => result.current.changeQuery('Bon'));
  await pause(500);
  rerender({ enabled: false });
  expect(find.mock.calls[0][2].aborted).toBe(true);
  expect(result.current.searching).toBe(false);
  await act(async () => {
    old.resolve(found);
  });
  await pause(700);
  expect(result.current.items).toEqual([]);
  expect(find).toHaveBeenCalledTimes(1);
});

test('unmount cancels timers and requests without further provider calls', async () => {
  const first = renderHook(() => usePlaceSearch(config, focus));
  act(() => first.result.current.changeQuery('Bon'));
  first.unmount();
  await pause(700);
  expect(find).not.toHaveBeenCalled();
  const old = deferred();
  find.mockReturnValue(old.promise);
  const second = renderHook(() => usePlaceSearch(config, focus));
  act(() => second.result.current.changeQuery('Bon'));
  await pause(500);
  second.unmount();
  expect(find.mock.calls[0][2].aborted).toBe(true);
  await act(async () => {
    old.resolve(found);
  });
});

test('partial results and errors stay in the search status and clear on the next edit', async () => {
  find.mockResolvedValueOnce({ ...found, partial: true });
  const { result } = renderHook(() => usePlaceSearch(config, focus));
  act(() => result.current.changeQuery('Bon'));
  await pause(500);
  expect(result.current.items).toEqual([cafe]);
  expect(result.current.message).toContain('Часть поиска недоступна');
  act(() => result.current.changeQuery('Empty'));
  expect(result.current.message).toBe('');
  find.mockResolvedValueOnce({ items: [], partial: false });
  await pause(500);
  expect(result.current.message).toContain('Место не найдено');
  find.mockRejectedValueOnce(new Error('Offline'));
  act(() => result.current.changeQuery('Failed'));
  await pause(500);
  expect(result.current.message).toContain('Поиск мест временно недоступен');
});

test('an explicit submit-only provider setting keeps automatic requests disabled', async () => {
  const manual = { ...config, search: { ...config.search, on_submit_only: true } };
  const { result } = renderHook(() => usePlaceSearch(manual, focus));
  act(() => result.current.changeQuery('Bon'));
  await pause(700);
  expect(find).not.toHaveBeenCalled();
  await act(async () => {
    await result.current.submit();
  });
  expect(find).toHaveBeenCalledTimes(1);
});

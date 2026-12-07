// @vitest-environment jsdom
import { act, cleanup, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { api, type Operation } from '../api/client';
import { useOperationPolling } from './useOperationPolling';

vi.mock('../api/client', () => ({ api: vi.fn() }));

const pending = (id: string): Operation => ({
  id: 'memory',
  operation_id: id,
  owner: 'memories',
  privacy_state: 'APPLIED_PENDING_JOURNAL',
  effective: true,
});
const durable = (id: string): Operation => ({ ...pending(id), privacy_state: 'DURABLE' });
function deferred() {
  let resolve!: (operation: Operation) => void;
  const promise = new Promise<Operation>((complete) => {
    resolve = complete;
  });
  return { promise, resolve };
}
async function advance(milliseconds: number) {
  await act(() => vi.advanceTimersByTimeAsync(milliseconds));
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.mocked(api).mockReset();
});
afterEach(() => {
  cleanup();
  vi.useRealTimers();
});

describe('operation polling', () => {
  it('waits for a slow response and stops on durable confirmation', async () => {
    const response = deferred();
    vi.mocked(api).mockReturnValue(response.promise as never);
    const onUpdate = vi.fn();
    renderHook(() => useOperationPolling(pending('one'), onUpdate));
    await advance(10_000);
    expect(api).toHaveBeenCalledTimes(1);
    expect(api).toHaveBeenCalledWith('/operations/one?owner=memories', {
      signal: expect.any(AbortSignal),
    });
    await act(async () => response.resolve(durable('one')));
    expect(onUpdate).toHaveBeenCalledWith(durable('one'));
    await advance(10_000);
    expect(api).toHaveBeenCalledTimes(1);
  });

  it('waits before retrying a failed status read', async () => {
    vi.mocked(api).mockRejectedValueOnce(new Error('offline')).mockResolvedValue(durable('one'));
    const onUpdate = vi.fn();
    renderHook(() => useOperationPolling(pending('one'), onUpdate));
    await advance(2000);
    expect(onUpdate).not.toHaveBeenCalled();
    await advance(1999);
    expect(api).toHaveBeenCalledTimes(1);
    await advance(1);
    expect(onUpdate).toHaveBeenCalledWith(durable('one'));
  });

  it('aborts the old operation and ignores its late response after switching', async () => {
    const old = deferred();
    vi.mocked(api)
      .mockReturnValueOnce(old.promise as never)
      .mockResolvedValue(durable('two'));
    const onUpdate = vi.fn();
    const view = renderHook(({ operation }) => useOperationPolling(operation, onUpdate), {
      initialProps: { operation: pending('one') },
    });
    await advance(2000);
    const signal = vi.mocked(api).mock.calls[0][1]?.signal;
    view.rerender({ operation: pending('two') });
    expect(signal?.aborted).toBe(true);
    await act(async () => old.resolve(durable('one')));
    expect(onUpdate).not.toHaveBeenCalled();
    await advance(2000);
    expect(onUpdate).toHaveBeenCalledTimes(1);
    expect(onUpdate).toHaveBeenCalledWith(durable('two'));
  });

  it('cancels the previous owner when the same operation ID changes authority', async () => {
    const response = deferred();
    vi.mocked(api).mockReturnValue(response.promise as never);
    const view = renderHook(({ operation }) => useOperationPolling(operation, vi.fn()), {
      initialProps: { operation: pending('one') },
    });
    await advance(2000);
    const signal = vi.mocked(api).mock.calls[0][1]?.signal;
    view.rerender({ operation: { ...pending('one'), owner: 'media' } });
    expect(signal?.aborted).toBe(true);
    await advance(2000);
    expect(api).toHaveBeenLastCalledWith('/operations/one?owner=media', {
      signal: expect.any(AbortSignal),
    });
  });

  it('aborts on unmount without callbacks or another poll', async () => {
    const response = deferred();
    vi.mocked(api).mockReturnValue(response.promise as never);
    const onUpdate = vi.fn();
    const view = renderHook(() => useOperationPolling(pending('one'), onUpdate));
    await advance(2000);
    const signal = vi.mocked(api).mock.calls[0][1]?.signal;
    view.unmount();
    expect(signal?.aborted).toBe(true);
    await act(async () => response.resolve(pending('one')));
    await advance(10_000);
    expect(onUpdate).not.toHaveBeenCalled();
    expect(api).toHaveBeenCalledTimes(1);
  });

  it('does not poll absent or already durable operations', async () => {
    const view = renderHook(({ operation }) => useOperationPolling(operation, vi.fn()), {
      initialProps: { operation: null as Operation | null },
    });
    await advance(5000);
    view.rerender({ operation: durable('one') });
    await advance(5000);
    expect(api).not.toHaveBeenCalled();
  });
});

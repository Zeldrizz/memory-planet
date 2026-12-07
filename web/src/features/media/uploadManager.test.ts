// @vitest-environment jsdom
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { UploadManager } from './uploadManager';
import type { Upload, uploadFile } from './upload';

const file = (name: string) => new File(['photo'], name, { lastModified: 1 });
function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
}
let transfer: ReturnType<typeof vi.fn<typeof uploadFile>>;
let cancel: ReturnType<typeof vi.fn<(id: string) => Promise<void>>>;
let manager: UploadManager;
const done = {} as Upload;
beforeEach(() => {
  sessionStorage.clear();
  transfer = vi.fn();
  cancel = vi.fn(async () => {});
  manager = new UploadManager({ transfer, cancel });
  manager.setUser('owner');
});

describe('application upload lifecycle', () => {
  it('continues the batch without any gallery subscribers and releases completed files', async () => {
    const first = deferred<Upload>();
    const second = deferred<Upload>();
    transfer.mockReturnValueOnce(first.promise).mockReturnValueOnce(second.promise);
    const refresh = vi.fn();
    manager.onCompleted(refresh);
    const listener = vi.fn();
    const unsubscribe = manager.subscribe(listener);
    manager.enqueue('owner', 'memory', 'Album', [file('one.jpg'), file('two.jpg')]);
    unsubscribe();
    expect(transfer.mock.calls[0][3].aborted).toBe(false);
    first.resolve(done);
    await vi.waitFor(() => expect(transfer).toHaveBeenCalledTimes(2));
    expect(manager.getSnapshot()[0]).toMatchObject({ completed: 1, total: 2, status: 'uploading' });
    second.resolve(done);
    await vi.waitFor(() => expect(manager.getSnapshot()).toEqual([]));
    expect(refresh.mock.calls).toEqual([['memory'], ['memory']]);
    expect(transfer.mock.calls.every((call) => !call[3].aborted)).toBe(true);
  });

  it('does not advance an aborted file and lets another memory upload while it is paused', async () => {
    transfer.mockImplementationOnce(
      (_file, _memory, _user, signal) =>
        new Promise((_resolve, reject) => {
          signal.addEventListener('abort', () => reject(signal.reason), { once: true });
        }),
    );
    const other = deferred<Upload>();
    const resumed = deferred<Upload>();
    transfer.mockReturnValueOnce(other.promise).mockReturnValueOnce(resumed.promise);
    manager.enqueue('owner', 'one', 'First', [file('one.jpg')]);
    manager.enqueue('owner', 'two', 'Second', [file('two.jpg')]);
    manager.pause('one');
    await vi.waitFor(() => expect(transfer).toHaveBeenCalledTimes(2));
    expect(transfer.mock.calls[1][1]).toBe('two');
    expect(manager.getSnapshot().find((batch) => batch.memoryID === 'one')).toMatchObject({
      status: 'paused',
      completed: 0,
    });
    manager.resume('one');
    expect(transfer).toHaveBeenCalledTimes(2);
    other.resolve(done);
    await vi.waitFor(() => expect(transfer).toHaveBeenCalledTimes(3));
    expect(transfer.mock.calls[2][0]).toBe(transfer.mock.calls[0][0]);
    resumed.resolve(done);
    await vi.waitFor(() => expect(manager.getSnapshot()).toEqual([]));
  });

  it('keeps files for retry after a network error and accepts new files in the same queue', async () => {
    const retry = deferred<Upload>();
    const last = deferred<Upload>();
    transfer
      .mockRejectedValueOnce(new Error('network'))
      .mockReturnValueOnce(retry.promise)
      .mockReturnValueOnce(last.promise);
    manager.enqueue('owner', 'memory', 'Album', [file('one.jpg')]);
    await vi.waitFor(() => expect(manager.getSnapshot()[0].status).toBe('failed'));
    manager.enqueue('owner', 'memory', 'Album', [file('two.jpg')]);
    expect(transfer).toHaveBeenCalledTimes(1);
    manager.resume('memory');
    await vi.waitFor(() => expect(transfer).toHaveBeenCalledTimes(2));
    retry.resolve(done);
    await vi.waitFor(() => expect(transfer).toHaveBeenCalledTimes(3));
    last.resolve(done);
    await vi.waitFor(() => expect(manager.getSnapshot()).toEqual([]));
  });

  it('cancels the known server session and drops only that batch, without uploading queued files', async () => {
    transfer.mockImplementationOnce((_file, _memory, _user, signal, _progress, session) => {
      session('session-one');
      return new Promise((_resolve, reject) =>
        signal.addEventListener('abort', () => reject(signal.reason), { once: true }),
      );
    });
    manager.enqueue('owner', 'memory', 'Album', [file('one.jpg'), file('two.jpg')]);
    await manager.cancel('memory');
    expect(cancel).toHaveBeenCalledWith('session-one');
    expect(transfer.mock.calls[0][3].aborted).toBe(true);
    expect(manager.getSnapshot()).toEqual([]);
    expect(transfer).toHaveBeenCalledTimes(1);
  });

  it('preserves a creation key when cancellation happens before a session response', async () => {
    const unknown = deferred<Upload>();
    transfer.mockReturnValue(unknown.promise);
    const selected = file('one.jpg');
    const key = 'memoryplanet:upload:owner:memory:one.jpg:5:1';
    sessionStorage.setItem(key, '{"key":"creation"}');
    manager.enqueue('owner', 'memory', 'Album', [selected]);
    await manager.cancel('memory');
    expect(cancel).not.toHaveBeenCalled();
    expect(sessionStorage.getItem(key)).toBe('{"key":"creation"}');
    unknown.resolve(done);
  });

  it('aborts and clears on account change; late callbacks cannot reach the new account', async () => {
    const old = deferred<Upload>();
    const next = deferred<Upload>();
    transfer.mockReturnValueOnce(old.promise).mockReturnValueOnce(next.promise);
    const completed = vi.fn();
    manager.onCompleted(completed);
    manager.enqueue('owner', 'old', 'Private', [file('private.jpg')]);
    const call = transfer.mock.calls[0];
    manager.setUser('friend');
    expect(call[3].aborted).toBe(true);
    expect(manager.getSnapshot()).toEqual([]);
    expect(() => manager.enqueue('owner', 'old', 'Private', [file('private.jpg')])).toThrow();
    manager.enqueue('friend', 'new', 'New', [file('new.jpg')]);
    call[4]({ file: 'private.jpg', bytes: 5, total: 5, phase: 'Передаём файл' });
    old.resolve(done);
    await vi.waitFor(() => expect(transfer).toHaveBeenCalledTimes(2));
    expect(completed).not.toHaveBeenCalled();
    expect(manager.getSnapshot().map((batch) => batch.memoryID)).toEqual(['new']);
    next.resolve(done);
    await vi.waitFor(() => expect(manager.getSnapshot()).toEqual([]));
    expect(completed.mock.calls).toEqual([['new']]);
  });
});

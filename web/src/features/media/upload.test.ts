// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest';
import { api, APIError } from '../../api/client';
import { uploadFile, uploadArchive, clearUploadResume } from './upload';
import { putUploadPart } from './uploadTransport';
import { webcrypto } from 'node:crypto';
import { File as NodeFile } from 'node:buffer';

vi.mock('../../api/client', async (original) => ({
  ...(await original<typeof import('../../api/client')>()),
  api: vi.fn(),
}));
vi.mock('./uploadTransport', () => ({ putUploadPart: vi.fn() }));
const put = vi.mocked(putUploadPart);
const request = vi.mocked(api);
// jsdom's File omits arrayBuffer; use the standard Node implementation.
const file = new NodeFile(['photo'], 'camera.jpg', {
  type: 'image/jpeg',
  lastModified: 1,
}) as unknown as File;
const memory = { id: 'memory', owner_id: 'owner' };
const send = () =>
  uploadFile(file, memory, 'owner', new AbortController().signal, vi.fn(), vi.fn());
const key = (index: number) => request.mock.calls[index][1]?.key;
afterEach(() => {
  sessionStorage.clear();
  vi.resetAllMocks();
  vi.unstubAllGlobals();
});

describe('upload admission retries', () => {
  it('binds the initial request and unknown-outcome receipt to the full file digest', async () => {
    request.mockRejectedValue(new APIError(503, 'dependency_unavailable'));
    await expect(send()).rejects.toMatchObject({ status: 503 });
    const expected = Buffer.from(
      await webcrypto.subtle.digest('SHA-256', new TextEncoder().encode('photo')),
    ).toString('hex');
    expect(request.mock.calls[0][1]?.body).toMatchObject({ expected_sha256: expected });
    expect(JSON.parse(sessionStorage.getItem(Object.keys(sessionStorage)[0])!)).toMatchObject({
      sha256: expected,
    });
  });

  it('rejects another file with identical name, size and timestamp before reusing a request key', async () => {
    request.mockRejectedValue(new APIError(503, 'dependency_unavailable'));
    await expect(send()).rejects.toMatchObject({ status: 503 });
    const before = sessionStorage.getItem(Object.keys(sessionStorage)[0]);
    const other = new NodeFile(['other'], 'camera.jpg', {
      type: 'image/jpeg',
      lastModified: 1,
    }) as unknown as File;
    await expect(
      uploadFile(other, memory, 'owner', new AbortController().signal, vi.fn(), vi.fn()),
    ).rejects.toMatchObject({ code: 'idempotency_conflict' });
    expect(request).toHaveBeenCalledTimes(1);
    expect(sessionStorage.getItem(Object.keys(sessionStorage)[0])).toBe(before);
  });

  it('makes no API request or reservation after cancellation during the file read', async () => {
    const controller = new AbortController();
    const interrupted = {
      name: 'camera.jpg',
      size: 5,
      type: 'image/jpeg',
      lastModified: 1,
      slice: () => ({
        arrayBuffer: async () => {
          controller.abort();
          return new Uint8Array(5).buffer;
        },
      }),
    } as File;
    await expect(
      uploadFile(interrupted, memory, 'owner', controller.signal, vi.fn(), vi.fn()),
    ).rejects.toMatchObject({ name: 'AbortError' });
    expect(request).not.toHaveBeenCalled();
    expect(sessionStorage.length).toBe(0);
  });
  it.each(['payload_too_large', 'quota_exceeded', 'rate_limited'])(
    'starts a new admission after a definitive %s rejection',
    async (code) => {
      request.mockRejectedValueOnce(new APIError(413, code));
      await expect(send()).rejects.toMatchObject({ code });
      expect(sessionStorage.length).toBe(0);
      request.mockRejectedValueOnce(new APIError(503, 'dependency_unavailable'));
      await expect(send()).rejects.toMatchObject({ status: 503 });
      expect(key(1)).not.toBe(key(0));
    },
  );
  it('retains the creation key when an outcome is unknown', async () => {
    request.mockRejectedValue(new APIError(503, 'dependency_unavailable'));
    await expect(send()).rejects.toMatchObject({ status: 503 });
    await expect(send()).rejects.toMatchObject({ status: 503 });
    expect(key(1)).toBe(key(0));
    expect(sessionStorage.length).toBe(1);
  });
  it('recovers once from a cached old size-policy rejection', async () => {
    request.mockRejectedValueOnce(new APIError(503, 'dependency_unavailable'));
    await expect(send()).rejects.toMatchObject({ status: 503 });
    request.mockRejectedValueOnce(new APIError(413, 'payload_too_large'));
    request.mockRejectedValueOnce(new APIError(503, 'dependency_unavailable'));
    await expect(send()).rejects.toMatchObject({ status: 503 });
    expect(request).toHaveBeenCalledTimes(3);
    expect(key(1)).toBe(key(0));
    expect(key(2)).not.toBe(key(0));
  });
});

describe('owner-qualified resume receipts', () => {
  it('adopts an own-account legacy creation receipt without changing its idempotency key', async () => {
    const old = 'memoryplanet:upload:owner:memory:camera.jpg:5:1';
    sessionStorage.setItem(old, JSON.stringify({ key: 'original-creation' }));
    request.mockRejectedValue(new APIError(503, 'dependency_unavailable'));
    await expect(send()).rejects.toMatchObject({ status: 503 });
    expect(request.mock.calls[0][1]?.key).toBe('original-creation');
    expect(sessionStorage.getItem(old)).toBeNull();
    expect(Object.keys(sessionStorage)).toEqual([
      'memoryplanet:upload:owner:v2:memory/owner/memory:camera.jpg:5:1',
    ]);
  });

  it('never adopts an editor personal receipt for a shared storage owner, and logout clears both', async () => {
    const old = 'memoryplanet:upload:editor:memory:camera.jpg:5:1';
    const receipt = JSON.stringify({ key: 'personal-creation', upload_id: 'personal-upload' });
    sessionStorage.setItem(old, receipt);
    request.mockRejectedValue(new APIError(503, 'dependency_unavailable'));
    await expect(
      uploadFile(
        file,
        { id: 'memory', owner_id: 'album-owner' },
        'editor',
        new AbortController().signal,
        vi.fn(),
        vi.fn(),
      ),
    ).rejects.toMatchObject({ status: 503 });
    expect(request.mock.calls[0][0]).toBe('/memories/memory/uploads?owner_id=album-owner');
    expect(request.mock.calls[0][1]?.key).not.toBe('personal-creation');
    expect(sessionStorage.getItem(old)).toBe(receipt);
    clearUploadResume('editor');
    expect(sessionStorage.length).toBe(0);
  });
});

describe('multipart transfer', () => {
  const makeFile = () => {
    const content = new Uint8Array([1, 2, 3, 4, 5, 6, 7]);
    return {
      name: 'clip.mp4',
      size: 7,
      lastModified: 2,
      type: 'video/mp4',
      slice: (from: number, to: number) => ({
        arrayBuffer: async () => content.slice(from, to).buffer,
      }),
    } as File;
  };
  const prepare = () => {
    vi.stubGlobal('crypto', webcrypto);
    request.mockImplementation(async (path, options) => {
      const pathname = new URL(path, 'https://memoryplanet.test').pathname;
      if (pathname.endsWith('/uploads')) {
        return {
          upload_id: 'session',
          state: 'UPLOADING',
          part_size: 2,
          part_count: 4,
          parts: [],
        } as never;
      }
      if (pathname.endsWith('/part-urls')) {
        const body = options?.body as { parts: { part_number: number }[] };
        return {
          parts: body.parts.map((part) => ({
            ...part,
            url: 'https://storage.invalid/' + part.part_number,
            headers: {},
          })),
        } as never;
      }
      if (pathname.endsWith('/complete')) {
        return undefined as never;
      }
      throw new Error('Unexpected API call');
    });
  };
  it('keeps the album storage owner on every API request when an editor uploads', async () => {
    prepare();
    put.mockResolvedValue('receipt');
    await uploadFile(
      makeFile(),
      { id: 'memory', owner_id: 'album-owner' },
      'editor',
      new AbortController().signal,
      vi.fn(),
      vi.fn(),
    );
    expect(request.mock.calls.length).toBeGreaterThan(2);
    for (const [path] of request.mock.calls) {
      expect(new URL(path, 'https://memoryplanet.test').searchParams.get('owner_id')).toBe(
        'album-owner',
      );
    }
  });

  it('resumes and polls a shared upload on its original storage owner', async () => {
    prepare();
    const normal = request.getMockImplementation()!;
    let reads = 0;
    request.mockImplementation(async (path, options) => {
      if (new URL(path, 'https://memoryplanet.test').pathname === '/uploads/resumed') {
        reads++;
        return {
          upload_id: 'resumed',
          state: reads === 1 ? 'INITIALIZING' : 'UPLOADING',
          part_size: 7,
          part_count: 1,
          parts: [],
        } as never;
      }
      return normal(path, options);
    });
    sessionStorage.setItem(
      'memoryplanet:upload:editor:v2:memory/album-owner/memory:clip.mp4:7:2',
      JSON.stringify({ key: 'original-creation', upload_id: 'resumed' }),
    );
    put.mockResolvedValue('receipt');
    await uploadFile(
      makeFile(),
      { id: 'memory', owner_id: 'album-owner' },
      'editor',
      new AbortController().signal,
      vi.fn(),
      vi.fn(),
    );
    expect(reads).toBe(2);
    expect(request.mock.calls[0][0]).toBe('/uploads/resumed?owner_id=album-owner');
    expect(
      request.mock.calls.every(
        ([path]) =>
          new URL(path, 'https://memoryplanet.test').searchParams.get('owner_id') === 'album-owner',
      ),
    ).toBe(true);
    expect(sessionStorage.length).toBe(0);
  });

  it('requests a fresh signature for the same part after a failed PUT', async () => {
    prepare();
    const normal = request.getMockImplementation()!;
    request.mockImplementation(async (path, options) => {
      if (new URL(path, 'https://memoryplanet.test').pathname.endsWith('/part-urls')) {
        const { parts } = options?.body as { parts: { part_number: number }[] };
        if (parts.length === 1 && parts[0].part_number === 1) {
          return {
            parts: [{ part_number: 1, url: 'https://storage.invalid/1-renewed', headers: {} }],
          } as never;
        }
      }
      return normal(path, options);
    });
    put.mockRejectedValueOnce(new Error('expired signature')).mockResolvedValue('receipt');
    await uploadFile(makeFile(), memory, 'owner', new AbortController().signal, vi.fn(), vi.fn());
    const signingCalls = request.mock.calls.filter(([path]) => path.includes('/part-urls'));
    const first = signingCalls[0][1]?.body as { parts: unknown[] };
    expect(signingCalls).toHaveLength(3);
    expect(signingCalls[1][1]?.body).toEqual({ parts: [first.parts[0]] });
    expect(put.mock.calls.map(([url]) => url)).toEqual([
      'https://storage.invalid/1',
      'https://storage.invalid/2',
      'https://storage.invalid/3',
      'https://storage.invalid/1-renewed',
      'https://storage.invalid/4',
    ]);
  });

  it('keeps archive imports in the signed-in account and does not change signed object URLs', async () => {
    prepare();
    const normal = request.getMockImplementation()!;
    request.mockImplementation(async (path, options) => {
      if (new URL(path, 'https://memoryplanet.test').pathname === '/archives/imports') {
        return {
          upload: {
            upload_id: 'archive-upload',
            state: 'UPLOADING',
            part_size: 7,
            part_count: 1,
            parts: [],
          },
        } as never;
      }
      return normal(path, options);
    });
    put.mockResolvedValue('receipt');
    await uploadArchive(makeFile(), 'editor', new AbortController().signal, vi.fn(), vi.fn());
    for (const [path] of request.mock.calls) {
      expect(new URL(path, 'https://memoryplanet.test').searchParams.get('owner_id')).toBe(
        'editor',
      );
    }
    expect(put.mock.calls[0][0]).toBe('https://storage.invalid/1');
  });

  it('rejects a resumed server receipt for another digest before sending any bytes', async () => {
    prepare();
    request.mockResolvedValue({
      upload_id: 'session',
      state: 'STORED',
      expected_sha256: 'a'.repeat(64),
      parts: [],
    } as never);
    sessionStorage.setItem(
      'memoryplanet:upload:owner:v2:memory/owner/memory:clip.mp4:7:2',
      JSON.stringify({ key: 'original-creation', upload_id: 'session' }),
    );
    await expect(
      uploadFile(makeFile(), memory, 'owner', new AbortController().signal, vi.fn(), vi.fn()),
    ).rejects.toMatchObject({ code: 'idempotency_conflict' });
    expect(put).not.toHaveBeenCalled();
    expect(request).toHaveBeenCalledTimes(1);
    expect(sessionStorage.length).toBe(1);
  });

  it('bounds parallel buffers, reports intermediate bytes and completes in file order', async () => {
    prepare();
    const finish = new Map<number, () => void>();
    let active = 0;
    let peak = 0;
    put.mockImplementation(
      (url, _headers, data, _signal, progress) =>
        new Promise((resolve) => {
          active++;
          peak = Math.max(peak, active);
          const number = Number(url.split('/').pop());
          progress(1);
          finish.set(number, () => {
            active--;
            progress(data.byteLength);
            resolve('receipt-' + number);
          });
        }),
    );
    const progress = vi.fn();
    const pending = uploadFile(
      makeFile(),
      memory,
      'owner',
      new AbortController().signal,
      progress,
      vi.fn(),
    );
    await vi.waitFor(() => expect(finish.size).toBe(3));
    expect(peak).toBe(3);
    expect(progress.mock.calls.some(([value]) => value.bytes > 0 && value.bytes < 6)).toBe(true);
    finish.get(3)!();
    finish.get(1)!();
    finish.get(2)!();
    await vi.waitFor(() => expect(finish.size).toBe(4));
    finish.get(4)!();
    await pending;
    const completion = request.mock.calls.find(([path]) =>
      new URL(path, 'https://memoryplanet.test').pathname.endsWith('/complete'),
    )![1]!.body as {
      parts: { part_number: number; etag: string }[];
      expected_sha256: string;
    };
    expect(completion.parts.map((part) => part.part_number)).toEqual([1, 2, 3, 4]);
    expect(completion.parts[2].etag).toBe('receipt-3');
    const digest = await webcrypto.subtle.digest('SHA-256', new Uint8Array([1, 2, 3, 4, 5, 6, 7]));
    expect(completion.expected_sha256).toBe(Buffer.from(digest).toString('hex'));
    expect(request.mock.calls[0][1]?.body).toMatchObject({
      expected_sha256: completion.expected_sha256,
    });
    expect(sessionStorage.length).toBe(0);
  });
  it('cancels active PUTs and never completes an interrupted upload', async () => {
    prepare();
    const controller = new AbortController();
    const signals: AbortSignal[] = [];
    put.mockImplementation(
      (_url, _headers, _data, signal) =>
        new Promise((_resolve, reject) => {
          signals.push(signal);
          signal.addEventListener('abort', () => reject(signal.reason), {
            once: true,
          });
        }),
    );
    const pending = uploadFile(makeFile(), memory, 'owner', controller.signal, vi.fn(), vi.fn());
    const rejection = expect(pending).rejects.toMatchObject({
      name: 'AbortError',
    });
    await vi.waitFor(() => expect(signals.length).toBe(3));
    controller.abort();
    await rejection;
    expect(signals.every((signal) => signal.aborted)).toBe(true);
    expect(
      request.mock.calls.some(([path]) =>
        new URL(path, 'https://memoryplanet.test').pathname.endsWith('/complete'),
      ),
    ).toBe(false);
    expect(sessionStorage.length).toBe(1);
  });
  it('retries only the failed part and retains successful sibling receipts', async () => {
    prepare();
    const attempts = new Map<string, number>();
    put.mockImplementation(async (url) => {
      const count = (attempts.get(url) ?? 0) + 1;
      attempts.set(url, count);
      if (url.endsWith('/2') && count === 1) {
        throw new Error('Temporary network failure');
      }
      return 'receipt-' + url.split('/').pop();
    });
    await uploadFile(makeFile(), memory, 'owner', new AbortController().signal, vi.fn(), vi.fn());
    expect([...attempts.values()].sort()).toEqual([1, 1, 1, 2]);
    expect(
      request.mock.calls.filter(([path]) =>
        new URL(path, 'https://memoryplanet.test').pathname.endsWith('/complete'),
      ),
    ).toHaveLength(1);
  });
});

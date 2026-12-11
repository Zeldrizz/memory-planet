// @vitest-environment jsdom
import { afterEach, expect, it, vi } from 'vitest';
import { putUploadPart } from './uploadTransport';
class Request {
  static last: Request;
  upload: { onprogress?: (event: { loaded: number }) => void } = {};
  status = 200;
  etag: string | null = 'receipt';
  withCredentials = false;
  timeout = 0;
  onload = () => {};
  onerror = () => {};
  ontimeout = () => {};
  onabort = () => {};
  open = vi.fn();
  setRequestHeader = vi.fn();
  send = vi.fn();
  abort = vi.fn(() => this.onabort());
  getResponseHeader = () => this.etag;
  constructor() {
    Request.last = this;
  }
}
afterEach(() => vi.unstubAllGlobals());
const start = (controller = new AbortController(), progress = vi.fn()) => {
  vi.stubGlobal('XMLHttpRequest', Request);
  return putUploadPart(
    'https://storage.invalid/part',
    { 'X-Signed': 'yes' },
    new ArrayBuffer(100),
    controller.signal,
    progress,
  );
};
it('reports bytes while a part is still in flight and requires its receipt', async () => {
  const progress = vi.fn();
  const pending = start(undefined, progress);
  Request.last.upload.onprogress?.({ loaded: 25 });
  expect(progress).toHaveBeenCalledWith(25);
  expect(Request.last.withCredentials).toBe(false);
  expect(Request.last.setRequestHeader).toHaveBeenCalledWith('X-Signed', 'yes');
  Request.last.onload();
  await expect(pending).resolves.toBe('receipt');
});
it.each(['http', 'receipt', 'timeout', 'network'])('rejects %s failures', async (kind) => {
  const pending = start();
  if (kind === 'http') {
    Request.last.status = 503;
  }
  if (kind === 'receipt') {
    Request.last.etag = null;
  }
  if (kind === 'timeout') {
    Request.last.ontimeout();
  } else if (kind === 'network') {
    Request.last.onerror();
  } else {
    Request.last.onload();
  }
  await expect(pending).rejects.toBeInstanceOf(Error);
});
it('aborts the network request with the caller', async () => {
  const controller = new AbortController();
  const pending = start(controller);
  controller.abort();
  await expect(pending).rejects.toMatchObject({ name: 'AbortError' });
  expect(Request.last.abort).toHaveBeenCalledOnce();
});
it('never starts an already cancelled request', async () => {
  const controller = new AbortController();
  controller.abort();
  await expect(start(controller)).rejects.toMatchObject({ name: 'AbortError' });
});

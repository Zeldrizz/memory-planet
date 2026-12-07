// XHR exposes upload progress; fetch only reports completion of the entire part.
// Cross-origin storage requests omit credentials. On a same-origin storage
// proxy, browsers still send host cookies; the edge must strip them before S3.
export function putUploadPart(
  url: string,
  headers: Record<string, string>,
  data: ArrayBuffer,
  signal: AbortSignal,
  progress: (bytes: number) => void,
): Promise<string> {
  return new Promise((resolve, reject) => {
    signal.throwIfAborted();
    const request = new XMLHttpRequest();
    const cleanup = () => signal.removeEventListener('abort', abort);
    const fail = (error: unknown) => {
      cleanup();
      reject(error);
    };
    const abort = () => request.abort();
    request.open('PUT', url);
    request.withCredentials = false;
    for (const [name, value] of Object.entries(headers)) {
      request.setRequestHeader(name, value);
    }
    request.upload.onprogress = (event) => progress(Math.min(event.loaded, data.byteLength));
    request.onload = () => {
      const etag = request.getResponseHeader('ETag');
      if (request.status < 200 || request.status >= 300) {
        fail(new Error('storage rejected upload'));
        return;
      }
      if (!etag) {
        fail(new Error('storage receipt missing'));
        return;
      }
      cleanup();
      resolve(etag);
    };
    request.onerror = () => fail(new Error('storage network error'));
    request.ontimeout = () => fail(new Error('storage upload timed out'));
    request.onabort = () => fail(signal.reason ?? new DOMException('Upload aborted', 'AbortError'));
    signal.addEventListener('abort', abort, { once: true });
    if (signal.aborted) {
      cleanup();
      reject(signal.reason);
      return;
    }
    request.send(data);
  });
}

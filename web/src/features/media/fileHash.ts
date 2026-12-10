import { createSHA256 } from 'hash-wasm';

// Keep preprocessing memory bounded even for a video much larger than RAM.
const HASH_CHUNK_BYTES = 8 * 1024 * 1024;

export async function hashFile(file: Blob, signal: AbortSignal): Promise<string> {
  signal.throwIfAborted();
  const hash = await createSHA256();
  hash.init();
  for (let from = 0; from < file.size; from += HASH_CHUNK_BYTES) {
    signal.throwIfAborted();
    const to = Math.min(from + HASH_CHUNK_BYTES, file.size);
    const data = await file.slice(from, to).arrayBuffer();
    signal.throwIfAborted();
    if (data.byteLength !== to - from) {
      throw new Error('incomplete file read');
    }
    hash.update(new Uint8Array(data));
  }
  signal.throwIfAborted();
  return hash.digest('hex');
}

import { createHash } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { hashFile } from './fileHash';

describe('full file digest', () => {
  it('reads bounded chunks in order and hashes every byte', async () => {
    const size = 8 * 1024 * 1024 + 3;
    const reads: [number, number][] = [];
    const file = {
      size,
      slice: (from: number, to: number) => ({
        arrayBuffer: async () => {
          reads.push([from, to]);
          return new Uint8Array(to - from).buffer;
        },
      }),
    } as Blob;
    expect(await hashFile(file, new AbortController().signal)).toBe(
      createHash('sha256').update(new Uint8Array(size)).digest('hex'),
    );
    expect(reads).toEqual([
      [0, 8 * 1024 * 1024],
      [8 * 1024 * 1024, size],
    ]);
  });

  it('does not read a file for an already cancelled request', async () => {
    const controller = new AbortController();
    controller.abort();
    const file = {
      get size(): number {
        throw new Error('must not inspect file');
      },
    } as Blob;
    await expect(hashFile(file, controller.signal)).rejects.toMatchObject({ name: 'AbortError' });
  });

  it('refuses a short read instead of admitting a digest of incomplete bytes', async () => {
    const file = {
      size: 8,
      slice: () => ({ arrayBuffer: async () => new Uint8Array(7).buffer }),
    } as Blob;
    await expect(hashFile(file, new AbortController().signal)).rejects.toThrow(
      'incomplete file read',
    );
  });
});

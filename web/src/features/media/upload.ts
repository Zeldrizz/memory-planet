import { hashFile } from './fileHash';
import { api, APIError } from '../../api/client';
import { putUploadPart } from './uploadTransport';
import { ownedPath, resourceKey, type ResourceRef } from '../../api/owner';

interface Part {
  part_number: number;
  bytes: number;
  sha256: string;
  etag: string;
}
export interface Upload {
  import_id?: string;
  upload_id: string;
  asset_id: string;
  state: string;
  part_size: number;
  part_count: number;
  expected_bytes: number;
  expected_sha256?: string;
  parts: Part[];
}
interface SignedPart {
  part_number: number;
  url: string;
  headers: Record<string, string>;
}
export interface UploadProgress {
  file: string;
  bytes: number;
  total: number;
  phase: string;
}
const sleep = (ms: number, signal: AbortSignal) =>
  new Promise<void>((resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason);
      return;
    }
    const stop = () => {
      clearTimeout(timer);
      reject(signal.reason);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', stop);
      resolve();
    }, ms);
    signal.addEventListener('abort', stop, { once: true });
  });
const hex = (bytes: ArrayBuffer) =>
  Array.from(new Uint8Array(bytes), (value) => value.toString(16).padStart(2, '0')).join('');

type UploadTarget = { kind: 'memory'; memory: ResourceRef } | { kind: 'archive'; ownerID: string };

function targetOwner(target: UploadTarget): string {
  return target.kind === 'memory' ? target.memory.owner_id : target.ownerID;
}

function resumeKey(file: File, target: UploadTarget, userID: string) {
  const scope =
    target.kind === 'memory'
      ? 'memory/' + resourceKey(target.memory)
      : 'archive/' + encodeURIComponent(target.ownerID);
  return `memoryplanet:upload:${userID}:v2:${scope}:${file.name}:${file.size}:${file.lastModified}`;
}

function legacyResumeKey(file: File, target: UploadTarget, userID: string) {
  // An ownerless receipt can be adopted only for verified own-account storage.
  // A shared album must never inherit an editor's old personal reservation.
  if (targetOwner(target) !== userID) {
    return;
  }
  const scope = target.kind === 'memory' ? target.memory.id : 'archive-import';
  return `memoryplanet:upload:${userID}:${scope}:${file.name}:${file.size}:${file.lastModified}`;
}

export function clearFileUploadResume(file: File, memory: ResourceRef, userID: string) {
  const target: UploadTarget = { kind: 'memory', memory };
  sessionStorage.removeItem(resumeKey(file, target, userID));
  const legacy = legacyResumeKey(file, target, userID);
  if (legacy) {
    sessionStorage.removeItem(legacy);
  }
}

export async function uploadFile(
  file: File,
  memory: ResourceRef,
  userID: string,
  signal: AbortSignal,
  progress: (value: UploadProgress) => void,
  onSession: (id: string) => void,
): Promise<Upload> {
  return transfer(file, { kind: 'memory', memory }, userID, signal, progress, onSession);
}
export async function uploadArchive(
  file: File,
  userID: string,
  signal: AbortSignal,
  progress: (value: UploadProgress) => void,
  onSession: (id: string) => void,
): Promise<Upload> {
  return transfer(file, { kind: 'archive', ownerID: userID }, userID, signal, progress, onSession);
}
interface Resume {
  key: string;
  upload_id?: string;
  sha256?: string;
}
async function transfer(
  file: File,
  target: UploadTarget,
  userID: string,
  signal: AbortSignal,
  progress: (value: UploadProgress) => void,
  onSession: (id: string) => void,
): Promise<Upload> {
  progress({ file: file.name, bytes: 0, total: file.size, phase: 'Проверяем файл' });
  const expectedSHA256 = await hashFile(file, signal);
  const storageKey = resumeKey(file, target, userID);
  const ownerID = targetOwner(target);
  let upload: Upload;
  let previous = sessionStorage.getItem(storageKey);
  const legacy = legacyResumeKey(file, target, userID);
  if (previous === null && legacy) {
    previous = sessionStorage.getItem(legacy);
    if (previous !== null) {
      sessionStorage.setItem(storageKey, previous);
      sessionStorage.removeItem(legacy);
    }
  }
  let resume: Resume;
  try {
    resume = previous?.startsWith('{')
      ? (JSON.parse(previous) as Resume)
      : { key: crypto.randomUUID(), upload_id: previous ?? undefined };
  } catch {
    resume = { key: crypto.randomUUID() };
  }
  if (typeof resume.key !== 'string') {
    resume = { key: crypto.randomUUID() };
  }
  // Name/size/mtime are only a lookup hint. Bind unknown outcomes to bytes
  // before making a request, including a retry after the creation response was lost.
  if (resume.sha256 && resume.sha256 !== expectedSHA256) {
    throw new APIError(409, 'idempotency_conflict');
  }
  resume.sha256 = expectedSHA256;
  // Persist the creation key before the request: a lost response must not create
  // another upload reservation when the same file is selected again.
  sessionStorage.setItem(storageKey, JSON.stringify(resume));
  if (resume.upload_id) {
    try {
      upload = await api<Upload>(
        ownedPath('/uploads/' + encodeURIComponent(resume.upload_id), ownerID),
        { signal },
      );
    } catch (error) {
      if (!(error instanceof APIError && [404, 410].includes(error.status))) {
        throw error;
      }
      sessionStorage.removeItem(storageKey);
      return transfer(file, target, userID, signal, progress, onSession);
    }
  } else {
    // MediaRecorder can return unquoted codec lists (vp8,opus), which are not
    // valid MIME parameters. Scheduling needs only the base media type; the
    // worker independently verifies the bytes and codecs.
    const options = {
      method: 'POST',
      body: {
        filename: file.name,
        expected_bytes: file.size,
        expected_sha256: expectedSHA256,
        declared_mime: file.type.split(';', 1)[0].trim() || 'application/octet-stream',
      },
      signal,
      key: resume.key,
    };
    try {
      if (target.kind === 'archive') {
        upload = (await api<{ upload: Upload }>(ownedPath('/archives/imports', ownerID), options))
          .upload;
      } else {
        upload = await api<Upload>(
          ownedPath('/memories/' + encodeURIComponent(target.memory.id) + '/uploads', ownerID),
          options,
        );
      }
    } catch (error) {
      // A definitive admission rejection must not pin every later retry to the
      // same rejected reservation after space or server policy has changed.
      // Unknown outcomes keep their key so a lost response cannot duplicate it.
      if (
        error instanceof APIError &&
        [
          'payload_too_large',
          'quota_exceeded',
          'rate_limited',
          'validation_failed',
          'invalid_request',
          'state_conflict',
        ].includes(error.code)
      ) {
        sessionStorage.removeItem(storageKey);
        if (previous && error.code === 'payload_too_large') {
          return transfer(file, target, userID, signal, progress, onSession);
        }
      }
      throw error;
    }
    resume.upload_id = upload.upload_id;
    sessionStorage.setItem(storageKey, JSON.stringify(resume));
  }
  // Historic sessions may omit the hash; their retained part checks still
  // protect resumption. A declared digest can never select another file.
  if (upload.expected_sha256 && upload.expected_sha256 !== expectedSHA256) {
    throw new APIError(409, 'idempotency_conflict');
  }
  onSession(upload.upload_id);
  const id = upload.upload_id;
  const update = (bytes: number, phase: string) =>
    progress({ file: file.name, bytes, total: file.size, phase });
  update(0, 'Подготавливаем загрузку');
  const start = Date.now();
  while (upload.state === 'INITIALIZING') {
    if (Date.now() - start > 30000) {
      throw new Error('upload initialization pending');
    }
    await sleep(350, signal);
    upload = await api<Upload>(ownedPath('/uploads/' + encodeURIComponent(id), ownerID), {
      signal,
    });
  }
  if (upload.state === 'STORED' || upload.state === 'FINALIZING') {
    sessionStorage.removeItem(storageKey);
    update(file.size, 'Файл принят; обрабатываем');
    return upload;
  }
  if (upload.state !== 'UPLOADING') {
    sessionStorage.removeItem(storageKey);
    throw new APIError(409, 'state_conflict');
  }
  const parts: Part[] = [];
  // Bound both network concurrency and retained buffers. Read parts in file
  // order and assemble receipts in that order even when PUTs finish out of order.
  const parallelParts = 3;
  const transferController = new AbortController();
  const stop = () => transferController.abort(signal.reason);
  signal.addEventListener('abort', stop, { once: true });
  if (signal.aborted) {
    stop();
  }
  const signParts = async (parts: Pick<Part, 'part_number' | 'bytes' | 'sha256'>[]) => {
    const response = await api<{ parts: SignedPart[] }>(
      ownedPath('/uploads/' + encodeURIComponent(id) + '/part-urls', ownerID),
      {
        method: 'POST',
        body: {
          parts: parts.map(({ part_number, bytes, sha256 }) => ({ part_number, bytes, sha256 })),
        },
        signal: transferController.signal,
      },
    );
    return response.parts;
  };
  let completedBytes = 0;
  try {
    for (let first = 1; first <= upload.part_count; first += parallelParts) {
      transferController.signal.throwIfAborted();
      const batch = [];
      for (
        let number = first;
        number <= Math.min(first + parallelParts - 1, upload.part_count);
        number++
      ) {
        const from = (number - 1) * upload.part_size;
        const data = await file
          .slice(from, Math.min(from + upload.part_size, file.size))
          .arrayBuffer();
        const hash = hex(await crypto.subtle.digest('SHA-256', data));
        const stored = upload.parts.find((part) => part.part_number === number);
        if (stored && stored.sha256 !== hash) {
          throw new APIError(409, 'idempotency_conflict');
        }
        batch.push({
          part_number: number,
          bytes: data.byteLength,
          sha256: hash,
          data,
          etag: stored?.etag ?? '',
        });
      }
      const pending = batch.filter((part) => !part.etag);
      const signed = pending.length ? await signParts(pending) : [];
      const sent = batch.map((part) => (part.etag ? part.bytes : 0));
      const report = () =>
        update(completedBytes + sent.reduce((sum, bytes) => sum + bytes, 0), 'Передаём файл');
      report();
      const transfers = batch.map(async (part, index) => {
        if (part.etag) {
          return;
        }
        let target = signed.find((value) => value.part_number === part.part_number);
        for (let attempt = 0; attempt < 3; attempt++) {
          if (!target) {
            throw new Error('storage upload URL missing');
          }
          try {
            part.etag = await putUploadPart(
              target.url,
              target.headers,
              part.data,
              transferController.signal,
              (bytes) => {
                sent[index] = bytes;
                report();
              },
            );
            sent[index] = part.bytes;
            report();
            return;
          } catch (error) {
            if (transferController.signal.aborted || attempt === 2) {
              throw error;
            }
            sent[index] = 0;
            report();
            await sleep(500 * (attempt + 1), transferController.signal);
            const renewed = await signParts([part]);
            target = renewed.find((value) => value.part_number === part.part_number);
          }
        }
      });
      try {
        await Promise.all(transfers);
      } catch (error) {
        transferController.abort(error);
        await Promise.allSettled(transfers);
        throw error;
      }
      parts.push(
        ...batch.map(({ part_number, bytes, sha256, etag }) => ({
          part_number,
          bytes,
          sha256,
          etag,
        })),
      );
      completedBytes += batch.reduce((sum, part) => sum + part.bytes, 0);
    }
  } finally {
    signal.removeEventListener('abort', stop);
  }
  await api(ownedPath('/uploads/' + encodeURIComponent(id) + '/complete', ownerID), {
    method: 'POST',
    body: { parts, expected_sha256: expectedSHA256 },
    key: 'complete:' + id,
    signal,
  });
  sessionStorage.removeItem(storageKey);
  update(file.size, 'Файл принят; обрабатываем');
  return upload;
}
export function clearUploadResume(userID: string) {
  for (const key of Object.keys(sessionStorage)) {
    if (key.startsWith('memoryplanet:upload:' + userID + ':')) {
      sessionStorage.removeItem(key);
    }
  }
}

import { api } from '../../api/client';
import { ownedPath, resourceKey, type ResourceRef } from '../../api/owner';
import { clearFileUploadResume, uploadFile, type UploadProgress } from './upload';

type Status = 'queued' | 'uploading' | 'paused' | 'failed' | 'cancelling';
export interface UploadBatch {
  readonly memory: ResourceRef;
  readonly title: string;
  readonly status: Status;
  readonly completed: number;
  readonly total: number;
  readonly progress: UploadProgress;
  readonly error?: unknown;
}
interface Batch {
  memory: ResourceRef;
  title: string;
  userID: string;
  files: File[];
  completed: number;
  status: Status;
  progress: UploadProgress;
  controller?: AbortController;
  uploadID?: string;
  error?: unknown;
}
interface Dependencies {
  transfer: typeof uploadFile;
  cancel: (upload: ResourceRef) => Promise<void>;
}

// File objects belong to the signed-in application, not to a mounted gallery.
// One file transfers at a time; its existing multipart transport bounds buffers
// and network concurrency. A paused batch does not block other memories.
export class UploadManager {
  private userID = '';
  private batches = new Map<string, Batch>();
  private snapshot: readonly UploadBatch[] = [];
  private listeners = new Set<() => void>();
  private completedListeners = new Set<(memory: ResourceRef) => void>();
  private running = false;

  constructor(
    private dependencies: Dependencies = {
      transfer: uploadFile,
      cancel: async (upload) => {
        await api(
          ownedPath('/uploads/' + encodeURIComponent(upload.id) + '/cancel', upload.owner_id),
          { method: 'POST' },
        );
      },
    },
  ) {}

  getSnapshot = () => this.snapshot;
  getUser = () => this.userID;
  subscribe = (listener: () => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };
  onCompleted = (listener: (memory: ResourceRef) => void) => {
    this.completedListeners.add(listener);
    return () => {
      this.completedListeners.delete(listener);
    };
  };

  setUser(userID: string) {
    if (userID === this.userID) {
      return;
    }
    for (const batch of this.batches.values()) {
      batch.controller?.abort();
    }
    this.batches.clear();
    this.userID = userID;
    this.publish();
  }

  enqueue(userID: string, memory: ResourceRef, title: string, files: readonly File[]) {
    if (!files.length) {
      return;
    }
    if (!userID || userID !== this.userID) {
      throw new Error('upload session changed');
    }
    const key = resourceKey(memory);
    const existing = this.batches.get(key);
    if (existing) {
      if (existing.status === 'cancelling') {
        return;
      }
      existing.files.push(...files);
    } else {
      const file = files[0];
      this.batches.set(key, {
        userID,
        memory: { id: memory.id, owner_id: memory.owner_id },
        title,
        files: [...files],
        completed: 0,
        status: 'queued',
        progress: { file: file.name, bytes: 0, total: file.size, phase: 'Подготавливаем загрузку' },
      });
    }
    this.publish();
    void this.run();
  }

  pause(memory: ResourceRef) {
    const key = resourceKey(memory);
    const batch = this.batches.get(key);
    if (!batch || batch.status === 'cancelling') {
      return;
    }
    batch.status = 'paused';
    batch.controller?.abort();
    this.publish();
  }

  resume(memory: ResourceRef) {
    const key = resourceKey(memory);
    const batch = this.batches.get(key);
    if (!batch || batch.status === 'cancelling') {
      return;
    }
    batch.status = 'queued';
    batch.error = undefined;
    this.publish();
    void this.run();
  }

  async cancel(memory: ResourceRef) {
    const key = resourceKey(memory);
    const batch = this.batches.get(key);
    if (!batch || batch.status === 'cancelling') {
      return;
    }
    batch.status = 'cancelling';
    batch.controller?.abort();
    this.publish();
    try {
      if (batch.uploadID) {
        await this.dependencies.cancel({ id: batch.uploadID, owner_id: batch.memory.owner_id });
        if (this.batches.get(key) !== batch) {
          return;
        }
        clearFileUploadResume(batch.files[batch.completed], batch.memory, batch.userID);
      }
      if (this.batches.get(key) !== batch) {
        return;
      }
      this.batches.delete(key);
    } catch (error) {
      if (this.batches.get(key) !== batch) {
        return;
      }
      batch.status = 'failed';
      batch.error = error;
    }
    this.publish();
    void this.run();
  }

  private publish() {
    this.snapshot = [...this.batches.values()].map((batch) => ({
      memory: batch.memory,
      title: batch.title,
      status: batch.status,
      completed: batch.completed,
      total: batch.files.length,
      progress: batch.progress,
      error: batch.error,
    }));
    for (const listener of this.listeners) {
      listener();
    }
  }

  private async run() {
    if (this.running) {
      return;
    }
    const batch = [...this.batches.values()].find((item) => item.status === 'queued');
    if (!batch) {
      return;
    }
    this.running = true;
    const key = resourceKey(batch.memory);
    const controller = new AbortController();
    const current = () => this.batches.get(key) === batch && batch.controller === controller;
    const file = batch.files[batch.completed];
    batch.controller = controller;
    batch.status = 'uploading';
    batch.uploadID = undefined;
    batch.progress = {
      file: file.name,
      bytes: 0,
      total: file.size,
      phase: 'Подготавливаем загрузку',
    };
    this.publish();
    try {
      await this.dependencies.transfer(
        file,
        batch.memory,
        batch.userID,
        controller.signal,
        (progress) => {
          if (current() && !controller.signal.aborted) {
            batch.progress = progress;
            this.publish();
          }
        },
        (id) => {
          if (current()) {
            batch.uploadID = id;
          }
        },
      );
      if (!current() || controller.signal.aborted) {
        return;
      }
      batch.completed++;
      if (batch.completed === batch.files.length) {
        this.batches.delete(key);
      } else {
        batch.status = 'queued';
        // Let another memory make progress between files in a large batch.
        this.batches.delete(key);
        this.batches.set(key, batch);
      }
      this.publish();
      for (const listener of this.completedListeners) {
        if (this.userID !== batch.userID) {
          break;
        }
        listener(batch.memory);
      }
    } catch (error) {
      if (current() && !controller.signal.aborted) {
        batch.status = 'failed';
        batch.error = error;
        this.publish();
      }
    } finally {
      if (current()) {
        batch.controller = undefined;
      }
      this.running = false;
      void this.run();
    }
  }
}

export const uploadManager = new UploadManager();

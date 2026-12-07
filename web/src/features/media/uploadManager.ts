import { api } from '../../api/client';
import { clearFileUploadResume, uploadFile, type UploadProgress } from './upload';

type Status = 'queued' | 'uploading' | 'paused' | 'failed' | 'cancelling';
export interface UploadBatch {
  readonly memoryID: string;
  readonly title: string;
  readonly status: Status;
  readonly completed: number;
  readonly total: number;
  readonly progress: UploadProgress;
  readonly error?: unknown;
}
interface Batch {
  memoryID: string;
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
  cancel: (id: string) => Promise<void>;
}

// File objects belong to the signed-in application, not to a mounted gallery.
// One file transfers at a time; its existing multipart transport bounds buffers
// and network concurrency. A paused batch does not block other memories.
export class UploadManager {
  private userID = '';
  private batches = new Map<string, Batch>();
  private snapshot: readonly UploadBatch[] = [];
  private listeners = new Set<() => void>();
  private completedListeners = new Set<(memoryID: string) => void>();
  private running = false;

  constructor(
    private dependencies: Dependencies = {
      transfer: uploadFile,
      cancel: async (id) => {
        await api('/uploads/' + id + '/cancel', { method: 'POST' });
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
  onCompleted = (listener: (memoryID: string) => void) => {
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

  enqueue(userID: string, memoryID: string, title: string, files: readonly File[]) {
    if (!files.length) {
      return;
    }
    if (!userID || userID !== this.userID) {
      throw new Error('upload session changed');
    }
    const existing = this.batches.get(memoryID);
    if (existing) {
      if (existing.status === 'cancelling') {
        return;
      }
      existing.files.push(...files);
    } else {
      const file = files[0];
      this.batches.set(memoryID, {
        userID,
        memoryID,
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

  pause(memoryID: string) {
    const batch = this.batches.get(memoryID);
    if (!batch || batch.status === 'cancelling') {
      return;
    }
    batch.status = 'paused';
    batch.controller?.abort();
    this.publish();
  }

  resume(memoryID: string) {
    const batch = this.batches.get(memoryID);
    if (!batch || batch.status === 'cancelling') {
      return;
    }
    batch.status = 'queued';
    batch.error = undefined;
    this.publish();
    void this.run();
  }

  async cancel(memoryID: string) {
    const batch = this.batches.get(memoryID);
    if (!batch || batch.status === 'cancelling') {
      return;
    }
    batch.status = 'cancelling';
    batch.controller?.abort();
    this.publish();
    try {
      if (batch.uploadID) {
        await this.dependencies.cancel(batch.uploadID);
        if (this.batches.get(memoryID) !== batch) {
          return;
        }
        clearFileUploadResume(batch.files[batch.completed], batch.memoryID, batch.userID);
      }
      if (this.batches.get(memoryID) !== batch) {
        return;
      }
      this.batches.delete(memoryID);
    } catch (error) {
      if (this.batches.get(memoryID) !== batch) {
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
      memoryID: batch.memoryID,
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
    const controller = new AbortController();
    const current = () =>
      this.batches.get(batch.memoryID) === batch && batch.controller === controller;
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
        batch.memoryID,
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
        this.batches.delete(batch.memoryID);
      } else {
        batch.status = 'queued';
        // Let another memory make progress between files in a large batch.
        this.batches.delete(batch.memoryID);
        this.batches.set(batch.memoryID, batch);
      }
      this.publish();
      for (const listener of this.completedListeners) {
        listener(batch.memoryID);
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

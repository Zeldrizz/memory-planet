import { useSyncExternalStore } from 'react';
import { uploadManager, type UploadBatch } from './uploadManager';

const empty: readonly UploadBatch[] = [];
export function useUploads(userID: string) {
  const batches = useSyncExternalStore(uploadManager.subscribe, uploadManager.getSnapshot);
  return uploadManager.getUser() === userID ? batches : empty;
}

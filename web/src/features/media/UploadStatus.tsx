import { LoaderCircle, Pause, Play, X } from 'lucide-react';
import { errorMessage } from '../../api/client';
import { t, formatBytes } from '../../i18n/locale';
import { uploadManager, type UploadBatch } from './uploadManager';

export function UploadStatus({ batch }: { batch: UploadBatch }) {
  const paused = batch.status === 'paused' || batch.status === 'failed';
  const cancelling = batch.status === 'cancelling';
  return (
    <>
      <div className="upload-progress">
        {paused ? <Pause size={18} /> : <LoaderCircle className="spin" size={18} />}
        <span>
          <strong>{batch.progress.file}</strong>
          <small role="status">
            {cancelling
              ? t('Отменяем загрузку…')
              : paused
                ? t('Загрузка приостановлена')
                : batch.status === 'queued'
                  ? t('Ожидает загрузки')
                  : t(batch.progress.phase)}
            {' · '}
            {batch.completed + 1} / {batch.total}
          </small>
          <small>
            {formatBytes(batch.progress.bytes)} / {formatBytes(batch.progress.total)}
          </small>
          <progress
            aria-label={t('Передано данных')}
            value={batch.progress.bytes}
            max={batch.progress.total}
          />
        </span>
        <button
          type="button"
          className="icon-button"
          disabled={cancelling}
          aria-label={paused ? t('Продолжить загрузку') : t('Приостановить загрузку')}
          onClick={() =>
            paused ? uploadManager.resume(batch.memoryID) : uploadManager.pause(batch.memoryID)
          }
        >
          {paused ? <Play size={18} /> : <Pause size={18} />}
        </button>
        <button
          type="button"
          className="icon-button"
          disabled={cancelling}
          aria-label={t('Отменить загрузку')}
          onClick={() => void uploadManager.cancel(batch.memoryID)}
        >
          <X size={18} />
        </button>
      </div>
      {!!batch.error && (
        <div className="form-error" role="alert">
          {errorMessage(batch.error)}
        </div>
      )}
    </>
  );
}

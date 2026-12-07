import { useEffect, useRef, useState } from 'react';
import { Camera, Video, ImagePlus } from 'lucide-react';
import { t } from '../../i18n/locale';
import { errorMessage } from '../../api/client';
import { CameraCapture } from './CameraCapture';
import { uploadManager } from './uploadManager';
import { useUploads } from './useUploads';
import { UploadStatus } from './UploadStatus';

export function UploadQueue({
  memoryID,
  userID,
  title,
  onChanged,
}: {
  memoryID: string;
  userID: string;
  title: string;
  onChanged: () => void | Promise<void>;
}) {
  const [failure, setFailure] = useState<unknown>(null);
  const [camera, setCamera] = useState<'photo' | 'video' | null>(null);
  const input = useRef<HTMLInputElement>(null);
  const directory = useRef<HTMLInputElement>(null);
  const batch = useUploads(userID).find((item) => item.memoryID === memoryID);
  const refresh = useRef(onChanged);
  refresh.current = onChanged;
  useEffect(() => {
    let mounted = true;
    const unsubscribe = uploadManager.onCompleted((id) => {
      if (id === memoryID) {
        void Promise.resolve()
          .then(() => refresh.current())
          .catch((error) => {
            if (mounted) {
              setFailure(error);
            }
          });
      }
    });
    return () => {
      mounted = false;
      unsubscribe();
    };
  }, [memoryID]);
  function choose(files: FileList | File[] | null) {
    if (!files?.length) {
      return;
    }
    uploadManager.enqueue(userID, memoryID, title, Array.from(files));
    if (input.current) {
      input.current.value = '';
    }
    if (directory.current) {
      directory.current.value = '';
    }
  }
  return (
    <>
      <input
        ref={input}
        type="file"
        multiple
        hidden
        onChange={(event) => choose(event.target.files)}
        aria-label={t('Файлы воспоминания')}
      />
      <button
        className="upload-button"
        disabled={batch?.status === 'cancelling'}
        onClick={() => input.current?.click()}
      >
        <ImagePlus size={22} />
        <span>
          <strong>{t('Добавить фото и файлы')}</strong>
          <small>{t('Фото, видео, аудио и документы')}</small>
        </span>
      </button>
      <div className="capture-options">
        <button
          className="secondary-button"
          disabled={batch?.status === 'cancelling'}
          onClick={() => setCamera('photo')}
        >
          <Camera size={18} />
          {t('Снять фото')}
        </button>
        <button
          className="secondary-button"
          disabled={batch?.status === 'cancelling'}
          onClick={() => setCamera('video')}
        >
          <Video size={18} />
          {t('Записать видео')}
        </button>
      </div>
      {camera && (
        <CameraCapture
          mode={camera}
          onClose={() => setCamera(null)}
          onAccept={(file) => choose([file])}
        />
      )}
      <input
        ref={(node) => {
          directory.current = node;
          node?.setAttribute('webkitdirectory', '');
        }}
        type="file"
        multiple
        hidden
        onChange={(event) => choose(event.target.files)}
        aria-label={t('Добавить папку')}
      />
      <button
        className="text-button"
        disabled={batch?.status === 'cancelling'}
        onClick={() => directory.current?.click()}
      >
        {t('Добавить папку')}
      </button>
      {batch && <UploadStatus batch={batch} />}
      {!!failure && (
        <div className="form-error" role="alert">
          {errorMessage(failure)}
        </div>
      )}
      {batch && (
        <p className="upload-hint">
          {t('Можно переходить между воспоминаниями. Не закрывайте вкладку до конца загрузки.')}
        </p>
      )}
    </>
  );
}

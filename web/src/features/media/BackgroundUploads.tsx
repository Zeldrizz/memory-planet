import { useEffect, useState } from 'react';
import { LoaderCircle, Upload } from 'lucide-react';
import { t } from '../../i18n/locale';
import { useUploads } from './useUploads';
import { resourceKey, type ResourceRef } from '../../api/owner';
import { UploadStatus } from './UploadStatus';

export function BackgroundUploads({
  userID,
  onOpen,
}: {
  userID: string;
  onOpen: (memory: ResourceRef) => void;
}) {
  const batches = useUploads(userID);
  const [expanded, setExpanded] = useState(false);
  const pending = batches.reduce((count, batch) => count + batch.total - batch.completed, 0);
  const active = batches.some((batch) => batch.status === 'uploading' || batch.status === 'queued');
  useEffect(() => {
    if (!pending) {
      return;
    }
    const warn = (event: BeforeUnloadEvent) => {
      event.preventDefault();
      event.returnValue = '';
    };
    window.addEventListener('beforeunload', warn);
    return () => window.removeEventListener('beforeunload', warn);
  }, [pending]);
  if (!pending) {
    return null;
  }
  return (
    <section className="background-uploads" aria-label={t('Загрузки файлов')}>
      <button
        type="button"
        className="upload-summary"
        aria-expanded={expanded}
        aria-controls="background-upload-list"
        onClick={() => setExpanded((value) => !value)}
      >
        {active ? <LoaderCircle className="spin" size={18} /> : <Upload size={18} />}
        <span>
          {active ? t('Загрузка файлов') : t('Загрузка приостановлена')}
          {' · '}
          {pending}
        </span>
      </button>
      {expanded && (
        <div id="background-upload-list" className="background-upload-list">
          <p>
            {t('Можно переходить между воспоминаниями. Не закрывайте вкладку до конца загрузки.')}
          </p>
          {batches.map((batch) => (
            <div key={resourceKey(batch.memory)}>
              <button
                type="button"
                className="text-button upload-memory-link"
                onClick={() => {
                  onOpen(batch.memory);
                  setExpanded(false);
                }}
              >
                {batch.title || t('Воспоминание')}
              </button>
              <UploadStatus batch={batch} />
            </div>
          ))}
        </div>
      )}
    </section>
  );
}

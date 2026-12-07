import { t, formatBytes } from '../../i18n/locale';
import { useEffect, useState } from 'react';
import { api, errorMessage } from '../../api/client';
import type { Common } from './settingsTypes';

export function Storage(props: Common) {
  const { report } = props;
  const [usage, setUsage] = useState<{
    limit_bytes: number;
    committed_bytes: number;
    reserved_bytes: number;
    trash_bytes: number;
    original_bytes: number;
    derivative_bytes: number;
    pending_cleanup_bytes: number;
    temporary_archive_bytes: number;
  } | null>(null);
  useEffect(() => {
    const abort = new AbortController();
    void api<typeof usage>('/me/storage', { signal: abort.signal })
      .then((value) => {
        if (!abort.signal.aborted) {
          setUsage(value);
        }
      })
      .catch((error) => {
        if (!abort.signal.aborted) {
          report(errorMessage(error));
        }
      });
    return () => abort.abort();
  }, [props.revision, report]);
  const size = formatBytes;
  return usage ? (
    <>
      <p className="storage-total">
        {size(usage.committed_bytes)}{' '}
        <span>
          {t('из ')}
          {size(usage.limit_bytes)}
        </span>
      </p>
      <progress
        className="storage-bar"
        value={usage.committed_bytes + usage.reserved_bytes}
        max={usage.limit_bytes}
      />
      {[
        [
          'Свободно для загрузки',
          Math.max(0, usage.limit_bytes - usage.committed_bytes - usage.reserved_bytes),
        ],
        ['Оригиналы', usage.original_bytes],
        ['Версии для просмотра', usage.derivative_bytes],
        ['Удаляется', usage.pending_cleanup_bytes],
        ['Временные архивы', usage.temporary_archive_bytes],
      ].map(([label, bytes]) => (
        <div className="settings-row" key={String(label)}>
          <span>{t(String(label))}</span>
          <strong>{size(Number(bytes))}</strong>
        </div>
      ))}
      <div className="settings-row">
        <span>{t('Загружаемые файлы и обработка')}</span>
        <strong>{size(usage.reserved_bytes)}</strong>
      </div>
      <div className="settings-row">
        <span>{t('В корзине')}</span>
        <strong>{size(usage.trash_bytes)}</strong>
      </div>
      <p className="muted">
        {t(
          'По умолчанию оригиналы сохраняются вместе с версиями для просмотра. Чтобы освободить место, откройте «Хранение файла» в карточке воспоминания. Корзина очищается через 30 дней.',
        )}
      </p>
    </>
  ) : (
    <p className="muted">{t('Считаем занятое место…')}</p>
  );
}

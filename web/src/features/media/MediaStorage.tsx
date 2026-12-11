import { useEffect, useRef, useState } from 'react';
import { api, errorMessage } from '../../api/client';
import type { components } from '../../api/schema';
import { ownedPath } from '../../api/owner';
import { previewURL } from './preview';
import { formatBytes, formatInstant, t } from '../../i18n/locale';

type Preview = components['schemas']['EconomyPreview'];

export function MediaStorage({
  assetID,
  ownerID,
  version,
  onChanged,
}: {
  assetID: string;
  ownerID: string;
  version: number;
  onChanged: () => void | Promise<void>;
}) {
  const [open, setOpen] = useState(false);
  const [preview, setPreview] = useState<Preview | null>(null);
  const [accepted, setAccepted] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const key = useRef<{ method: string; value: string } | null>(null);
  useEffect(() => {
    if (!open) {
      return;
    }
    const controller = new AbortController();
    void api<Preview>(ownedPath('/media/' + encodeURIComponent(assetID) + '/economy', ownerID), {
      signal: controller.signal,
    })
      .then((value) => {
        setPreview(value);
        setAccepted(false);
        key.current = null;
        setError('');
      })
      .catch((reason) => {
        if (!controller.signal.aborted) {
          setError(errorMessage(reason));
        }
      });
    return () => controller.abort();
  }, [open, assetID, ownerID, version]);
  async function change(method: 'POST' | 'DELETE') {
    if (!preview || busy || (method === 'POST' && !accepted)) {
      return;
    }
    setBusy(true);
    setError('');
    if (key.current?.method !== method) {
      key.current = { method, value: crypto.randomUUID() };
    }
    try {
      const next = await api<Preview>(
        ownedPath('/media/' + encodeURIComponent(assetID) + '/economy', ownerID),
        {
          method,
          key: key.current.value,
          version: { kind: 'media', id: assetID, value: preview.version },
          ...(method === 'POST'
            ? { body: { variant_id: preview.variant_id, accept_original_deletion: true } }
            : {}),
        },
      );
      setPreview(next);
      setAccepted(false);
      key.current = null;
      await onChanged();
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setBusy(false);
    }
  }
  return (
    <details className="media-storage" onToggle={(event) => setOpen(event.currentTarget.open)}>
      <summary>{t('Хранение файла')}</summary>
      {open && (
        <div className="storage-choice">
          {!preview && !error && <p role="status">{t('Считаем занятое место…')}</p>}
          {preview && (
            <>
              <dl className="storage-sizes">
                <div>
                  <dt>{t('Исходный файл')}</dt>
                  <dd>{formatBytes(preview.original_bytes)}</dd>
                </div>
                <div>
                  <dt>{t('Версии для просмотра')}</dt>
                  <dd>{formatBytes(preview.retained_bytes)}</dd>
                </div>
              </dl>
              {preview.state === 'APPLIED' ? (
                <>
                  <p role="status">
                    {t(
                      'Сохранена сжатая версия. Оригинал удалён или ожидает очистки. Повторная обработка из оригинала больше недоступна.',
                    )}
                  </p>
                  {preview.variant_id && (
                    <a
                      className="secondary-button"
                      href={previewURL({
                        owner_id: ownerID,
                        asset_id: assetID,
                        variant_id: preview.variant_id,
                      })}
                      download
                    >
                      {t('Скачать сжатую версию')}
                    </a>
                  )}
                </>
              ) : preview.state === 'PENDING' ? (
                <>
                  <p role="status">
                    {t('Удаление оригинала запланировано после ')}
                    {preview.apply_after && formatInstant(preview.apply_after)}
                    {t('. До начала удаления его можно отменить.')}
                  </p>
                  <button
                    className="secondary-button"
                    disabled={busy}
                    onClick={() => void change('DELETE')}
                  >
                    {t('Оставить оригинал')}
                  </button>
                </>
              ) : (
                <>
                  {preview.state === 'FAILED' && (
                    <p role="status">{t('Удаление не выполнено. Оригинал сохранён.')}</p>
                  )}
                  {preview.eligible ? (
                    <>
                      <p>
                        {t('Можно освободить ')}
                        <strong>{formatBytes(preview.reclaimable_bytes)}</strong>
                        {t('. Сжатые версии уже сохранены; новые копии создаваться не будут.')}
                      </p>
                      {preview.width > 0 && (
                        <p>
                          {t('Размер изображения: ')}
                          {preview.width} × {preview.height}
                        </p>
                      )}
                      <p>
                        {t(
                          'После удаления останется качество версии для просмотра. Исходное разрешение, дополнительные данные и исходное качество вернуть нельзя. В экспорт попадёт сжатая версия.',
                        )}
                      </p>
                      <label className="storage-consent">
                        <input
                          type="checkbox"
                          checked={accepted}
                          disabled={busy}
                          onChange={(event) => setAccepted(event.target.checked)}
                        />
                        <span>{t('Согласен удалить оригинал через 24 часа')}</span>
                      </label>
                      <button
                        className="secondary-button"
                        disabled={busy || !accepted}
                        onClick={() => void change('POST')}
                      >
                        {busy ? t('Сохраняем…') : t('Освободить место')}
                      </button>
                    </>
                  ) : (
                    <p>
                      {t(
                        'Оригинал сохраняется: безопасная замена меньшего размера пока не подтверждена. Для ранее загруженного файла можно сначала обновить версии кнопкой «Обработать заново». Документы, многостраничные изображения и записи с дополнительными дорожками не сокращаются.',
                      )}
                    </p>
                  )}
                </>
              )}
              <p className="muted">
                {t(
                  'Место освободится после удаления из хранилища. Резервные копии хранятся отдельно до 30 дней.',
                )}
              </p>
            </>
          )}
          {error && (
            <p className="form-error" role="alert">
              {error}
            </p>
          )}
        </div>
      )}
    </details>
  );
}

import { ArrowDown, ArrowUp, Download, Pencil, RefreshCw, Trash2 } from 'lucide-react';
import type { MediaAsset } from '../../api/client';
import { ownedPath } from '../../api/owner';
import { t } from '../../i18n/locale';
import { MediaStorage } from './MediaStorage';

interface Props {
  asset: MediaAsset;
  ownerID: string;
  index: number;
  count: number;
  busy: boolean;
  ownerControls?: boolean;
  onAction: (action: 'retry' | 'reprocess' | 'delete') => void;
  onEdit: () => void;
  onReorder: (offset: number) => void;
  onMetadata: () => void;
  onChanged: () => void | Promise<void>;
}

// File operations belong to the explicit management mode, never the viewer.
export function MediaFileActions({
  asset,
  ownerID,
  index,
  count,
  busy,
  onAction,
  onEdit,
  onReorder,
  onMetadata,
  onChanged,
  ownerControls = true,
}: Props) {
  return (
    <div className="media-file-actions">
      <div className="media-actions">
        <div className="media-action-row">
          <button
            disabled={busy}
            aria-label={t('Изменить подпись ') + asset.display_name}
            onClick={onEdit}
          >
            <Pencil size={14} />
            {t('Подпись')}
          </button>
          <button
            disabled={busy}
            className="danger"
            aria-label={t('Удалить файл ') + asset.display_name}
            onClick={() => onAction('delete')}
          >
            <Trash2 size={14} />
          </button>
          {asset.retryable && (
            <button disabled={busy} onClick={() => onAction('retry')}>
              <RefreshCw size={14} />
              {t('Попробовать снова')}
            </button>
          )}
        </div>
      </div>
      {count > 1 && (
        <div className="media-order">
          <button
            disabled={busy || index === 0}
            aria-label={t('Поднять файл ') + asset.display_name}
            onClick={() => onReorder(-1)}
          >
            <ArrowUp size={14} />
          </button>
          <small>
            {index + 1} / {count}
          </small>
          <button
            disabled={busy || index === count - 1}
            aria-label={t('Опустить файл ') + asset.display_name}
            onClick={() => onReorder(1)}
          >
            <ArrowDown size={14} />
          </button>
        </div>
      )}
      {ownerControls && (
        <details className="media-extra-actions">
          <summary>{t('Дополнительные действия')}</summary>
          <div className="media-actions">
            <div className="media-action-row">
              {asset.original_available && (
                <a
                  href={ownedPath(
                    '/api/v1/media/' + encodeURIComponent(asset.id) + '/original',
                    ownerID,
                  )}
                  download
                >
                  <Download size={14} />
                  {t('Скачать файл')}
                </a>
              )}
              {asset.state === 'READY' && (
                <button disabled={busy} onClick={onMetadata}>
                  {t('Взять дату и место из файла')}
                </button>
              )}
              {asset.state === 'READY' &&
                asset.kind !== 'ATTACHMENT' &&
                asset.original_available && (
                  <button disabled={busy} onClick={() => onAction('reprocess')}>
                    <RefreshCw size={14} />
                    {t('Обновить версии для просмотра')}
                  </button>
                )}
            </div>
          </div>
          {asset.state === 'READY' && asset.kind !== 'ATTACHMENT' && (
            <MediaStorage
              assetID={asset.id}
              ownerID={ownerID}
              version={asset.version}
              onChanged={onChanged}
            />
          )}
        </details>
      )}
    </div>
  );
}

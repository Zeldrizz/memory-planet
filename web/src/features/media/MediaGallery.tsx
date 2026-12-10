import { t } from '../../i18n/locale';
import { useEffect, useRef, useState } from 'react';
import { Download, File, LoaderCircle, Pencil } from 'lucide-react';
import { api, errorMessage, type Location, type MediaAsset, type Memory } from '../../api/client';
import { UploadQueue } from './UploadQueue';
import { ownedPath, resourceKey } from '../../api/owner';
import { previewURL } from './preview';
import { processingError } from './processingError';
import { PhotoViewer } from './PhotoViewer';
import { MediaPlayback } from './MediaPlayback';
import { MediaFileActions } from './MediaFileActions';

interface Props {
  memory: Memory;
  userID: string;
  onChanged: () => void | Promise<void>;
  onUploaded?: () => void | Promise<void>;
}
const content = (asset: MediaAsset, role: string, ownerID: string) => {
  const variant = asset.variants.find((item) => item.role === role);
  return variant
    ? previewURL({ owner_id: ownerID, asset_id: asset.id, variant_id: variant.id })
    : undefined;
};
function PhotoPreview({
  asset,
  ownerID,
  onOpen,
}: {
  asset: MediaAsset;
  ownerID: string;
  onOpen: () => void;
}) {
  const thumbnail = asset.variants.find((variant) => variant.role === 'THUMBNAIL');
  const display = asset.variants.find((variant) => variant.role === 'DISPLAY');
  const preview = display ?? thumbnail;
  const srcSet =
    thumbnail?.width && display?.width && thumbnail.width !== display.width
      ? `${content(asset, 'THUMBNAIL', ownerID)} ${thumbnail.width}w, ${content(asset, 'DISPLAY', ownerID)} ${display.width}w`
      : undefined;
  const sizes =
    '(max-width: 800px) calc(100vw - 40px), (max-width: 950px) and (max-height: 500px) calc(100vw - 40px), 390px';
  return (
    <button className="photo-open" onClick={onOpen}>
      <img
        src={content(asset, display ? 'DISPLAY' : 'THUMBNAIL', ownerID)}
        srcSet={srcSet}
        sizes={sizes}
        width={preview?.width ?? undefined}
        height={preview?.height ?? undefined}
        alt={asset.caption || t('Фотография')}
        loading="lazy"
        decoding="async"
      />
    </button>
  );
}
export function MediaGallery(props: Props) {
  return <Gallery key={resourceKey(props.memory) + ':' + props.userID} {...props} />;
}

function Gallery({ memory, userID, onChanged, onUploaded }: Props) {
  const phases: Record<string, string> = {
    AWAITING_UPLOAD: t('Ожидает загрузки'),
    VERIFYING: t('Проверяем файл'),
    PROCESSING: t('Готовим для просмотра'),
    FAILED: t('Не удалось обработать'),
  };

  const owner = memory.owner_id === userID || memory.can_edit;
  const [error, setError] = useState('');
  const [managedMemory, setManagedMemory] = useState<string | null>(
    owner && memory.media.length === 0 ? memory.id : null,
  );
  const managing = owner && managedMemory === memory.id;
  const [lightbox, setLightbox] = useState<string | null>(null);
  const [proposal, setProposal] = useState<{
    asset: string;
    location?: Location;
    capture_time?: unknown;
  } | null>(null);
  const [editing, setEditing] = useState<MediaAsset | null>(null);
  const [caption, setCaption] = useState('');
  const [name, setName] = useState('');
  const [saving, setSaving] = useState(false);
  const [acceptLocation, setAcceptLocation] = useState(false);
  const [acceptTime, setAcceptTime] = useState(false);
  const refresh = useRef(onChanged);
  refresh.current = onChanged;
  const pending = memory.media.some((asset) =>
    ['AWAITING_UPLOAD', 'VERIFYING', 'PROCESSING'].includes(asset.state),
  );
  useEffect(() => {
    if (!pending) {
      return;
    }
    let disposed = false;
    let running = false;
    const timer = window.setInterval(() => {
      if (running) {
        return;
      }
      running = true;
      void Promise.resolve()
        .then(() => refresh.current())
        .catch((failure) => {
          if (!disposed) {
            setError(errorMessage(failure));
          }
        })
        .finally(() => {
          running = false;
        });
    }, 1800);
    return () => {
      disposed = true;
      window.clearInterval(timer);
    };
  }, [pending]);
  const action = async (asset: MediaAsset, name: 'retry' | 'reprocess' | 'delete') => {
    if (name === 'delete' && !window.confirm(t('Удалить этот файл из воспоминания?'))) {
      return;
    }
    if (
      name === 'reprocess' &&
      !window.confirm(
        t(
          'Обработать файл заново? До завершения он будет недоступен для просмотра. Оригинал сохранится. Для обработки понадобится дополнительное место.',
        ),
      )
    ) {
      return;
    }
    setSaving(true);
    setError('');
    try {
      await api(
        ownedPath(
          '/media/' + encodeURIComponent(asset.id) + (name === 'delete' ? '' : '/' + name),
          memory.owner_id,
        ),
        {
          method: name === 'delete' ? 'DELETE' : 'POST',
          version: { kind: 'media', id: asset.id, value: asset.version },
        },
      );
      await onChanged();
    } catch (failure) {
      setError(errorMessage(failure));
    } finally {
      setSaving(false);
    }
  };
  const proposals = async (asset: MediaAsset) => {
    try {
      const result = await api<{ location?: Location; capture_time?: unknown }>(
        ownedPath(
          '/media/' + encodeURIComponent(asset.id) + '/metadata-proposals',
          memory.owner_id,
        ),
      );
      setProposal({ asset: asset.id, ...result });
      setAcceptLocation(false);
      setAcceptTime(false);
    } catch (failure) {
      setError(errorMessage(failure));
    }
  };
  const applyMetadata = async () => {
    if (!proposal) {
      return;
    }
    try {
      await api(
        ownedPath(
          '/memories/' + encodeURIComponent(memory.id) + '/apply-metadata',
          memory.owner_id,
        ),
        {
          method: 'POST',
          body: {
            asset_id: proposal.asset,
            accept_location: acceptLocation,
            accept_time: acceptTime,
          },
          version: { kind: 'memory', id: memory.id, value: memory.version },
        },
      );
      setProposal(null);
      await onChanged();
    } catch (failure) {
      setError(errorMessage(failure));
    }
  };
  const reorder = async (index: number, offset: number) => {
    const ids = memory.media.map((asset) => asset.id);
    const target = index + offset;
    if (target < 0 || target >= ids.length) {
      return;
    }
    [ids[index], ids[target]] = [ids[target], ids[index]];
    setSaving(true);
    setError('');
    try {
      await api(
        ownedPath('/memories/' + encodeURIComponent(memory.id) + '/media-order', memory.owner_id),
        {
          method: 'PUT',
          body: { asset_ids: ids },
          version: { kind: 'memory', id: memory.id, value: memory.version },
        },
      );
      await onChanged();
    } catch (e) {
      setError(errorMessage(e));
    } finally {
      setSaving(false);
    }
  };
  const saveCaption = async () => {
    if (!editing) {
      return;
    }
    setSaving(true);
    setError('');
    try {
      await api(ownedPath('/media/' + encodeURIComponent(editing.id), memory.owner_id), {
        method: 'PATCH',
        body: { caption, display_name: name },
        version: { kind: 'media', id: editing.id, value: editing.version },
      });
      setEditing(null);
      await onChanged();
    } catch (e) {
      setError(errorMessage(e));
    } finally {
      setSaving(false);
    }
  };
  return (
    <div className="media-section">
      {owner && memory.media.length > 0 && (
        <button
          className="text-button media-manage"
          aria-pressed={managing}
          onClick={() => {
            setManagedMemory(managing ? null : memory.id);
            setEditing(null);
            setProposal(null);
          }}
        >
          <Pencil size={16} />
          {managing ? t('Готово') : t('Изменить материалы')}
        </button>
      )}
      {owner && (managing || memory.media.length === 0) && (
        <div className="media-add">
          <UploadQueue
            key={resourceKey(memory) + userID}
            memory={memory}
            userID={userID}
            title={memory.title}
            onChanged={onUploaded ?? onChanged}
          />
        </div>
      )}
      <div className="media-grid">
        {memory.media.map((asset, index) => (
          <article className={'media-tile media-' + asset.kind.toLowerCase()} key={asset.id}>
            {asset.state === 'READY' ? (
              <>
                {asset.kind === 'IMAGE' && (
                  <PhotoPreview
                    asset={asset}
                    ownerID={memory.owner_id}
                    onOpen={() => setLightbox(asset.id)}
                  />
                )}
                {asset.kind === 'VIDEO' && (
                  <MediaPlayback
                    kind="video"
                    src={content(asset, 'PLAYBACK', memory.owner_id)}
                    poster={content(asset, 'POSTER', memory.owner_id)}
                    label={asset.caption || t('Видео')}
                  />
                )}
                {asset.kind === 'AUDIO' && (
                  <MediaPlayback
                    kind="audio"
                    src={content(asset, 'PLAYBACK', memory.owner_id)}
                    label={asset.caption || t('Аудиозапись')}
                  />
                )}
                {asset.kind === 'ATTACHMENT' && (
                  <a
                    className="attachment-download"
                    href={content(asset, 'DOWNLOAD', memory.owner_id)}
                    download
                  >
                    <File size={23} />
                    <span>
                      {asset.display_name}
                      <small>{t('Скачать файл')}</small>
                    </span>
                    <Download size={17} />
                  </a>
                )}
              </>
            ) : (
              <div className="media-processing">
                {asset.state === 'FAILED' ? (
                  <File size={22} />
                ) : (
                  <LoaderCircle className="spin" size={22} />
                )}
                <span>
                  <strong>
                    {managing || asset.kind === 'ATTACHMENT'
                      ? asset.display_name
                      : t(
                          asset.kind === 'IMAGE'
                            ? 'Фотография'
                            : asset.kind === 'VIDEO'
                              ? 'Видео'
                              : 'Аудиозапись',
                        )}
                  </strong>
                  <small>
                    {phases[asset.state] ?? asset.state}
                    {asset.state === 'FAILED'
                      ? asset.original_available
                        ? t(' · Оригинал сохранён')
                        : t(' · Оригинал недоступен')
                      : ''}
                  </small>
                </span>
              </div>
            )}
            {owner && asset.state === 'FAILED' && (
              <p className="processing-reason">{processingError(asset.failure_code)}</p>
            )}
            {asset.caption && <p className="media-caption">{asset.caption}</p>}
            {owner && managing && (
              <>
                <MediaFileActions
                  asset={asset}
                  ownerID={memory.owner_id}
                  ownerControls={memory.owner_id === userID}
                  index={index}
                  count={memory.media.length}
                  busy={saving}
                  onAction={(name) => void action(asset, name)}
                  onEdit={() => {
                    setEditing(asset);
                    setCaption(asset.caption);
                    setName(asset.display_name);
                  }}
                  onReorder={(offset) => void reorder(index, offset)}
                  onMetadata={() => void proposals(asset)}
                  onChanged={onChanged}
                />
                {editing?.id === asset.id && (
                  <form
                    className="caption-editor"
                    onSubmit={(event) => {
                      event.preventDefault();
                      void saveCaption();
                    }}
                  >
                    {asset.kind === 'ATTACHMENT' && (
                      <label>
                        {t('Название файла')}
                        <input
                          value={name}
                          required
                          maxLength={255}
                          onChange={(event) => setName(event.target.value)}
                        />
                      </label>
                    )}
                    <label>
                      {t('Подпись')}
                      <textarea
                        rows={3}
                        value={caption}
                        maxLength={2000}
                        onChange={(event) => setCaption(event.target.value)}
                      />
                    </label>
                    <button className="secondary-button" disabled={saving}>
                      {t('Сохранить подпись')}
                    </button>
                    <button type="button" className="text-button" onClick={() => setEditing(null)}>
                      {t('Отмена')}
                    </button>
                  </form>
                )}
              </>
            )}
            {asset.kind === 'ATTACHMENT' && (
              <small className="attachment-note">
                {t(
                  'Документ сохраняется без изменений, включая сведения об авторе, если они есть в файле.',
                )}
              </small>
            )}
          </article>
        ))}
      </div>
      {proposal && (
        <div className="metadata-proposal">
          <strong>{t('Дата и место из файла')}</strong>
          <p>{t('Выберите, какие данные добавить в воспоминание.')}</p>
          {proposal.location && (
            <label>
              <input
                type="checkbox"
                checked={acceptLocation}
                onChange={(e) => setAcceptLocation(e.target.checked)}
              />
              {t('Использовать точку ')}
              {proposal.location.lat.toFixed(5)}, {proposal.location.lon.toFixed(5)}
            </label>
          )}
          {!!proposal.capture_time && (
            <label>
              <input
                type="checkbox"
                checked={acceptTime}
                onChange={(e) => setAcceptTime(e.target.checked)}
              />
              {t('Использовать дату съёмки')}
            </label>
          )}
          {!proposal.location && !proposal.capture_time && (
            <p>{t('В файле нет даты съёмки и координат.')}</p>
          )}
          <div className="inline-actions">
            <button
              className="secondary-button"
              disabled={!acceptLocation && !acceptTime}
              onClick={() => void applyMetadata()}
            >
              {t('Применить выбранное')}
            </button>
            <button className="text-button" onClick={() => setProposal(null)}>
              {t('Закрыть')}
            </button>
          </div>
        </div>
      )}
      {error && (
        <div className="form-error" role="alert">
          {error}
        </div>
      )}
      {lightbox && (
        <PhotoViewer
          ownerID={memory.owner_id}
          photos={memory.media.filter((asset) => asset.kind === 'IMAGE' && asset.state === 'READY')}
          selected={lightbox}
          onSelect={setLightbox}
          onClose={() => setLightbox(null)}
        />
      )}
    </div>
  );
}

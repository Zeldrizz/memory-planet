import { t } from '../../i18n/locale';
import { useEffect } from 'react';
import { createPortal } from 'react-dom';
import { ChevronLeft, ChevronRight, X } from 'lucide-react';
import type { MediaAsset } from '../../api/client';
import { ZoomablePhoto } from './ZoomablePhoto';
import { previewURL } from './preview';
import { useDialogFocus } from '../../components/useDialogFocus';

export function PhotoViewer({
  photos,
  ownerID,
  selected,
  onSelect,
  onClose,
}: {
  photos: MediaAsset[];
  ownerID: string;
  selected: string;
  onSelect: (id: string) => void;
  onClose: () => void;
}) {
  const root = useDialogFocus(onClose);
  const index = photos.findIndex((photo) => photo.id === selected);
  const asset = photos[index];
  useEffect(() => {
    const key = (event: KeyboardEvent) => {
      if (event.key === 'ArrowLeft' && index > 0) {
        event.preventDefault();
        onSelect(photos[index - 1].id);
      }
      if (event.key === 'ArrowRight' && index < photos.length - 1) {
        event.preventDefault();
        onSelect(photos[index + 1].id);
      }
    };
    document.addEventListener('keydown', key);
    return () => document.removeEventListener('keydown', key);
  }, [index, photos, onSelect]);
  useEffect(() => {
    if (!asset) {
      onClose();
    }
  }, [asset, onClose]);
  if (!asset) {
    return null;
  }
  const variant = asset.variants.find((item) => item.role === 'DISPLAY');
  return createPortal(
    <section
      ref={root}
      className="lightbox"
      role="dialog"
      aria-modal="true"
      aria-label={t('Просмотр фотографии')}
      onClick={(event) => {
        if (event.target === event.currentTarget) {
          onClose();
        }
      }}
    >
      <button className="lightbox-close" aria-label={t('Закрыть фотографию')} onClick={onClose}>
        <X size={25} />
      </button>
      <button
        className="lightbox-previous"
        aria-label={t('Предыдущее фото')}
        disabled={index <= 0}
        onClick={() => onSelect(photos[index - 1].id)}
      >
        <ChevronLeft />
      </button>
      {variant && (
        <ZoomablePhoto
          key={ownerID + ':' + asset.id}
          onBackdrop={onClose}
          src={previewURL({ owner_id: ownerID, asset_id: asset.id, variant_id: variant.id })}
          alt={asset.caption || t('Фотография')}
          previous={() => {
            if (index > 0) {
              onSelect(photos[index - 1].id);
            }
          }}
          next={() => {
            if (index < photos.length - 1) {
              onSelect(photos[index + 1].id);
            }
          }}
        />
      )}
      <button
        className="lightbox-next"
        aria-label={t('Следующее фото')}
        disabled={index >= photos.length - 1}
        onClick={() => onSelect(photos[index + 1].id)}
      >
        <ChevronRight />
      </button>
      <p aria-live="polite">
        {index + 1} / {photos.length}
        {asset.caption ? ' · ' + asset.caption : ''}
      </p>
    </section>,
    document.body,
  );
}

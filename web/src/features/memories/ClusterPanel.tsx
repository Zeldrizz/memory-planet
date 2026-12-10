import { memoryAuthor } from './attribution';
import { t, formatLocalDate } from '../../i18n/locale';
import { useEffect, useRef, useState } from 'react';
import { ArrowRight, MapPin, X } from 'lucide-react';
import { previewURL } from '../media/preview';
import { api, errorMessage, type MemorySummary } from '../../api/client';
import { resourceKey, type ResourceRef } from '../../api/owner';

export function ClusterPanel({
  token,
  onClose,
  onSelect,
}: {
  token: string;
  onClose: () => void;
  onSelect: (memory: ResourceRef) => void;
}) {
  const [items, setItems] = useState<MemorySummary[]>([]);
  const [cursor, setCursor] = useState('');
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const paging = useRef<AbortController | null>(null);
  const currentToken = useRef(token);
  currentToken.current = token;
  useEffect(() => {
    const abort = new AbortController();
    setBusy(true);
    setError('');
    setItems([]);
    void api<{ items: MemorySummary[]; next_cursor?: string }>('/map/clusters/expand', {
      method: 'POST',
      body: { cluster_token: token },
      signal: abort.signal,
    })
      .then((page) => {
        if (abort.signal.aborted) {
          return;
        }
        setItems(page.items);
        setCursor(page.next_cursor ?? '');
      })
      .catch((e) => {
        if (!abort.signal.aborted) {
          setError(errorMessage(e));
        }
      })
      .finally(() => {
        if (!abort.signal.aborted) {
          setBusy(false);
        }
      });
    return () => {
      abort.abort();
      paging.current?.abort();
      paging.current = null;
    };
  }, [token]);
  const more = async () => {
    if (!cursor || busy || paging.current) {
      return;
    }
    const request = new AbortController();
    paging.current = request;
    setBusy(true);
    setError('');
    try {
      const page = await api<{ items: MemorySummary[]; next_cursor?: string }>(
        '/map/clusters/expand',
        {
          method: 'POST',
          body: { cluster_token: token, cursor },
          signal: request.signal,
        },
      );
      if (request.signal.aborted || currentToken.current !== token) {
        return;
      }
      setItems((old) => [
        ...old,
        ...page.items.filter(
          (item) => !old.some((existing) => resourceKey(existing) === resourceKey(item)),
        ),
      ]);
      setCursor(page.next_cursor ?? '');
    } catch (failure) {
      if (!request.signal.aborted && currentToken.current === token) {
        setError(errorMessage(failure));
      }
    } finally {
      if (paging.current === request) {
        paging.current = null;
        if (currentToken.current === token) {
          setBusy(false);
        }
      }
    }
  };
  return (
    <section className="memory-panel" aria-label={t('Воспоминания в этом месте')}>
      <div className="drawer-header">
        <span className="eyebrow">{t('ВОСПОМИНАНИЯ РЯДОМ')}</span>
        <button
          className="icon-button"
          aria-label={t('Закрыть список воспоминаний')}
          onClick={onClose}
        >
          <X />
        </button>
      </div>
      <h2>{t('Воспоминания в этом месте')}</h2>
      {items.map((item) => {
        const cover = item.cover;
        return (
          <button
            className="memory-list-open"
            key={resourceKey(item)}
            onClick={() => onSelect({ id: item.id, owner_id: item.owner_id })}
          >
            <span className="memory-list-icon">
              <MapPin size={20} />
              {cover && (
                <img
                  src={previewURL(cover)}
                  alt=""
                  loading="lazy"
                  onError={(event) => {
                    event.currentTarget.hidden = true;
                  }}
                />
              )}
            </span>
            <span>
              <strong>{item.title || t('Без названия')}</strong>
              <small>
                {memoryAuthor(item)} ·{' '}
                {item.capture_time?.local
                  ? formatLocalDate(item.capture_time.local, item.capture_time.precision)
                  : t('Дата не указана')}
              </small>
            </span>
            <ArrowRight size={17} />
          </button>
        );
      })}
      {!items.length && !busy && !error && (
        <p className="muted">{t('Здесь больше нет доступных воспоминаний.')}</p>
      )}
      {busy && <p role="status">{t('Загружаем воспоминания…')}</p>}
      {cursor && (
        <button className="secondary-button" disabled={busy} onClick={() => void more()}>
          {t('Показать ещё')}
        </button>
      )}
      {error && (
        <p className="form-error" role="alert">
          {error}
        </p>
      )}
    </section>
  );
}

import { useEffect, useState } from 'react';
import { api, errorMessage, type Memory } from '../../api/client';
import type { components } from '../../api/schema';
import { formatInstant, t } from '../../i18n/locale';
import { ownedPath } from '../../api/owner';
import { memoryAuthor } from './attribution';

type Activity = components['schemas']['MemoryActivity'];
type Page = components['schemas']['MemoryActivityPage'];

function actionLabel(item: Activity): string {
  const actions: Record<Activity['action'], string> = {
    'memory.created': 'Создано воспоминание',
    'memory.imported': 'Импортировано воспоминание',
    'memory.updated': 'Изменено воспоминание',
    'memory.publish': 'Воспоминание добавлено на карту',
    'memory.unpublish': 'Воспоминание снято с публикации',
    'memory.trash': 'Воспоминание перемещено в корзину',
    'memory.restore': 'Воспоминание восстановлено',
    'memory.media_reordered': 'Изменён порядок материалов',
    'media.updated': 'Изменены данные материала',
    'media.purge_requested': 'Удалён материал',
    'attachment.bound': 'Начата загрузка материала',
  };
  return t(actions[item.action]);
}

const fieldLabels: Record<Activity['fields'][number], string> = {
  title: 'Название',
  body_markdown: 'Описание',
  location: 'Место',
  capture_time: 'Дата воспоминания',
  category_id: 'Доступ',
  tag_ids: 'Теги',
  collection_ids: 'Альбомы',
  caption: 'Подпись',
  display_name: 'Название материала',
};

function History({ memory }: { memory: Memory }) {
  const [items, setItems] = useState<Activity[]>([]);
  const [next, setNext] = useState('');
  const [cursor, setCursor] = useState('');
  const [retry, setRetry] = useState(0);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');

  useEffect(() => {
    const abort = new AbortController();
    setLoading(true);
    setError('');
    void api<Page>(
      ownedPath(
        '/memories/' +
          memory.id +
          '/activity' +
          (cursor ? '?cursor=' + encodeURIComponent(cursor) : ''),
        memory.owner_id,
      ),
      { signal: abort.signal },
    )
      .then((page) => {
        if (abort.signal.aborted) {
          return;
        }
        setItems((previous) => (cursor ? [...previous, ...page.items] : page.items));
        setNext(page.next_cursor);
      })
      .catch((failure) => {
        if (!abort.signal.aborted) {
          setError(errorMessage(failure));
        }
      })
      .finally(() => {
        if (!abort.signal.aborted) {
          setLoading(false);
        }
      });
    return () => abort.abort();
  }, [memory.id, memory.owner_id, cursor, retry]);

  return (
    <section className="memory-history" aria-label={t('История изменений')} aria-busy={loading}>
      <h3>{t('История изменений')}</h3>
      {items.length > 0 && (
        <ol>
          {items.map((item) => (
            <li key={item.id}>
              <strong>
                {item.actor_name ||
                  (item.actor_id ? t('Удалённый аккаунт') : t('Участник не указан'))}
              </strong>
              <span>{actionLabel(item)}</span>
              {item.fields.length > 0 && (
                <span className="muted">
                  {item.fields.map((field) => t(fieldLabels[field])).join(', ')}
                </span>
              )}
              <time dateTime={item.created_at}>{formatInstant(item.created_at)}</time>
            </li>
          ))}
        </ol>
      )}
      {loading && <p role="status">{t('Загружаем историю…')}</p>}
      {!loading && !error && items.length === 0 && (
        <p className="muted">{t('Сохранённых событий пока нет.')}</p>
      )}
      {error && (
        <div className="form-error" role="alert">
          <p>{error}</p>
          <button className="text-button" onClick={() => setRetry((value) => value + 1)}>
            {t('Попробовать снова')}
          </button>
        </div>
      )}
      {next && !error && (
        <button className="text-button" disabled={loading} onClick={() => setCursor(next)}>
          {t('Показать ещё')}
        </button>
      )}
    </section>
  );
}

export function MemoryDetails({ memory }: { memory: Memory }) {
  const [open, setOpen] = useState(false);
  // Remount history when a saved edit or attachment result changes the record.
  // The journal is fetched only on demand and never blocks opening a memory.
  const revision = JSON.stringify([memory.owner_id, memory.id, memory.version, memory.media]);
  return (
    <details className="memory-details" onToggle={(event) => setOpen(event.currentTarget.open)}>
      <summary>{t('Автор и история')}</summary>
      <dl className="memory-attribution">
        <div>
          <dt>{t('Добавил')}</dt>
          <dd>{memoryAuthor(memory)}</dd>
        </div>
        <div>
          <dt>{t('Владелец')}</dt>
          <dd>{memory.owner_name || t('Удалённый аккаунт')}</dd>
        </div>
      </dl>
      <p className="field-explanation">
        {t('Материалы занимают место владельца. Участники работают с общей записью.')}
      </p>
      {open && <History key={revision} memory={memory} />}
    </details>
  );
}

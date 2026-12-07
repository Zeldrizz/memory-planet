import { t, formatInstant } from '../../i18n/locale';
import { useCallback, useEffect, useRef, useState } from 'react';
import { api, errorMessage } from '../../api/client';
import type { Common } from './settingsTypes';

export function Audit(props: Common) {
  const { report } = props;
  const [items, setItems] = useState<{ id: string; action: string; created_at: string }[]>([]);
  const [next, setNext] = useState('');
  const request = useRef<AbortController | null>(null);
  const [loading, setLoading] = useState(false);
  const load = useCallback(
    async (cursor = '') => {
      request.current?.abort();
      const abort = new AbortController();
      request.current = abort;
      setLoading(true);
      try {
        const value = await api<{ items: typeof items; next_cursor: string }>(
          '/me/audit-events' + (cursor ? '?cursor=' + encodeURIComponent(cursor) : ''),
          { signal: abort.signal },
        );
        if (abort.signal.aborted) {
          return;
        }
        setItems((old) => (cursor ? [...old, ...value.items] : value.items));
        setNext(value.next_cursor);
      } catch (error) {
        if (!abort.signal.aborted) {
          report(errorMessage(error));
        }
      } finally {
        if (!abort.signal.aborted) {
          setLoading(false);
        }
      }
    },
    [report],
  );
  useEffect(() => {
    void load();
    return () => request.current?.abort();
  }, [load]);
  const labels: Record<string, string> = {
    'memory.created': t('Создано воспоминание'),
    'memory.updated': t('Изменено воспоминание'),
    'memory.publish': t('Опубликовано воспоминание'),
    'memory.unpublish': t('Воспоминание убрано с карты'),
    'memory.trash': t('Запись перемещена в корзину'),
    'memory.restore': t('Запись восстановлена в «Личное»'),
    'memory.purge': t('Начато окончательное удаление'),
    'group.created': t('Создана группа людей'),
    'group.membership_changed': t('Изменён состав группы'),
    'category.created': t('Создана категория'),
    'category.grants_changed': t('Изменён доступ к категории'),
    'person.block': t('Пользователь заблокирован'),
    'person.unfriend': t('Пользователь удалён из друзей'),
    'profile.updated': t('Изменён профиль'),
    'upload.created': t('Начата загрузка файла'),
  };
  return (
    <>
      <p className="muted">{t('Последние изменения в вашем аккаунте и воспоминаниях.')}</p>
      {items.map((item) => (
        <div className="settings-row" key={item.id}>
          <span>
            <strong>{labels[item.action] ?? t('Изменена библиотека или её настройки')}</strong>
            <small>{formatInstant(item.created_at)}</small>
          </span>
        </div>
      ))}
      {next && (
        <button className="secondary-button" disabled={loading} onClick={() => void load(next)}>
          {t('Показать ещё')}
        </button>
      )}
    </>
  );
}

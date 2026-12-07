import type { ReactNode } from 'react';
import { useLayoutEffect, useEffect, useRef, useState } from 'react';
import { ArrowLeft, ArrowRight, Search, Users, X } from 'lucide-react';
import { directory, errorMessage } from '../../api/client';
import { Avatar } from '../../components/Avatar';
import { useDialogFocus } from '../../components/useDialogFocus';
import { t } from '../../i18n/locale';

export type AudienceScope = 'all' | 'me' | 'friends';
export interface FriendChoice {
  id: string;
  user_id: string;
  handle: string;
  display_name: string;
  avatar?: string;
}
interface Props {
  scope: AudienceScope;
  friendName?: string;
  onScope: (scope: AudienceScope) => void;
  onChooseFriend: () => void;
  onHeight?: (height: number) => void;
  children?: ReactNode;
}

/** The same audience controls drive both the list and the map. */
export function MemoryAudience({
  scope,
  friendName,
  onScope,
  onChooseFriend,
  onHeight,
  children,
}: Props) {
  const root = useRef<HTMLDivElement>(null);
  // Scope and friend selection change the panel height. Measure before paint
  // so the globe never renders underneath the expanded controls.
  useLayoutEffect(() => {
    if (!onHeight || !root.current) {
      return;
    }
    const update = () => onHeight(root.current?.getBoundingClientRect().height ?? 0);
    const observer = new ResizeObserver(update);
    observer.observe(root.current);
    update();
    return () => {
      observer.disconnect();
      onHeight(0);
    };
  }, [onHeight, scope, friendName]);
  return (
    <div className="memory-audience" ref={root}>
      <div className="audience-options" role="group" aria-label={t('Чьи воспоминания показывать')}>
        {(
          [
            { value: 'all', label: t('Все') },
            { value: 'me', label: t('Мои') },
            { value: 'friends', label: t('Друзья') },
          ] as const
        ).map((item) => (
          <button
            key={item.value}
            aria-pressed={scope === item.value}
            onClick={() => onScope(item.value)}
          >
            {item.label}
          </button>
        ))}
      </div>
      {scope === 'friends' && (
        <div className="audience-friends">
          {friendName && (
            <div className="viewing-friend" aria-live="polite">
              <small>{t('Воспоминания друга')}</small>
              <strong>{friendName}</strong>
            </div>
          )}
          <button
            className="text-button choose-friend"
            onClick={onChooseFriend}
            aria-haspopup="dialog"
          >
            <Users size={18} />
            {friendName ? t('Другой друг') : t('Выбрать друга')}
          </button>
          <button
            className="secondary-button leave-friend"
            aria-pressed={!friendName}
            onClick={() => onScope('friends')}
          >
            {friendName && <ArrowLeft size={17} />}
            {t('Все друзья')}
          </button>
        </div>
      )}
      {children}
    </div>
  );
}

export function FriendPicker({
  onSelect,
  onClose,
  onManage,
}: {
  onSelect: (friend: FriendChoice) => void;
  onClose: () => void;
  onManage: () => void;
}) {
  const ref = useDialogFocus(onClose);
  const [friends, setFriends] = useState<FriendChoice[]>([]);
  const [query, setQuery] = useState('');
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [retry, setRetry] = useState(0);
  useEffect(() => {
    const abort = new AbortController();
    setLoading(true);
    setError('');
    void directory<FriendChoice>('/friends', { signal: abort.signal })
      .then((result) => {
        if (!abort.signal.aborted) {
          setFriends(result.items);
        }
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
  }, [retry]);
  const search = query.trim().toLocaleLowerCase().replace(/^@/, '');
  const matches = friends.filter((friend) =>
    (friend.display_name + ' ' + friend.handle).toLocaleLowerCase().includes(search),
  );
  return (
    <div
      className="friend-picker-backdrop"
      onClick={(event) => {
        if (event.target === event.currentTarget) {
          onClose();
        }
      }}
    >
      <section
        ref={ref}
        className="friend-picker"
        role="dialog"
        aria-modal="true"
        aria-labelledby="friend-picker-title"
        aria-describedby="friend-picker-description"
      >
        <header>
          <h2 id="friend-picker-title">{t('Чьи воспоминания посмотрим?')}</h2>
          <button className="icon-button" aria-label={t('Закрыть выбор друга')} onClick={onClose}>
            <X size={22} />
          </button>
        </header>
        <p id="friend-picker-description">
          {t('Здесь видны только воспоминания, которыми друзья поделились с вами.')}
        </p>
        <label className="friend-search">
          <Search size={18} />
          <input
            autoComplete="off"
            type="search"
            aria-label={t('Найти друга')}
            placeholder={t('Имя или @имя пользователя')}
            value={query}
            onChange={(event) => setQuery(event.target.value)}
          />
        </label>
        <div className="friend-choices" aria-busy={loading}>
          {loading ? (
            <p role="status">{t('Загружаем друзей…')}</p>
          ) : error ? (
            <div>
              <p className="form-error" role="alert">
                {error}
              </p>
              <button className="secondary-button" onClick={() => setRetry((value) => value + 1)}>
                {t('Попробовать снова')}
              </button>
            </div>
          ) : matches.length ? (
            matches.map((friend) => (
              <button
                className="friend-choice"
                key={friend.user_id}
                onClick={() => onSelect(friend)}
              >
                <Avatar value={friend.avatar} />
                <span>
                  <strong>{friend.display_name}</strong>
                  <small>@{friend.handle}</small>
                </span>
                <ArrowRight size={18} />
              </button>
            ))
          ) : (
            <p role="status">
              {friends.length
                ? t('Друг не найден. Попробуйте другое имя.')
                : t('Пока нет друзей. Добавьте друга, чтобы делиться воспоминаниями.')}
            </p>
          )}
        </div>
        <footer>
          <button className="secondary-button" onClick={onManage}>
            <Users size={18} />
            {t('Добавить друзей')}
          </button>
          <button className="text-button" onClick={onClose}>
            {t('Назад')}
          </button>
        </footer>
      </section>
    </div>
  );
}

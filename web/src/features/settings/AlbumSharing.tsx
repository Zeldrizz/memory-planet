import { useId, useState } from 'react';
import { ChevronDown, Search } from 'lucide-react';
import type { LibraryNode } from '../../api/client';
import { t } from '../../i18n/locale';
import type { Friend } from './settingsTypes';
import { Person } from './Person';

type Member = NonNullable<LibraryNode['members']>[number];

export function AlbumSharing({ album, friends }: { album?: LibraryNode; friends: Friend[] }) {
  const [audience, setAudience] = useState(
    album?.category_id
      ? 'category:' + album.category_id
      : album?.share_with_friends || album?.members?.length
        ? 'selected'
        : 'private',
  );
  const helpID = useId();
  const [selection, setSelection] = useState<Member[] | null>(null);
  const [search, setSearch] = useState('');
  // Friends can arrive after the album. Derive legacy grants until the first edit
  // so an asynchronous directory response cannot silently clear existing access.
  const members: Member[] =
    selection ??
    (album?.share_with_friends
      ? friends.map((friend) => ({
          user_id: friend.user_id,
          role: album.collaborative ? 'editor' : 'viewer',
        }))
      : (album?.members ?? []));
  const query = search.trim().toLocaleLowerCase();
  const visibleFriends = friends.filter((friend) =>
    (friend.display_name + ' ' + friend.handle).toLocaleLowerCase().includes(query),
  );
  const update = (id: string, role?: Member['role']) => {
    setSelection([
      ...members.filter((member) => member.user_id !== id),
      ...(role ? [{ user_id: id, role }] : []),
    ]);
  };
  return (
    <div className="album-sharing-field">
      <fieldset className="album-audience">
        <legend>{t('Кто видит альбом')}</legend>
        <div className="album-audience-options">
          {[
            { value: 'private', label: t('Только мне') },
            { value: 'selected', label: t('Выбранные друзья') },
            ...(album?.category_id
              ? [{ value: 'category:' + album.category_id, label: t('Текущая категория доступа') }]
              : []),
          ].map((option) => (
            <label key={option.value}>
              <input
                type="radio"
                name="audience"
                value={option.value}
                checked={audience === option.value}
                onChange={() => setAudience(option.value)}
              />
              <span>{option.label}</span>
            </label>
          ))}
        </div>
      </fieldset>
      <input
        type="hidden"
        name="members"
        value={JSON.stringify(audience === 'selected' ? members : [])}
      />
      {audience === 'selected' && (
        <fieldset className="album-members">
          <legend>{t('С кем поделиться')}</legend>
          <p id={helpID} className="album-sharing-help">
            {t('Выберите друзей. По умолчанию они смогут только смотреть альбом.')}
          </p>
          {!!friends.length && (
            <label className="album-friend-search">
              <Search size={18} aria-hidden="true" />
              <input
                type="search"
                aria-label={t('Найти друга')}
                placeholder={t('Имя или @ник')}
                value={search}
                onChange={(event) => setSearch(event.target.value)}
              />
            </label>
          )}
          {!friends.length && <p className="muted">{t('Сначала пригласите человека в друзья.')}</p>}
          {friends.length > 0 && !visibleFriends.length && (
            <p className="muted">{t('Друзья не найдены')}</p>
          )}
          {visibleFriends.map((friend) => {
            const member = members.find((item) => item.user_id === friend.user_id);
            return (
              <div className="album-member" key={friend.user_id}>
                <label className="check-row">
                  <input
                    type="checkbox"
                    aria-label={t('Доступ для ') + friend.display_name}
                    checked={!!member}
                    aria-describedby={helpID}
                    onChange={(event) =>
                      update(friend.user_id, event.target.checked ? 'viewer' : undefined)
                    }
                  />
                  <Person person={friend} />
                </label>
                {member && (
                  <div className="album-member-role">
                    <select
                      aria-label={t('Права для ') + friend.display_name}
                      value={member.role}
                      onChange={(event) =>
                        update(friend.user_id, event.target.value as Member['role'])
                      }
                    >
                      <option value="viewer">{t('Просмотр')}</option>
                      <option value="editor">{t('Редактор')}</option>
                    </select>
                    <ChevronDown size={16} aria-hidden="true" />
                  </div>
                )}
              </div>
            );
          })}
          <p className="album-sharing-help">
            {t(
              'Просмотр — во вкладке «Друзья». Редактор также видит записи на своей карте, может менять их и добавлять новые.',
            )}
          </p>
        </fieldset>
      )}
      {audience !== 'private' && (
        <p className="album-sharing-help">
          {t(
            'Место для новых записей и файлов списывается у вас. Только вы управляете доступом. Если убрать участника, его записи и файлы останутся в альбоме.',
          )}
        </p>
      )}
    </div>
  );
}

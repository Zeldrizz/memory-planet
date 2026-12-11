import { t } from '../../i18n/locale';
import { useEffect, useState } from 'react';
import { api, directory, errorMessage, type Memory } from '../../api/client';
import { ownedPath } from '../../api/owner';
import { MediaGallery } from '../media/MediaGallery';

interface Person {
  user_id: string;
  display_name: string;
  handle: string;
}
export function AudiencePreview({ memory }: { memory: Memory }) {
  const [people, setPeople] = useState<Person[] | null>(null);
  const [friends, setFriends] = useState<Person[] | null>(null);
  const [viewer, setViewer] = useState('');
  const [preview, setPreview] = useState<{ allowed: boolean; memory?: Memory } | null>(null);
  const [error, setError] = useState('');
  useEffect(() => {
    const abort = new AbortController();
    setPeople(null);
    setFriends(null);
    setError('');
    void Promise.all([
      directory<Person>(
        ownedPath('/memories/' + memory.id + '/audience-preview', memory.owner_id),
        { signal: abort.signal },
      ),
      directory<Person>('/friends', { signal: abort.signal }),
    ])
      .then(([audience, list]) => {
        if (abort.signal.aborted) {
          return;
        }
        setPeople(audience.items);
        setFriends(list.items);
      })
      .catch((e) => {
        if (!abort.signal.aborted) {
          setError(errorMessage(e));
        }
      });
    return () => abort.abort();
  }, [memory.id, memory.owner_id, memory.version]);
  useEffect(() => {
    setPreview(null);
    if (!viewer) {
      return;
    }
    const abort = new AbortController();
    void api<{ allowed: boolean; memory?: Memory }>(
      ownedPath('/memories/' + memory.id + '/preview-as/' + viewer, memory.owner_id),
      { signal: abort.signal },
    )
      .then((value) => {
        if (!abort.signal.aborted) {
          setPreview(value);
        }
      })
      .catch((e) => {
        if (!abort.signal.aborted) {
          setError(errorMessage(e));
        }
      });
    return () => abort.abort();
  }, [viewer, memory.id, memory.owner_id, memory.version]);
  return (
    <div className="audience-preview">
      {!error && (
        <p role="status">
          {memory.state === 'DRAFT'
            ? t('Черновик виден только вам.')
            : people === null
              ? t('Проверяем доступ…')
              : people.length
                ? t('Видно вам и друзьям: ') +
                  people.map((person) => person.display_name).join(', ')
                : t('Это воспоминание видно только вам.')}
        </p>
      )}
      {!!friends?.length && (
        <label>
          {t('Проверить доступ друга')}
          <select
            value={viewer}
            onChange={(e) => {
              setViewer(e.target.value);
              setError('');
            }}
          >
            <option value="">{t('Выберите друга')}</option>
            {friends.map((friend) => (
              <option key={friend.user_id} value={friend.user_id}>
                {friend.display_name} · @{friend.handle}
              </option>
            ))}
          </select>
        </label>
      )}
      {preview && (
        <div className="friend-preview" role="status">
          {preview.allowed && preview.memory ? (
            <>
              <small>{t('Друг видит это воспоминание так')}</small>
              <h3>{preview.memory.title || t('Без названия')}</h3>
              <div className="memory-text">{preview.memory.body_markdown}</div>
              <MediaGallery memory={preview.memory} userID={viewer} onChanged={() => {}} />
            </>
          ) : (
            <p>{t('Этот друг не видит воспоминание и его файлы.')}</p>
          )}
        </div>
      )}
      {error && (
        <p className="form-error" role="alert">
          {error}
        </p>
      )}
    </div>
  );
}

export function ProposedAudience({ category, groups }: { category: string; groups: string[] }) {
  const [names, setNames] = useState<string[] | null>(null);
  const [error, setError] = useState('');
  const groupKey = groups.join(',');
  useEffect(() => {
    setNames(null);
    setError('');
    if (!category) {
      setNames([]);
      return;
    }
    const abort = new AbortController();
    void directory<Person>('/access-categories/' + category + '/audience-preview', {
      method: 'POST',
      body: { proposed_group_ids: groupKey ? groupKey.split(',') : [] },
      signal: abort.signal,
    })
      .then((page) => setNames(page.items.map((person) => person.display_name)))
      .catch((e) => {
        if (!abort.signal.aborted) {
          setError(errorMessage(e));
        }
      });
    return () => abort.abort();
  }, [category, groupKey]);
  return (
    <p className="audience-summary" role="status">
      {error ||
        (names === null
          ? t('Проверяем доступ…')
          : names.length
            ? t('Будет видно вам и друзьям: ') + names.join(', ')
            : t('Будет видно только вам.'))}
    </p>
  );
}

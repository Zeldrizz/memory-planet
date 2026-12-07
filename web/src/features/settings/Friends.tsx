import { t } from '../../i18n/locale';
import { useEffect, useState, type FormEvent } from 'react';
import { ArrowRight } from 'lucide-react';
import { api, directory, errorMessage } from '../../api/client';
import type { Friend, Props, Common } from './settingsTypes';
import { Person } from './Person';

export function Friends(props: Common & Pick<Props, 'onBrowse'>) {
  const { report } = props;
  const [friends, setFriends] = useState<Friend[]>([]);
  const [incoming, setIncoming] = useState<Friend[]>([]);
  const [outgoing, setOutgoing] = useState<Friend[]>([]);
  const [blocks, setBlocks] = useState<Friend[]>([]);
  useEffect(() => {
    const abort = new AbortController();
    void Promise.all(
      [
        '/friends',
        '/friend-requests?direction=incoming',
        '/friend-requests?direction=outgoing',
        '/me/blocks',
      ].map((path) => directory<Friend>(path, { signal: abort.signal })),
    )
      .then(([a, b, c, d]) => {
        if (abort.signal.aborted) {
          return;
        }
        setFriends(a.items);
        setIncoming(b.items);
        setOutgoing(c.items);
        setBlocks(d.items);
      })
      .catch((error) => {
        if (!abort.signal.aborted) {
          report(errorMessage(error));
        }
      });
    return () => abort.abort();
  }, [props.revision, report]);
  const request = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    void props.run(
      () =>
        api('/friend-requests', { method: 'POST', body: { target_handle: data.get('handle') } }),
      'friend-request',
    );
  };
  const respond = (person: Friend, accept: boolean) =>
    props.run(() =>
      api('/friend-requests/' + person.id + (accept ? '/accept' : ''), {
        method: accept ? 'POST' : 'DELETE',
        version: { kind: 'friendship', id: person.id, value: person.version },
      }),
    );
  return (
    <>
      <p className="muted">
        {t(
          'Новые друзья не увидят ваши воспоминания автоматически. Вы сами выбираете, чем поделиться.',
        )}
      </p>
      <form className="inline-form" data-dirty-scope="friend-request" onSubmit={request}>
        <label className="friend-handle-field">
          {t('Имя пользователя друга')}
          <input name="handle" placeholder="username" pattern="[a-z0-9_]{3,32}" required />
        </label>
        <button className="secondary-button" disabled={props.busy}>
          {t('Пригласить')}
        </button>
      </form>
      {!!incoming.length && (
        <>
          <h3>{t('Входящие приглашения')}</h3>
          {incoming.map((person) => (
            <div className="settings-row" key={person.id}>
              <Person person={person} />
              <div className="inline-actions">
                <button className="text-button" onClick={() => void respond(person, true)}>
                  {t('Принять')}
                </button>
                <button className="text-button danger" onClick={() => void respond(person, false)}>
                  {t('Отклонить')}
                </button>
              </div>
            </div>
          ))}
        </>
      )}
      {!!outgoing.length && (
        <>
          <h3>{t('Отправленные приглашения')}</h3>
          {outgoing.map((person) => (
            <div className="settings-row" key={person.id}>
              <Person person={person} />
              <button className="text-button" onClick={() => void respond(person, false)}>
                {t('Отменить')}
              </button>
            </div>
          ))}
        </>
      )}
      <h3>
        {t('Друзья · ')}
        {friends.length}
      </h3>
      {!friends.length && <p className="muted">{t('Пригласите близких по имени пользователя.')}</p>}
      {friends.map((person) => (
        <div className="settings-row friend-row" key={person.id}>
          <Person person={person} />
          <div className="inline-actions">
            {props.onBrowse && (
              <button
                className="secondary-button"
                onClick={() => props.onBrowse?.({ author: person.user_id }, person.display_name)}
              >
                {t('Воспоминания друга')}
                <ArrowRight size={16} />
              </button>
            )}
            <button
              className="text-button danger"
              onClick={() => {
                if (window.confirm(t('Удалить из друзей и закрыть общий доступ?'))) {
                  void props.run(() => api('/friends/' + person.user_id, { method: 'DELETE' }));
                }
              }}
            >
              {t('Удалить')}
            </button>
            <button
              className="text-button danger"
              onClick={() => {
                if (
                  window.confirm(
                    t(
                      'Заблокировать пользователя? Старые группы не восстановятся после разблокировки.',
                    ),
                  )
                ) {
                  void props.run(() => api('/me/blocks/' + person.user_id, { method: 'PUT' }));
                }
              }}
            >
              {t('Заблокировать')}
            </button>
          </div>
        </div>
      ))}
      {!!blocks.length && (
        <>
          <h3>{t('Заблокированные')}</h3>
          {blocks.map((person) => (
            <div className="settings-row" key={person.user_id}>
              <Person person={person} />
              <button
                className="text-button"
                onClick={() =>
                  void props.run(() => api('/me/blocks/' + person.user_id, { method: 'DELETE' }))
                }
              >
                {t('Разблокировать')}
              </button>
            </div>
          ))}
        </>
      )}
    </>
  );
}

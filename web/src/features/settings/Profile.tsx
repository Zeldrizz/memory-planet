import { t, formatInstant } from '../../i18n/locale';
import { useEffect, useState, type FormEvent } from 'react';
import { api, errorMessage, type User } from '../../api/client';
import { Avatar, avatarColors, avatarSymbols } from '../../components/Avatar';
import type { SessionInfo, Props, Common } from './settingsTypes';

export function Profile(props: Common & Props) {
  const { report } = props;
  const [sessions, setSessions] = useState<SessionInfo[]>([]);
  useEffect(() => {
    const abort = new AbortController();
    void api<{ items: SessionInfo[] }>('/me/sessions', { signal: abort.signal })
      .then((value) => {
        if (!abort.signal.aborted) {
          setSessions(value.items);
        }
      })
      .catch((error) => {
        if (!abort.signal.aborted) {
          report(errorMessage(error));
        }
      });
    return () => abort.abort();
  }, [props.revision, report]);
  const submit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    void props.run(async () => {
      const user = await api<User>('/me', {
        method: 'PATCH',
        body: {
          display_name: data.get('name'),
          locale: data.get('locale'),
          display_timezone: data.get('timezone'),
          avatar: data.get('avatar_symbol') + '-' + data.get('avatar_color'),
          map_preferences: {
            labels: data.get('map_labels'),
            simplified: data.get('map_simplified') === 'on',
            remember_view: data.get('map_remember') === 'on',
          },
        },
        version: { kind: 'user', id: props.session.user.id, value: props.session.user.version },
      });
      props.onSession({ ...props.session, user });
    }, 'profile');
  };
  const removeAccount = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    if (data.get('confirmation') !== props.session.user.handle) {
      return;
    }
    void props.run(async () => {
      await api('/me/deletion', {
        method: 'POST',
        body: { current_password: data.get('password'), confirmation: 'DELETE_ACCOUNT' },
        version: { kind: 'user', id: props.session.user.id, value: props.session.user.version },
      });
      props.onSignedOut();
    }, 'deletion');
  };
  const password = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    void props.run(async () => {
      await api('/me/password', {
        method: 'PUT',
        body: { current_password: data.get('current'), new_password: data.get('next') },
      });
      props.onSignedOut();
    }, 'password');
  };
  return (
    <>
      <div className="profile-identity">
        <strong>@{props.session.user.handle}</strong>
        <span>{props.session.user.email}</span>
      </div>
      <form className="settings-form" data-dirty-scope="profile" onSubmit={submit}>
        <label>
          {t('Ваше имя')}
          <input
            name="name"
            defaultValue={props.session.user.display_name}
            required
            maxLength={100}
          />
        </label>
        <div className="field-row">
          <label>
            {t('Язык')}
            <select aria-label={t('Язык')} name="locale" defaultValue={props.session.user.locale}>
              <option value="ru">{t('Русский')}</option>
              <option value="en">English</option>
            </select>
          </label>
          <label>
            {t('Часовой пояс')}
            <input
              name="timezone"
              list="timezones"
              defaultValue={props.session.user.display_timezone}
              required
              placeholder="Europe/Moscow"
            />
          </label>
        </div>
        <datalist id="timezones">
          {['Europe/Moscow', 'Asia/Seoul', 'Asia/Tashkent', 'UTC'].map((zone) => (
            <option key={zone} value={zone} />
          ))}
        </datalist>
        <fieldset className="profile-preferences">
          <legend>{t('Аватар')}</legend>
          <Avatar value={props.session.user.avatar} />
          <div className="field-row">
            <label>
              {t('Символ')}
              <select
                aria-label={t('Символ')}
                name="avatar_symbol"
                defaultValue={props.session.user.avatar?.split('-')[0] ?? 'planet'}
              >
                {avatarSymbols().map((item) => (
                  <option key={item.id} value={item.id}>
                    {item.name}
                  </option>
                ))}
              </select>
            </label>
            <label>
              {t('Цвет')}
              <select
                aria-label={t('Цвет')}
                name="avatar_color"
                defaultValue={props.session.user.avatar?.split('-')[1] ?? 'sage'}
              >
                {avatarColors().map((item) => (
                  <option key={item.id} value={item.id}>
                    {item.name}
                  </option>
                ))}
              </select>
            </label>
          </div>
        </fieldset>
        <fieldset className="profile-preferences">
          <legend>{t('Вид карты')}</legend>
          <label>
            {t('Названия на карте')}
            <select
              aria-label={t('Названия на карте')}
              name="map_labels"
              defaultValue={props.session.user.map_preferences?.labels ?? 'local'}
            >
              <option value="local">{t('Местные названия')}</option>
              <option value="ru">{t('Русский, если есть перевод')}</option>
              <option value="en">{t('Английский, если есть перевод')}</option>
            </select>
          </label>
          <label className="check-row">
            <input
              name="map_simplified"
              type="checkbox"
              defaultChecked={props.session.user.map_preferences?.simplified ?? false}
            />
            {t('Упрощённый вид без объёмных зданий')}
          </label>
          <label className="check-row">
            <input
              name="map_remember"
              type="checkbox"
              defaultChecked={props.session.user.map_preferences?.remember_view ?? true}
            />
            {t('Запоминать последний ракурс в этом браузере')}
          </label>
          <small>{t('Место на карте останется прежним.')}</small>
        </fieldset>
        <button className="primary-button" disabled={props.busy}>
          {t('Сохранить профиль')}
        </button>
      </form>
      <h3>{t('Входы в аккаунт')}</h3>
      {sessions.map((item) => (
        <div className="settings-row" key={item.id}>
          <span>
            <strong>{item.current ? t('Этот браузер') : t('Другой браузер')}</strong>
            <small>
              {t('Активность: ')}
              {formatInstant(item.last_seen_at)}
            </small>
          </span>
          {!item.current && (
            <button
              className="text-button danger"
              onClick={() =>
                void props.run(() => api('/me/sessions/' + item.id, { method: 'DELETE' }))
              }
            >
              {t('Завершить')}
            </button>
          )}
        </div>
      ))}
      <details className="settings-details">
        <summary>{t('Изменить пароль')}</summary>
        <form className="settings-form" data-dirty-scope="password" onSubmit={password}>
          <label>
            {t('Текущий пароль')}
            <input name="current" type="password" autoComplete="current-password" required />
          </label>
          <label>
            {t('Новый пароль')}
            <input
              name="next"
              type="password"
              autoComplete="new-password"
              minLength={15}
              maxLength={128}
              required
            />
          </label>
          <p className="muted">
            {t('После смены пароля нужно будет заново войти на всех устройствах.')}
          </p>
          <button className="secondary-button" disabled={props.busy}>
            {t('Сменить пароль')}
          </button>
        </form>
      </details>
      <details className="settings-details danger-zone">
        <summary>{t('Удалить аккаунт и библиотеку')}</summary>
        <p>
          {t(
            'Сначала сохраните экспорт в разделе «Хранилище», если хотите оставить копию воспоминаний.',
          )}
        </p>
        <p>
          {t(
            'После подтверждения все сеансы завершатся, доступ и связи с друзьями закроются сразу. Файлы удаляются фоновыми задачами; при исправном хранилище — в течение 24 часов. Защищённые резервные копии хранятся до 30 дней, и восстановление не возвращает доступ к удалённому аккаунту.',
          )}
        </p>
        <form className="settings-form" data-dirty-scope="deletion" onSubmit={removeAccount}>
          <label>
            {t('Текущий пароль')}
            <input name="password" type="password" autoComplete="current-password" required />
          </label>
          <label>
            {t('Введите имя пользователя для подтверждения: ')}
            {props.session.user.handle}
            <input
              name="confirmation"
              autoComplete="off"
              required
              pattern={props.session.user.handle}
            />
          </label>
          <button className="secondary-button danger" disabled={props.busy}>
            {t('Удалить аккаунт без возможности восстановления')}
          </button>
        </form>
      </details>
    </>
  );
}

import { useCallback, useEffect, useState, type FormEvent } from 'react';
import { ArrowLeft, HardDrive, LogOut, Search, Shield, Users, X } from 'lucide-react';
import { api, APIError, errorMessage, setCSRF, type Session } from '../../api/client';
import type { components } from '../../api/schema';
import { AuthDialog } from '../auth/AuthDialog';
import { useDialogFocus } from '../../components/useDialogFocus';
import { formatBytes, formatInstant, setLocale, t, useLocale } from '../../i18n/locale';
import './admin.css';

type Account = components['schemas']['AdminAccount'];
type Policy = components['schemas']['AdminStoragePolicy'];
type Accounts = components['schemas']['AdminAccounts'];
type Audit = components['schemas']['AdminAudit'];
type Options = Parameters<typeof api>[1];
type Run = (path: string, options: Options, message: string) => Promise<boolean>;
const MB = 1024 * 1024;
const stateName = (a: Account) =>
  a.blocked
    ? t('Заблокирован')
    : {
        ACTIVE: t('Активен'),
        PENDING_VERIFICATION: t('Ждёт подтверждения почты'),
        DELETING: t('Удаляется'),
        DELETED: t('Удалён'),
      }[a.state];

export default function AdminApp() {
  useLocale();
  const [session, setSession] = useState<Session | null>(null);
  const [loading, setLoading] = useState(true);
  const [auth, setAuth] = useState(false);
  const [error, setError] = useState('');
  useEffect(() => {
    const abort = new AbortController();
    void api<Session>('/auth/session', { signal: abort.signal })
      .then((value) => {
        if (abort.signal.aborted) {
          return;
        }
        setSession(value);
        setCSRF(value.csrf_token);
        setLocale(value.user.locale);
      })
      .catch((e) => {
        if (!abort.signal.aborted && !(e instanceof APIError && e.status === 401)) {
          setError(errorMessage(e));
        }
      })
      .finally(() => {
        if (!abort.signal.aborted) {
          setLoading(false);
        }
      });
    return () => abort.abort();
  }, []);
  const onExpired = useCallback(() => {
    setSession(null);
    setCSRF('');
  }, []);
  const logout = async () => {
    try {
      await api('/auth/logout', { method: 'POST' });
      setSession(null);
      setCSRF('');
    } catch (e) {
      setError(errorMessage(e));
    }
  };
  return (
    <main className="admin-app">
      <header className="admin-header">
        <a href="/" className="secondary-button">
          <ArrowLeft size={18} />
          {t('К карте')}
        </a>
        <span>
          <Shield size={20} />
          {t('Управление аккаунтами')}
        </span>
        {session && (
          <button className="secondary-button" onClick={() => void logout()}>
            <LogOut size={18} />
            {t('Выйти')}
          </button>
        )}
      </header>
      {error && (
        <p className="form-error" role="alert">
          {error}
        </p>
      )}
      {loading ? (
        <p role="status">{t('Проверяем доступ…')}</p>
      ) : !session ? (
        <section className="admin-access">
          <h1>{t('Вход для администратора')}</h1>
          <p>{t('Войдите в аккаунт, которому оператор сервера назначил права администратора.')}</p>
          <button className="primary-button" onClick={() => setAuth(true)}>
            {t('Войти')}
          </button>
        </section>
      ) : !session.user.is_admin ? (
        <section className="admin-access">
          <h1>{t('Доступ ограничен')}</h1>
          <p>{t('У этого аккаунта нет прав администратора.')}</p>
          <a href="/" className="primary-button">
            {t('Вернуться к карте')}
          </a>
        </section>
      ) : (
        <Dashboard session={session} onExpired={onExpired} />
      )}
      {auth && (
        <AuthDialog
          onClose={() => setAuth(false)}
          onLogin={(value) => {
            setSession(value);
            setCSRF(value.csrf_token);
            setLocale(value.user.locale);
            setAuth(false);
            setError('');
          }}
        />
      )}
    </main>
  );
}

function Dashboard({ session, onExpired }: { session: Session; onExpired: () => void }) {
  const [tab, setTab] = useState<'accounts' | 'policy' | 'audit'>('accounts');
  const [query, setQuery] = useState('');
  const [status, setStatus] = useState('');
  const [cursor, setCursor] = useState('');
  const [searchInput, setSearchInput] = useState('');
  const [revision, setRevision] = useState(0);
  const [accounts, setAccounts] = useState<Accounts>({ items: [] });
  const [policy, setPolicy] = useState<Policy | null>(null);
  const [audit, setAudit] = useState<Audit>({ items: [] });
  const [auditCursor, setAuditCursor] = useState('');
  const [selected, setSelected] = useState<Account | null>(null);
  const [error, setError] = useState('');
  const [message, setMessage] = useState('');
  const [loading, setLoading] = useState(true);
  const [busy, setBusy] = useState(false);
  useEffect(() => {
    const abort = new AbortController();
    setLoading(true);
    setError('');
    const params = new URLSearchParams({ q: query, status, cursor });
    void Promise.all([
      api<Accounts>('/admin/users?' + params, { signal: abort.signal }),
      api<Policy>('/admin/storage-policy', { signal: abort.signal }),
      api<Audit>('/admin/audit' + (auditCursor ? '?cursor=' + auditCursor : ''), {
        signal: abort.signal,
      }),
    ])
      .then(([a, p, history]) => {
        if (abort.signal.aborted) {
          return;
        }
        setAccounts(a);
        setPolicy(p);
        setAudit(history);
      })
      .catch((e) => {
        if (abort.signal.aborted) {
          return;
        }
        if (e instanceof APIError && (e.status === 401 || e.status === 403)) {
          onExpired();
        } else {
          setError(errorMessage(e));
        }
      })
      .finally(() => {
        if (!abort.signal.aborted) {
          setLoading(false);
        }
      });
    return () => abort.abort();
  }, [query, status, cursor, auditCursor, revision, onExpired]);
  const run: Run = async (path, options, success) => {
    setBusy(true);
    setError('');
    setMessage('');
    try {
      await api(path, options);
      setMessage(success);
      setLoading(true);
      setRevision((value) => value + 1);
      setAuditCursor('');
      return true;
    } catch (e) {
      if (e instanceof APIError && e.status === 401) {
        onExpired();
      } else {
        setError(errorMessage(e));
      }
      return false;
    } finally {
      setBusy(false);
    }
  };
  const navigate = (next: typeof tab) => {
    setTab(next);
    setError('');
    setMessage('');
  };
  return (
    <>
      <div className="admin-dashboard" inert={!!selected}>
        <div className="admin-heading">
          <div>
            <p className="admin-eyebrow">Memory Planet · @{session.user.handle}</p>
            <h1>{t('Аккаунты и хранилище')}</h1>
            <p>
              {t(
                'Здесь доступны только настройки аккаунтов. Воспоминания и файлы пользователей остаются приватными.',
              )}
            </p>
          </div>
          <button
            className="secondary-button"
            disabled={loading || busy}
            onClick={() => {
              setRevision((v) => v + 1);
              setMessage('');
            }}
          >
            {t('Обновить')}
          </button>
        </div>
        <nav className="admin-tabs" aria-label={t('Разделы управления')}>
          <button
            aria-current={tab === 'accounts' ? 'page' : undefined}
            onClick={() => navigate('accounts')}
          >
            <Users size={18} />
            {t('Пользователи')}
          </button>
          <button
            aria-current={tab === 'policy' ? 'page' : undefined}
            onClick={() => navigate('policy')}
          >
            <HardDrive size={18} />
            {t('Общий лимит')}
          </button>
          <button
            aria-current={tab === 'audit' ? 'page' : undefined}
            onClick={() => navigate('audit')}
          >
            <Shield size={18} />
            {t('Журнал')}
          </button>
        </nav>
        {!selected && error && (
          <p className="form-error" role="alert">
            {error}
          </p>
        )}
        {message && (
          <p className="form-message" role="status">
            {message}
          </p>
        )}
        {loading && <p role="status">{t('Загружаем данные…')}</p>}
        <div aria-busy={loading || busy}>
          {tab === 'accounts' && (
            <>
              <form
                className="admin-search"
                onSubmit={(event) => {
                  event.preventDefault();
                  setQuery(searchInput.trim());
                  setCursor('');
                }}
              >
                <label>
                  <span>{t('Имя, ник или email')}</span>
                  <input
                    value={searchInput}
                    maxLength={200}
                    onChange={(event) => setSearchInput(event.target.value)}
                    placeholder={t('Найти пользователя')}
                  />
                </label>
                <label>
                  <span>{t('Состояние')}</span>
                  <select
                    aria-label={t('Состояние')}
                    value={status}
                    onChange={(event) => {
                      setStatus(event.target.value);
                      setCursor('');
                    }}
                  >
                    <option value="">{t('Все аккаунты')}</option>
                    <option value="active">{t('Активные')}</option>
                    <option value="blocked">{t('Заблокированные')}</option>
                    <option value="pending">{t('Ждут подтверждения')}</option>
                    <option value="deleted">{t('Удалённые')}</option>
                  </select>
                </label>
                <button className="primary-button" type="submit">
                  <Search size={18} />
                  {t('Найти')}
                </button>
              </form>
              {!loading && !accounts.items.length && <p>{t('Пользователи не найдены.')}</p>}
              <div className="admin-account-grid">
                {accounts.items.map((a) => (
                  <article className="admin-account" key={a.id}>
                    <div className="admin-account-name">
                      <h2>{a.display_name || t('Удалённый аккаунт')}</h2>
                      <span className={'admin-badge' + (a.blocked ? ' blocked' : '')}>
                        {stateName(a)}
                      </span>
                    </div>
                    <p className="admin-identity">
                      @{a.handle || '—'}
                      <br />
                      {a.email || '—'}
                    </p>
                    {a.is_admin && (
                      <p className="admin-role">
                        <Shield size={16} />
                        {t('Администратор')}
                      </p>
                    )}
                    <dl className="admin-usage">
                      <div>
                        <dt>{t('Занято')}</dt>
                        <dd>{formatBytes(a.committed_bytes)}</dd>
                      </div>
                      <div>
                        <dt>{t('Резерв загрузок')}</dt>
                        <dd>{formatBytes(a.reserved_bytes)}</dd>
                      </div>
                      <div>
                        <dt>{t('Лимит')}</dt>
                        <dd>{formatBytes(a.limit_bytes)}</dd>
                      </div>
                    </dl>
                    <p className="admin-hint">
                      {a.uses_default ? t('Общий лимит') : t('Индивидуальный лимит')}
                      {a.committed_bytes + a.reserved_bytes > a.limit_bytes && (
                        <> · {t('Лимит превышен')}</>
                      )}
                    </p>
                    <button
                      className="secondary-button"
                      disabled={loading || busy}
                      onClick={() => {
                        setSelected(a);
                        setError('');
                        setMessage('');
                      }}
                    >
                      {t('Управлять аккаунтом')}
                      <span className="sr-only"> @{a.handle}</span>
                    </button>
                  </article>
                ))}
              </div>
              <div className="admin-pagination">
                {cursor && (
                  <button
                    className="secondary-button"
                    disabled={loading}
                    onClick={() => setCursor('')}
                  >
                    {t('В начало списка')}
                  </button>
                )}
                {accounts.next_cursor && (
                  <button
                    className="secondary-button"
                    disabled={loading}
                    onClick={() => setCursor(accounts.next_cursor!)}
                  >
                    {t('Следующие 50')}
                  </button>
                )}
              </div>
            </>
          )}
          {tab === 'policy' && policy && (
            <PolicyEditor
              key={policy.version}
              policy={policy}
              disabled={busy || loading}
              run={run}
            />
          )}
          {tab === 'audit' && (
            <section className="admin-audit">
              <h2>{t('Действия администраторов')}</h2>
              <p>
                {t(
                  'Записываются причина, автор, время и изменённый лимит. Названий и содержимого файлов в журнале нет.',
                )}
              </p>
              {!loading && !audit.items.length && <p>{t('Изменений пока нет.')}</p>}
              <ol>
                {audit.items.map((item) => (
                  <li key={item.id}>
                    <strong>{actionLabel(item.action)}</strong>
                    <time dateTime={item.created_at}>{formatInstant(item.created_at)}</time>
                    <p>{item.reason}</p>
                    <dl>
                      <div>
                        <dt>{t('Администратор')}</dt>
                        <dd>{item.actor_id}</dd>
                      </div>
                      <div>
                        <dt>{t('Аккаунт')}</dt>
                        <dd>{item.target_id || t('Общий лимит')}</dd>
                      </div>
                      {item.limit_bytes !== null && (
                        <div>
                          <dt>{t('Изменение лимита')}</dt>
                          <dd>
                            {formatBytes(item.previous_limit_bytes ?? 0)} →{' '}
                            {formatBytes(item.limit_bytes)}
                          </dd>
                        </div>
                      )}
                    </dl>
                  </li>
                ))}
              </ol>
              <div className="admin-pagination">
                {auditCursor !== '' && (
                  <button
                    className="secondary-button"
                    onClick={() => setAuditCursor('')}
                    disabled={loading}
                  >
                    {t('Последние действия')}
                  </button>
                )}
                {audit.next_cursor && (
                  <button
                    className="secondary-button"
                    onClick={() => setAuditCursor(audit.next_cursor!)}
                    disabled={loading}
                  >
                    {t('Более ранние действия')}
                  </button>
                )}
              </div>
            </section>
          )}
        </div>
      </div>
      {selected && (
        <AccountEditor
          account={selected}
          policy={policy}
          ownID={session.user.id}
          busy={busy}
          error={error}
          run={run}
          onClose={() => {
            if (!busy) {
              setSelected(null);
              setError('');
            }
          }}
        />
      )}
    </>
  );
}

function QuotaInput({
  value,
  onChange,
  disabled,
}: {
  value: string;
  onChange: (value: string) => void;
  disabled?: boolean;
}) {
  return (
    <label>
      {t('Размер хранилища, МБ')}
      <input
        type="number"
        min="0"
        max="1073741824"
        step="any"
        inputMode="decimal"
        value={value}
        onChange={(event) => onChange(event.target.value)}
        required
        disabled={disabled}
      />
      <small>{t('1024 МБ = 1 ГБ. Ноль запрещает новые загрузки.')}</small>
    </label>
  );
}
function toBytes(value: string) {
  const bytes = Number(value) * MB;
  if (!value.trim() || !Number.isSafeInteger(bytes) || bytes < 0 || bytes > 2 ** 50) {
    throw new Error(t('Укажите корректный размер в МБ.'));
  }
  return bytes;
}
function Reason({ name = 'reason' }: { name?: string }) {
  return (
    <label>
      {t('Причина изменения')}
      <input
        name={name}
        required
        maxLength={200}
        placeholder={t('Кратко опишите причину для журнала')}
      />
    </label>
  );
}
function PolicyEditor({ policy, disabled, run }: { policy: Policy; disabled: boolean; run: Run }) {
  const [value, setValue] = useState(String(policy.default_limit_bytes / MB));
  const [all, setAll] = useState(false);
  const [error, setError] = useState('');
  const submit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setError('');
    const form = new FormData(event.currentTarget);
    try {
      const limit = toBytes(value);
      if (
        !window.confirm(
          all
            ? t(
                'Установить этот лимит всем пользователям и удалить индивидуальные исключения? Файлы сохранятся.',
              )
            : t(
                'Изменить общий лимит? Он будет применён к новым аккаунтам и пользователям без индивидуального лимита. Файлы сохранятся.',
              ),
        )
      ) {
        return;
      }
      await run(
        '/admin/storage-policy',
        {
          method: 'PUT',
          version: { kind: 'admin-policy', id: 'global', value: policy.version },
          body: { limit_bytes: limit, apply_to_all: all, reason: form.get('reason') },
        },
        t('Общий лимит обновлён.'),
      );
    } catch (e) {
      setError((e as Error).message);
    }
  };
  return (
    <section className="admin-policy admin-surface">
      <h2>{t('Общий лимит хранилища')}</h2>
      <p>
        {t('По умолчанию его получают новые аккаунты и пользователи без индивидуального лимита.')}
      </p>
      <form onSubmit={submit}>
        <fieldset disabled={disabled}>
          <QuotaInput value={value} onChange={setValue} />
          <label className="admin-check">
            <input
              type="checkbox"
              checked={all}
              onChange={(event) => setAll(event.target.checked)}
            />
            <span>{t('Применить ко всем, включая индивидуальные лимиты')}</span>
          </label>
          <p className="admin-hint">
            {t(
              'При уменьшении лимита файлы сохраняются. Если место уже занято, новые загрузки будут недоступны до освобождения места или увеличения лимита.',
            )}
          </p>
          <Reason />
          <button className="primary-button" type="submit">
            {t('Сохранить общий лимит')}
          </button>
        </fieldset>
      </form>
      {error && (
        <p className="form-error" role="alert">
          {error}
        </p>
      )}
    </section>
  );
}
function AccountEditor({
  account: a,
  policy,
  ownID,
  busy,
  error,
  run,
  onClose,
}: {
  account: Account;
  policy: Policy | null;
  ownID: string;
  busy: boolean;
  error: string;
  run: Run;
  onClose: () => void;
}) {
  const [dirty, setDirty] = useState(false);
  const close = () => {
    if (!busy && (!dirty || window.confirm(t('Закрыть без сохранения изменений?')))) {
      onClose();
    }
  };
  const focus = useDialogFocus(close);
  const [quota, setQuota] = useState(String(a.limit_bytes / MB));
  const [inherit, setInherit] = useState(a.uses_default);
  const [localError, setLocalError] = useState('');
  const editable = a.state === 'ACTIVE' || a.state === 'PENDING_VERIFICATION';
  const accessAllowed = editable && !a.is_admin && a.id !== ownID;
  const quotaSubmit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setLocalError('');
    const data = new FormData(event.currentTarget);
    try {
      const limit = inherit ? (policy?.default_limit_bytes ?? a.limit_bytes) : toBytes(quota);
      if (
        limit < a.committed_bytes + a.reserved_bytes &&
        !window.confirm(
          t(
            'Новый лимит меньше занятого места. Файлы сохранятся, новые загрузки будут запрещены. Продолжить?',
          ),
        )
      ) {
        return;
      }
      if (
        await run(
          '/admin/users/' + a.id + '/quota',
          {
            method: 'PUT',
            version: { kind: 'admin-quota', id: a.id, value: a.quota_version },
            body: {
              use_default: inherit,
              ...(!inherit ? { limit_bytes: limit } : {}),
              reason: data.get('reason'),
            },
          },
          t('Лимит пользователя обновлён.'),
        )
      ) {
        onClose();
      }
    } catch (e) {
      setLocalError((e as Error).message);
    }
  };
  const accessSubmit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    const action = (event.nativeEvent as SubmitEvent).submitter?.getAttribute('value') ?? 'block';
    const revoke = action === 'revoke';
    const question = revoke
      ? t('Завершить все сеансы этого пользователя? Он сможет войти снова.')
      : a.blocked
        ? t('Разблокировать аккаунт? Пользователь сможет войти с прежним паролем.')
        : t('Заблокировать аккаунт и завершить все его сеансы? Файлы пользователя сохранятся.');
    if (!window.confirm(question)) {
      return;
    }
    if (
      await run(
        '/admin/users/' + a.id + (revoke ? '/revoke-sessions' : '/block'),
        {
          method: revoke ? 'POST' : 'PUT',
          version: { kind: 'admin-user', id: a.id, value: a.version },
          body: { reason: data.get('reason'), ...(!revoke ? { blocked: !a.blocked } : {}) },
        },
        revoke
          ? t('Все сеансы пользователя завершены.')
          : a.blocked
            ? t('Аккаунт разблокирован.')
            : t('Аккаунт заблокирован.'),
      )
    ) {
      onClose();
    }
  };
  return (
    <div className="admin-overlay">
      <section
        ref={focus}
        className="admin-editor"
        role="dialog"
        aria-modal="true"
        aria-labelledby="admin-account-title"
      >
        <header>
          <div>
            <h2 id="admin-account-title">{a.display_name || t('Удалённый аккаунт')}</h2>
            <p>
              @{a.handle} · {stateName(a)}
            </p>
          </div>
          <button
            className="icon-button"
            disabled={busy}
            onClick={close}
            aria-label={t('Закрыть управление аккаунтом')}
          >
            <X size={22} />
          </button>
        </header>
        <div className="admin-editor-body" onChange={() => setDirty(true)}>
          <dl className="admin-metadata">
            <div>
              <dt>Email</dt>
              <dd>{a.email || '—'}</dd>
            </div>
            <div>
              <dt>ID</dt>
              <dd>{a.id}</dd>
            </div>
            <div>
              <dt>{t('Дата регистрации')}</dt>
              <dd>{formatInstant(a.created_at)}</dd>
            </div>
          </dl>
          <form onSubmit={quotaSubmit}>
            <h3>{t('Хранилище')}</h3>
            <p>
              {t('Занято')}: {formatBytes(a.committed_bytes)} · {t('Резерв загрузок')}:{' '}
              {formatBytes(a.reserved_bytes)}
            </p>
            <fieldset disabled={busy || !editable}>
              <label className="admin-check">
                <input
                  type="checkbox"
                  checked={inherit}
                  onChange={(event) => setInherit(event.target.checked)}
                />
                <span>
                  {t('Использовать общий лимит')}
                  {policy && ` (${formatBytes(policy.default_limit_bytes)})`}
                </span>
              </label>
              <QuotaInput
                value={
                  inherit ? String((policy?.default_limit_bytes ?? a.limit_bytes) / MB) : quota
                }
                onChange={setQuota}
                disabled={inherit}
              />
              <Reason />
              <button className="primary-button" type="submit">
                {t('Сохранить лимит')}
              </button>
            </fieldset>
          </form>
          <form onSubmit={accessSubmit}>
            <h3>{t('Доступ к аккаунту')}</h3>
            {!accessAllowed ? (
              <p>
                {a.is_admin
                  ? t('Аккаунты администраторов защищены от блокировки через панель.')
                  : t('Удаляемый или удалённый аккаунт изменять нельзя.')}
              </p>
            ) : (
              <p>
                {t(
                  'Блокировка запрещает вход и завершает действующие сеансы. Она не удаляет файлы и не меняет доступ друзей к уже опубликованным воспоминаниям.',
                )}
              </p>
            )}
            <fieldset disabled={busy || !accessAllowed}>
              <Reason />
              <div className="admin-actions">
                <button
                  type="submit"
                  value="block"
                  className={a.blocked ? 'primary-button' : 'secondary-button danger'}
                >
                  {a.blocked ? t('Разблокировать аккаунт') : t('Заблокировать аккаунт')}
                </button>
                <button type="submit" value="revoke" className="secondary-button">
                  {t('Завершить все сеансы')}
                </button>
              </div>
            </fieldset>
          </form>
          {(error || localError) && (
            <p role="alert" className="form-error">
              {error || localError}
            </p>
          )}
          {busy && <p role="status">{t('Сохраняем изменения…')}</p>}
        </div>
      </section>
    </div>
  );
}
function actionLabel(value: string) {
  return (
    (
      {
        'account.block': t('Блокировка аккаунта'),
        'account.unblock': t('Разблокировка аккаунта'),
        'account.revoke_sessions': t('Завершение сеансов'),
        'quota.override': t('Индивидуальный лимит'),
        'quota.inherit': t('Возврат к общему лимиту'),
        'quota.default': t('Изменение общего лимита'),
        'quota.all': t('Лимит применён ко всем аккаунтам'),
      } as Record<string, string>
    )[value] ?? value
  );
}

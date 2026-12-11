import { useOperationPolling } from '../../hooks/useOperationPolling';
import { t } from '../../i18n/locale';
import { useCallback, useEffect, useRef, useState, type ReactNode } from 'react';
import {
  Check,
  Folder,
  HardDrive,
  Shield,
  Tag,
  UserRound,
  Users,
  ArrowLeft,
  ArrowRight,
  LogOut,
} from 'lucide-react';
import { APIError, errorMessage, type Operation } from '../../api/client';
import { Avatar } from '../../components/Avatar';
import { ArchivesPanel } from './ArchivesPanel';
import type { Tab, Props } from './settingsTypes';
import { Profile } from './Profile';
import { Friends } from './Friends';
import { Organization, type OrganizationKind } from './Organization';
import { Storage } from './Storage';
import { Audit } from './Audit';
export type { LibrarySelection } from './settingsTypes';

export function SettingsDialog(props: Props) {
  const { onDirty } = props;
  const tabs: { id: Tab; title: string; icon: ReactNode }[] = [
    { id: 'profile', title: t('Личные данные'), icon: <UserRound size={17} /> },
    { id: 'friends', title: t('Друзья'), icon: <Users size={17} /> },
    { id: 'audience-groups', title: t('Группы друзей'), icon: <Users size={17} /> },
    { id: 'access-categories', title: t('Кто видит воспоминания'), icon: <Shield size={17} /> },
    { id: 'tags', title: t('Теги'), icon: <Tag size={17} /> },
    { id: 'collections', title: t('Альбомы'), icon: <Folder size={17} /> },
    { id: 'storage', title: t('Хранилище'), icon: <HardDrive size={17} /> },
    { id: 'audit', title: t('История действий'), icon: <Shield size={17} /> },
  ];
  const [tab, setTab] = useState<Tab | null>(props.initialTab ?? null);
  const content = useRef<HTMLDivElement>(null);
  const dirtyScopes = useRef(new Map<string, number>());
  const dirtySequence = useRef(0);
  const viewEpoch = useRef(0);
  const mounted = useRef(true);
  const pending = useRef(new Map<number, number>());
  const announceDirty = () => onDirty(dirtyScopes.current.size > 0);
  const markDirty = (scope = 'grants') => {
    dirtyScopes.current.set(scope, ++dirtySequence.current);
    announceDirty();
  };
  const isDirty = useCallback((scope: string) => dirtyScopes.current.has(scope), []);
  const beforeLeave = () => {
    if (dirtyScopes.current.size && !window.confirm(t('Выйти без сохранения изменений?'))) {
      return false;
    }
    dirtyScopes.current.clear();
    announceDirty();
    viewEpoch.current++;
    setBusy(false);
    setOperation(null);
    setError('');
    setMessage('');
    return true;
  };
  const switchTab = (next: Tab | null) => {
    if (next === tab || !beforeLeave()) {
      return;
    }
    setOperation(null);
    setTab(next);
    setError('');
    setMessage('');
  };
  useEffect(() => {
    content.current?.scrollTo(0, 0);
    content.current?.querySelector<HTMLElement>('h2')?.focus();
  }, [tab]);
  useEffect(() => {
    mounted.current = true;
    const warn = (event: BeforeUnloadEvent) => {
      if (dirtyScopes.current.size) {
        event.preventDefault();
        event.returnValue = '';
      }
    };
    window.addEventListener('beforeunload', warn);
    return () => {
      mounted.current = false;
      onDirty(false);
      window.removeEventListener('beforeunload', warn);
    };
  }, [onDirty]);
  const [error, setError] = useState('');
  const [message, setMessage] = useState('');
  const [busy, setBusy] = useState(false);
  useEffect(() => {
    if (!error) {
      return;
    }
    const frame = requestAnimationFrame(() =>
      content.current?.querySelector('[role="alert"]')?.scrollIntoView({ block: 'nearest' }),
    );
    return () => cancelAnimationFrame(frame);
  }, [error]);
  const [revision, setRevision] = useState(0);
  const [operation, setOperation] = useState<Operation | null>(null);
  const run = async (
    task: (isUnchanged: () => boolean, isSameView: () => boolean) => Promise<unknown>,
    commitScope?: string,
  ) => {
    const epoch = viewEpoch.current;
    const submittedDirty = commitScope ? dirtyScopes.current.get(commitScope) : undefined;
    const isCurrent = () => mounted.current && viewEpoch.current === epoch;
    pending.current.set(epoch, (pending.current.get(epoch) ?? 0) + 1);
    setBusy(true);
    setOperation(null);
    setError('');
    setMessage('');
    try {
      const result = await task(
        () =>
          isCurrent() && (!commitScope || dirtyScopes.current.get(commitScope) === submittedDirty),
        isCurrent,
      );
      props.onChanged();
      if (!isCurrent()) {
        return;
      }
      if (result && typeof result === 'object' && 'operation_id' in result) {
        setOperation(result as Operation);
        setMessage(t('Доступ изменён. Завершаем сохранение…'));
      } else {
        setMessage(t('Изменения сохранены.'));
      }
      if (commitScope && dirtyScopes.current.get(commitScope) === submittedDirty) {
        dirtyScopes.current.delete(commitScope);
        announceDirty();
      }
      setRevision((value) => value + 1);
    } catch (failure) {
      if (isCurrent()) {
        setError(
          failure instanceof APIError &&
            failure.code === 'invalid_credentials' &&
            (commitScope === 'password' || commitScope === 'deletion')
            ? t('Текущий пароль указан неверно.')
            : errorMessage(failure),
        );
      }
    } finally {
      const remaining = (pending.current.get(epoch) ?? 1) - 1;
      if (remaining) {
        pending.current.set(epoch, remaining);
      } else {
        pending.current.delete(epoch);
      }
      if (isCurrent()) {
        setBusy(remaining > 0);
      }
    }
  };
  useOperationPolling(operation, (updated) => {
    setOperation(updated);
    if (updated.privacy_state === 'DURABLE') {
      setMessage(t('Настройки доступа сохранены.'));
    }
  });
  const common = { run, busy, revision, report: setError, markDirty, isDirty, beforeLeave };
  return (
    <section
      aria-label={t('Профиль и настройки')}
      className={'settings-dialog' + (tab ? ' settings-detail-open' : '')}
    >
      <header className="settings-header">
        <button
          data-settings-back
          className="secondary-button settings-back"
          onClick={() => (tab ? switchTab(null) : props.onClose())}
        >
          <ArrowLeft size={19} />
          {tab ? t('Все настройки') : t('К карте')}
        </button>
        <span>{t('Профиль и настройки')}</span>
        <button className="text-button settings-map-link" onClick={props.onClose}>
          {t('Закрыть настройки')}
        </button>
      </header>
      <div className="settings-layout">
        <nav className="settings-section-nav" aria-label={t('Разделы настроек')}>
          <div className="settings-account">
            <Avatar value={props.session.user.avatar} />
            <div>
              <strong>{props.session.user.display_name}</strong>
              <small>@{props.session.user.handle}</small>
            </div>
          </div>
          {tabs.map((item) => (
            <button
              data-settings-section={item.id}
              key={item.id}
              aria-current={tab === item.id ? 'page' : undefined}
              className={tab === item.id ? 'active' : ''}
              onClick={() => switchTab(item.id)}
            >
              {item.icon}
              <span>{item.title}</span>
              <ArrowRight size={16} />
            </button>
          ))}
          {props.session.user.is_admin && (
            <a
              className="admin-settings-link"
              href="/admin"
              onClick={(event) => {
                if (!beforeLeave()) {
                  event.preventDefault();
                }
              }}
            >
              <Shield size={18} />
              {t('Управление аккаунтами')}
              <ArrowRight size={16} />
            </a>
          )}
          <button className="settings-signout" onClick={props.onLogout}>
            <LogOut size={18} />
            <span>{t('Выйти из аккаунта')}</span>
          </button>
        </nav>
        <div
          ref={content}
          className="settings-content"
          role="region"
          tabIndex={0}
          aria-labelledby="settings-title"
          onChangeCapture={(event) => {
            const form = (event.target as HTMLElement).closest('form');
            if (form) {
              markDirty(form.dataset.dirtyScope ?? 'form');
            }
          }}
        >
          <h2 id="settings-title" tabIndex={-1}>
            {tab ? tabs.find((item) => item.id === tab)?.title : t('Настройки вашей планеты')}
          </h2>
          {!tab && (
            <div className="settings-welcome">
              <Avatar value={props.session.user.avatar} />
              <h3>{props.session.user.display_name}</h3>
              <p>
                {t(
                  'Здесь можно изменить профиль, добавить друзей и настроить доступ к воспоминаниям.',
                )}
              </p>
              <button className="primary-button" onClick={() => switchTab('profile')}>
                {t('Изменить профиль')}
                <ArrowRight size={18} />
              </button>
            </div>
          )}
          {tab === 'profile' && <Profile {...common} {...props} />}
          {tab === 'friends' && <Friends {...common} onBrowse={props.onBrowse} />}
          {tab && ['audience-groups', 'access-categories', 'tags', 'collections'].includes(tab) && (
            <Organization
              key={tab}
              {...common}
              onBrowse={props.onBrowse}
              kind={tab as OrganizationKind}
            />
          )}
          {tab === 'storage' && (
            <>
              <Storage {...common} />
              <ArchivesPanel
                userID={props.session.user.id}
                onChanged={props.onChanged}
                report={setError}
              />
            </>
          )}
          {tab === 'audit' && <Audit {...common} />}
          {error && (
            <div className="form-error" role="alert">
              {error}
            </div>
          )}
          {message && (
            <div className="form-message" role="status">
              <Check size={16} />
              {message}
            </div>
          )}
        </div>
      </div>
    </section>
  );
}

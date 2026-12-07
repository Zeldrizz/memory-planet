import { t, currentLocale } from '../../i18n/locale';
import { useState, type FormEvent } from 'react';
import { ArrowRight, Mail, X } from 'lucide-react';
import { api, errorMessage, setCSRF, type Session } from '../../api/client';
import { useDialogFocus } from '../../components/useDialogFocus';

type Mode = 'login' | 'register' | 'recover' | 'resend' | 'verify' | 'reset';
interface Props {
  onClose: () => void;
  onLogin: (session: Session) => void;
  initialMode?: Mode;
}
export function AuthDialog({ onClose, onLogin, initialMode = 'login' }: Props) {
  const dialog = useDialogFocus(onClose);
  const [mode, setMode] = useState<Mode>(initialMode);
  const [error, setError] = useState('');
  const [message, setMessage] = useState('');
  const [busy, setBusy] = useState(false);
  const title = {
    login: t('Вход в аккаунт'),
    register: t('Создать аккаунт'),
    recover: t('Сброс пароля'),
    resend: t('Подтверждение почты'),
    verify: t('Подтвердите адрес'),
    reset: t('Новый пароль'),
  }[mode];
  const changeMode = (next: Mode) => {
    if (mode === 'verify' || mode === 'reset') {
      window.history.replaceState(null, '', '/');
    }
    setMode(next);
    setError('');
    setMessage('');
  };
  const submit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setBusy(true);
    setError('');
    setMessage('');
    const data = new FormData(event.currentTarget);
    const value = (key: string) => String(data.get(key) ?? '');
    try {
      if (mode === 'login') {
        const session = await api<Session>('/auth/login', {
          method: 'POST',
          body: { email: value('email'), password: value('password') },
        });
        setCSRF(session.csrf_token);
        onLogin(session);
        return;
      }
      if (mode === 'register') {
        await api('/auth/register', {
          method: 'POST',
          body: {
            email: value('email'),
            password: value('password'),
            handle: value('handle'),
            display_name: value('display_name'),
            locale: currentLocale(),
          },
        });
        setMessage(
          t(
            'Проверьте почту: если адрес доступен для регистрации, там будет ссылка для подтверждения.',
          ),
        );
      }
      if (mode === 'recover') {
        await api('/auth/password-reset-requests', {
          method: 'POST',
          body: { email: value('email') },
        });
        setMessage(
          t('Если адрес зарегистрирован, мы отправили инструкции. Ссылка действует 30 минут.'),
        );
      }
      if (mode === 'resend') {
        await api('/auth/resend-verification', { method: 'POST', body: { email: value('email') } });
        setMessage(
          t(
            'Если адрес ожидает подтверждения, мы отправили новое письмо. Проверьте также папку «Спам».',
          ),
        );
      }
      if (mode === 'verify' || mode === 'reset') {
        const token = new URLSearchParams(window.location.hash.slice(1)).get('token') ?? '';
        await api(mode === 'verify' ? '/auth/verify-email' : '/auth/password-resets', {
          method: 'POST',
          body:
            mode === 'verify'
              ? { token, password: value('password') }
              : { token, new_password: value('password') },
        });
        window.history.replaceState(null, '', '/');
        setMode('login');
        setMessage(
          mode === 'verify'
            ? t('Адрес подтверждён. Теперь можно войти.')
            : t('Пароль изменён. Войдите с новым паролем.'),
        );
      }
    } catch (failure) {
      setError(errorMessage(failure));
    } finally {
      setBusy(false);
    }
  };
  return (
    <div
      className="modal-backdrop"
      onClick={(event) => {
        if (event.target === event.currentTarget) {
          onClose();
        }
      }}
    >
      <section
        ref={dialog}
        className="auth-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby="auth-title"
      >
        <button className="close-button" onClick={onClose} aria-label={t('Закрыть окно входа')}>
          <X size={20} />
        </button>
        <img className="auth-logo" src="/planet.svg" alt="" />
        <span className="eyebrow">MEMORY PLANET</span>
        <h2 id="auth-title">{title}</h2>
        <p className="muted">{t('Сохраняйте воспоминания и возвращайтесь к любимым местам.')}</p>
        <form onSubmit={submit}>
          {mode === 'register' && (
            <div className="field-row">
              <label>
                {t('Ваше имя')}
                <input
                  name="display_name"
                  autoComplete="name"
                  maxLength={100}
                  required
                  placeholder={t('Как к вам обращаться')}
                />
              </label>
              <label>
                {t('Имя пользователя')}
                <input
                  name="handle"
                  autoComplete="username"
                  pattern="[a-z0-9_]{3,32}"
                  minLength={3}
                  maxLength={32}
                  required
                  placeholder="your_planet"
                />
              </label>
            </div>
          )}
          {(mode === 'register' || mode === 'login' || mode === 'recover' || mode === 'resend') && (
            <label>
              Email
              <input
                name="email"
                type="email"
                autoComplete="email"
                required
                placeholder="you@example.com"
              />
            </label>
          )}
          {mode !== 'recover' && mode !== 'resend' && (
            <label>
              {mode === 'verify' ? t('Пароль, выбранный при регистрации') : t('Пароль')}
              <input
                name="password"
                type="password"
                autoComplete={
                  mode === 'register' || mode === 'reset' ? 'new-password' : 'current-password'
                }
                minLength={mode === 'register' || mode === 'reset' ? 15 : undefined}
                maxLength={128}
                required
                placeholder={
                  mode === 'register' || mode === 'reset'
                    ? t('Не менее 15 символов')
                    : t('Ваш пароль')
                }
              />
            </label>
          )}
          {(mode === 'recover' || mode === 'resend') && (
            <p className="muted">{t('Укажите email, с которым вы создавали аккаунт.')}</p>
          )}
          {error && (
            <div className="form-error" role="alert">
              {error}
            </div>
          )}
          {message && (
            <div className="form-message" role="status">
              <Mail size={18} />
              <span>{message}</span>
            </div>
          )}
          <button className="primary-button full-width" disabled={busy}>
            {busy
              ? t('Пожалуйста, подождите…')
              : mode === 'login'
                ? t('Войти')
                : mode === 'register'
                  ? t('Создать аккаунт')
                  : mode === 'recover' || mode === 'resend'
                    ? t('Отправить письмо')
                    : t('Подтвердить')}
            <ArrowRight size={18} />
          </button>
        </form>
        <div className="auth-links">
          <button
            disabled={busy}
            onClick={() => changeMode(mode === 'login' ? 'register' : 'login')}
          >
            {mode === 'login' ? t('Впервые здесь? Создать аккаунт') : t('Вернуться ко входу')}
          </button>
          {mode === 'login' && (
            <button disabled={busy} onClick={() => changeMode('recover')}>
              {t('Не помню пароль')}
            </button>
          )}
          {(mode === 'login' || mode === 'register' || mode === 'recover') && (
            <button disabled={busy} onClick={() => changeMode('resend')}>
              {t('Не пришло письмо подтверждения')}
            </button>
          )}
        </div>
      </section>
    </div>
  );
}

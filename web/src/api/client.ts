import { t } from '../i18n/locale';
import type { components } from './schema';
export type MapPreferences = components['schemas']['MapPreferences'];
export type User = components['schemas']['User'];
export type Session = components['schemas']['Session'];
export type MapConfig = components['schemas']['MapConfig'];
export type Location = components['schemas']['Location'];
export type Memory = components['schemas']['Memory'];
export type MemorySummary = components['schemas']['MemorySummary'];
export type LibraryNode = components['schemas']['LibraryNode'];
export type Operation = components['schemas']['Operation'];
export type MediaVariant = components['schemas']['MediaVariant'];
export type MediaAsset = components['schemas']['MediaAsset'];
export type MapPreview = components['schemas']['MapPreview'];

let csrf = '';
export function setCSRF(value: string) {
  csrf = value;
}
export class APIError extends Error {
  status: number;
  code: string;
  fields?: Record<string, string>;
  constructor(status: number, code: string, fields?: Record<string, string>) {
    super(code);
    this.status = status;
    this.code = code;
    this.fields = fields;
  }
}
export async function api<T>(
  path: string,
  options: {
    method?: string;
    body?: unknown;
    version?: { kind: string; id: string; value: number };
    key?: string;
    signal?: AbortSignal;
  } = {},
): Promise<T> {
  const method = options.method ?? 'GET';
  const headers: Record<string, string> = { Accept: 'application/json' };
  if (options.body !== undefined) {
    headers['Content-Type'] = 'application/json';
  }
  if (method !== 'GET' && method !== 'HEAD') {
    headers['X-CSRF-Token'] = csrf;
    headers['Idempotency-Key'] = options.key ?? crypto.randomUUID();
  }
  if (options.version) {
    headers['If-Match'] =
      `"${options.version.kind}:${options.version.id}:${options.version.value}"`;
  }
  const response = await fetch('/api/v1' + path, {
    method,
    headers,
    credentials: 'same-origin',
    cache: 'no-store',
    body: options.body === undefined ? undefined : JSON.stringify(options.body),
    signal: options.signal,
  });
  if (!response.ok) {
    const problem = await response.json().catch(() => ({ code: 'request_failed' }));
    throw new APIError(response.status, problem.code, problem.field_errors);
  }
  if (response.status === 204) {
    return undefined as T;
  }
  return response.json() as Promise<T>;
}
// Load complete small directories before publishing them to selectors. Abort and
// failures propagate: a partial page must never look like the whole audience.
export async function directory<
  T extends {
    id?: string;
    user_id?: string;
    name?: string;
    display_name?: string;
    is_private_system?: boolean;
  },
>(path: string, options: Parameters<typeof api>[1] = {}): Promise<{ items: T[] }> {
  const items = new Map<string, T>();
  const cursors = new Set<string>();
  let cursor = '';
  do {
    const params = new URLSearchParams(path.split('?')[1]);
    params.set('limit', '100');
    if (cursor) {
      params.set('cursor', cursor);
    }
    const page = await api<{ items: T[]; next_cursor?: string }>(
      path.split('?')[0] + '?' + params,
      options,
    );
    for (const item of page.items) {
      const id = item.id ?? item.user_id;
      if (!id) {
        throw new APIError(502, 'invalid_response');
      }
      items.set(id, item);
    }
    cursor = page.next_cursor ?? '';
    if (cursor && cursors.has(cursor)) {
      throw new APIError(502, 'invalid_cursor');
    }
    cursors.add(cursor);
  } while (cursor);
  return {
    items: [...items.values()].sort(
      (a, b) =>
        Number(b.is_private_system ?? false) - Number(a.is_private_system ?? false) ||
        (a.name ?? a.display_name ?? '').localeCompare(b.name ?? b.display_name ?? ''),
    ),
  };
}

export function errorMessage(error: unknown): string {
  if (error instanceof APIError) {
    if (error.fields) {
      return Object.values(error.fields).join(' ');
    }
    return (
      (
        {
          account_blocked: t('Аккаунт заблокирован администратором. Вход недоступен.'),
          operation_not_allowed: t('Для этого действия недостаточно прав.'),
          invalid_credentials: t('Неверный адрес или пароль.'),
          email_verification_required: t('Подтвердите адрес по ссылке из письма.'),
          invalid_token: t('Ссылка недействительна или уже использована. Запросите новую.'),
          authentication_required: t('Войдите в аккаунт, чтобы продолжить.'),
          csrf_failed: t('Сессия изменилась. Обновите страницу и повторите действие.'),
          version_conflict: t(
            'Запись уже изменена в другой вкладке. Обновите её перед сохранением.',
          ),
          resource_not_found: t('Запись недоступна или удалена.'),
          rate_limited: t('Слишком много попыток. Подождите немного и повторите.'),
          quota_exceeded: t('Недостаточно места. Откройте настройки хранения.'),
          media_limit_exceeded: t('В одном воспоминании можно сохранить до 1000 файлов.'),
          archive_capacity_exceeded: t(
            'Достигнут лимит временных архивов. Дождитесь завершения или очистки предыдущих операций.',
          ),
          dependency_unavailable: t('Сервис временно недоступен. Повторите запрос немного позже.'),
          state_conflict: t('Состояние изменилось. Обновите данные и повторите действие.'),
          empty_published_memory: t('Добавьте текст или готовый файл перед публикацией.'),
          payload_too_large: t('Размер превышает разрешённый лимит.'),
        } as Record<string, string>
      )[error.code] ?? t('Не удалось выполнить запрос (') + String(error.code) + ').'
    );
  }
  return t('Нет соединения с сервером. Проверьте сеть и повторите.');
}

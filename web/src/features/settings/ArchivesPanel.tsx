import { t, formatInstant } from '../../i18n/locale';
import { useCallback, useEffect, useRef, useState, type ChangeEvent } from 'react';
import { Download, Upload as UploadIcon, RefreshCw, FileArchive } from 'lucide-react';
import { api, errorMessage } from '../../api/client';
import { uploadArchive, type UploadProgress } from '../media/upload';

interface Archive {
  id: string;
  state: string;
  counts: Record<string, number>;
  created_at: string;
  expires_at?: string;
  error_code?: string;
  bytes?: number;
  sha256?: string;
  upload_id?: string;
}
interface Item {
  source_item_key: string;
  title: string;
  memory_id?: string;
  status: string;
  error_code?: string;
}
interface Props {
  userID: string;
  onChanged: () => void;
  report: (error: string) => void;
}
const active = new Set(['PENDING', 'RUNNING', 'UPLOADING', 'VALIDATING', 'APPLYING']);
const size = (bytes: number) =>
  bytes >= 1073741824
    ? (bytes / 1073741824).toFixed(2) + t(' ГБ')
    : (bytes / 1048576).toFixed(1) + t(' МБ');
export function ArchivesPanel({ userID, onChanged, report }: Props) {
  const stateNames: Record<string, string> = {
    PENDING: t('В очереди'),
    RUNNING: t('Собираем архив'),
    READY: t('Готов к скачиванию'),
    FAILED: t('Не удалось завершить'),
    CANCELLED: t('Остановлен'),
    EXPIRED: t('Срок хранения истёк'),
    UPLOADING: t('Ожидаем файл'),
    VALIDATING: t('Проверяем файл'),
    READY_TO_APPLY: t('Готов к переносу'),
    APPLYING: t('Добавляем воспоминания'),
    COMPLETED: t('Воспоминания добавлены'),
    PARTIAL: t('Добавлено частично'),
    APPLIED: t('Добавлено'),
  };

  const [exports, setExports] = useState<Archive[]>([]);
  const [imports, setImports] = useState<Archive[]>([]);
  const [busy, setBusy] = useState(false);
  const [progress, setProgress] = useState<UploadProgress | null>(null);
  const [selected, setSelected] = useState('');
  const [items, setItems] = useState<Item[]>([]);
  const [cursor, setCursor] = useState('');
  const transfer = useRef<AbortController | null>(null);
  const uploadID = useRef('');
  const input = useRef<HTMLInputElement>(null);
  const mounted = useRef(true);
  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
      transfer.current?.abort();
    };
  }, []);
  const load = useCallback(
    async (signal?: AbortSignal) => {
      try {
        const [a, b] = await Promise.all([
          api<{ items: Archive[] }>('/archives/exports', { signal }),
          api<{ items: Archive[] }>('/archives/imports', { signal }),
        ]);
        if (mounted.current) {
          setExports(a.items);
          setImports(b.items);
        }
      } catch (error) {
        if (!signal?.aborted && mounted.current) {
          report(errorMessage(error));
        }
      }
    },
    [report],
  );
  useEffect(() => {
    const abort = new AbortController();
    void load(abort.signal);
    return () => abort.abort();
  }, [load]);
  const working = [...exports, ...imports].some((item) => active.has(item.state));
  useEffect(() => {
    if (!working) {
      return;
    }
    const abort = new AbortController();
    const timer = window.setInterval(() => {
      void load(abort.signal);
    }, 2000);
    return () => {
      abort.abort();
      clearInterval(timer);
    };
  }, [working, load]);
  const exportLibrary = async () => {
    setBusy(true);
    report('');
    const storageKey = 'memoryplanet:export-key:' + userID;
    const key = sessionStorage.getItem(storageKey) ?? crypto.randomUUID();
    sessionStorage.setItem(storageKey, key);
    try {
      await api('/archives/exports', {
        method: 'POST',
        body: { format: 'memory-planet', include_originals: true },
        key,
      });
      sessionStorage.removeItem(storageKey);
      await load();
    } catch (error) {
      report(errorMessage(error));
    } finally {
      if (mounted.current) {
        setBusy(false);
      }
    }
  };
  const upload = async (event: ChangeEvent<HTMLInputElement>) => {
    const file = event.currentTarget.files?.[0];
    event.currentTarget.value = '';
    if (!file) {
      return;
    }
    if (file.size < 1 || file.size > 32 * 1073741824) {
      report(t('Выберите ZIP-архив Memory Planet размером до 32 ГБ.'));
      return;
    }
    setBusy(true);
    report('');
    uploadID.current = '';
    const abort = new AbortController();
    transfer.current = abort;
    try {
      const result = await uploadArchive(
        file,
        userID,
        abort.signal,
        (value) => {
          if (mounted.current) {
            setProgress(value);
          }
        },
        (id) => {
          uploadID.current = id;
        },
      );
      if (mounted.current) {
        setSelected(result.import_id ?? '');
        await load();
      }
    } catch (error) {
      if (!abort.signal.aborted && mounted.current) {
        report(errorMessage(error));
      }
    } finally {
      if (mounted.current) {
        setBusy(false);
        setProgress(null);
      }
      transfer.current = null;
    }
  };
  const stopTransfer = () => {
    transfer.current?.abort();
    if (uploadID.current) {
      void api('/uploads/' + uploadID.current + '/cancel', { method: 'POST' })
        .then(() => load())
        .catch((error) => report(errorMessage(error)));
    }
  };
  const command = async (item: Archive, action: 'apply' | 'cancel') => {
    setBusy(true);
    report('');
    try {
      await api('/archives/imports/' + item.id + '/' + action, {
        method: 'POST',
        body: action === 'apply' ? { confirm: true } : undefined,
      });
      await load();
      onChanged();
    } catch (error) {
      report(errorMessage(error));
    } finally {
      if (mounted.current) {
        setBusy(false);
      }
    }
  };
  const loadItems = useCallback(
    async (id: string, after = '', signal?: AbortSignal) => {
      try {
        const response = await api<{ items: Item[]; next_cursor: string }>(
          '/archives/imports/' +
            id +
            '/items' +
            (after ? '?cursor=' + encodeURIComponent(after) : ''),
          { signal },
        );
        if (mounted.current && !signal?.aborted) {
          setItems((old) => (after ? [...old, ...response.items] : response.items));
          setCursor(response.next_cursor);
        }
      } catch (error) {
        if (!signal?.aborted && mounted.current) {
          report(errorMessage(error));
        }
      }
    },
    [report],
  );
  const selectedState = imports.find((item) => item.id === selected)?.state;
  useEffect(() => {
    setItems([]);
    setCursor('');
    if (!selected) {
      return;
    }
    const abort = new AbortController();
    void loadItems(selected, '', abort.signal);
    return () => abort.abort();
  }, [selected, selectedState, loadItems]);
  return (
    <section className="archive-section" aria-labelledby="archive-title">
      <h3 id="archive-title">{t('Сохранить или перенести воспоминания')}</h3>
      <p className="muted">
        {t(
          'В архив войдут ваши воспоминания, текст и файлы. Если вы удалили оригинал для экономии места, в архив попадёт сохранённая сжатая копия. Записи из корзины нужно сначала восстановить. Чужие воспоминания и данные для входа не включаются.',
        )}
      </p>
      <div className="inline-actions">
        <button className="secondary-button" disabled={busy} onClick={() => void exportLibrary()}>
          <Download size={16} />
          {t(' Создать экспорт')}
        </button>
        <button className="secondary-button" disabled={busy} onClick={() => input.current?.click()}>
          <UploadIcon size={16} />
          {t(' Импортировать ZIP')}
        </button>
        <button
          className="icon-button"
          aria-label={t('Обновить архивы')}
          onClick={() => void load()}
        >
          <RefreshCw size={17} />
        </button>
      </div>
      <input
        ref={input}
        type="file"
        accept=".zip,application/zip"
        aria-label={t('Архив Memory Planet')}
        hidden
        onChange={(event) => void upload(event)}
      />
      <p className="muted">
        {t(
          'Мы проверим архив и покажем его содержимое. После вашего подтверждения воспоминания добавятся в скрытые записи — друзья их не увидят. Если загрузка прервётся, выберите тот же файл, чтобы продолжить.',
        )}
      </p>
      {progress && (
        <div className="archive-card" role="status">
          <strong>{progress.file}</strong>
          <progress max={progress.total} value={progress.bytes} />
          <small>
            {t(progress.phase)} · {size(progress.bytes)} / {size(progress.total)}
          </small>
          <button className="text-button danger" onClick={stopTransfer}>
            {t('Отменить загрузку')}
          </button>
        </div>
      )}
      {!!exports.length && <h4>{t('Архивы для скачивания')}</h4>}
      {exports.map((item) => (
        <div className="archive-card" key={item.id}>
          <div className="archive-heading">
            <FileArchive size={20} />
            <strong>{stateNames[item.state] ?? t('Подготавливаем')}</strong>
            <small>{formatInstant(item.created_at)}</small>
          </div>
          {item.state === 'READY' && (
            <>
              <p>
                {t('Воспоминания: ')}
                {item.counts.memories ?? 0}
                {t(' · Файлы: ')}
                {item.counts.files ?? 0} · {size(item.bytes ?? 0)}
              </p>
              <a
                className="secondary-button"
                href={'/api/v1/archives/exports/' + item.id + '/content'}
                download
              >
                <Download size={16} />
                {t(' Скачать ZIP')}
              </a>
              <small>
                {t('Доступен до ')}
                {formatInstant(item.expires_at!)}
                {t('. Затем временная копия удаляется.')}
              </small>
              {!!((item.counts.skipped_memories ?? 0) + (item.counts.skipped_files ?? 0)) && (
                <p className="muted">
                  {t('Пропущено записей: ')}
                  {item.counts.skipped_memories ?? 0}
                  {t('; файлов: ')}
                  {item.counts.skipped_files ?? 0}
                  {t('. Причины описаны внутри архива.')}
                </p>
              )}
              <details>
                <summary>{t('Проверить контрольную сумму')}</summary>
                <code className="archive-checksum">SHA-256: {item.sha256}</code>
              </details>
            </>
          )}
          {item.state === 'FAILED' && (
            <p className="muted">
              {t(
                'Не удалось создать архив. Ваши воспоминания сохранены. Попробуйте создать архив ещё раз.',
              )}
            </p>
          )}
        </div>
      ))}
      {!!imports.length && <h4>{t('Загруженные архивы')}</h4>}
      {imports.map((item) => (
        <div className="archive-card" key={item.id}>
          <div className="archive-heading">
            <FileArchive size={20} />
            <strong>{stateNames[item.state] ?? t('Проверяем состояние')}</strong>
            <small>{formatInstant(item.created_at)}</small>
          </div>
          {typeof item.counts.memories === 'number' && (
            <p>
              {t('Воспоминания: ')}
              {item.counts.memories}
              {t(' · Файлы: ')}
              {item.counts.files} · {size(item.counts.original_bytes)}
            </p>
          )}
          {['READY_TO_APPLY', 'PARTIAL'].includes(item.state) && (
            <>
              <p className="muted">
                {t('Для файлов и их обработки понадобится до ')}
                {size(item.counts.required_library_bytes)}
                {t(' в вашем хранилище. Добавленные записи будут видны только вам.')}
              </p>
              <button
                className="primary-button"
                disabled={busy}
                onClick={() => void command(item, 'apply')}
              >
                {item.state === 'PARTIAL'
                  ? t('Добавить оставшиеся записи')
                  : t('Добавить воспоминания')}
              </button>
            </>
          )}
          {['COMPLETED', 'PARTIAL'].includes(item.state) && (
            <p>
              {t('Добавлено: ')}
              {item.counts.applied ?? 0}
              {t('; требуют внимания: ')}
              {item.counts.failed ?? 0}
              {t('. Фото, видео и аудио появятся после обработки.')}
            </p>
          )}
          {item.state === 'FAILED' && (
            <p className="muted">
              {t(
                'Не удалось завершить импорт. Откройте содержимое архива, чтобы узнать, какие записи добавились. Используйте ZIP-архив Memory Planet без изменений.',
              )}
            </p>
          )}
          <div className="inline-actions">
            <button
              className="text-button"
              onClick={() => setSelected((old) => (old === item.id ? '' : item.id))}
            >
              {selected === item.id ? t('Скрыть состав') : t('Посмотреть состав')}
            </button>
            {!['COMPLETED', 'CANCELLED', 'FAILED'].includes(item.state) && (
              <button
                className="text-button danger"
                disabled={busy}
                onClick={() => void command(item, 'cancel')}
              >
                {t('Остановить импорт')}
              </button>
            )}
          </div>
          {selected === item.id && (
            <div className="archive-preview">
              {!items.length && (
                <p className="muted">{t('Содержимое появится после проверки архива.')}</p>
              )}
              {items.map((entry) => (
                <div className="settings-row" key={entry.source_item_key}>
                  <span>
                    <strong>{entry.title || t('Без названия')}</strong>
                    <small>
                      {stateNames[entry.status] ??
                        (entry.status === 'PENDING'
                          ? t('Ожидает подтверждения')
                          : t('Обрабатывается'))}
                      {entry.error_code === 'quota_exceeded' ? t(' · недостаточно места') : ''}
                    </small>
                  </span>
                </div>
              ))}
              {cursor && (
                <button className="text-button" onClick={() => void loadItems(item.id, cursor)}>
                  {t('Ещё записи')}
                </button>
              )}
            </div>
          )}
        </div>
      ))}
    </section>
  );
}

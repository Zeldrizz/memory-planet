import { ownedPath, resourceKey, type ResourceRef } from '../../api/owner';
import { MemoryDetails } from './MemoryDetails';
import { memoryAuthor } from './attribution';
import { useOperationPolling } from '../../hooks/useOperationPolling';
import { t, formatInstant, formatLocalDate } from '../../i18n/locale';
import { useEffect, useRef, useState, type FormEvent } from 'react';
import { Check, MapPin, MapPinOff, Pencil, Save, Trash2, X } from 'lucide-react';
import {
  api,
  errorMessage,
  type LibraryNode,
  type Location,
  type Memory,
  type Operation,
  type Session,
} from '../../api/client';
import { MediaGallery } from '../media/MediaGallery';
import { DateInput } from '../../components/DateInput';
import { TimeInput } from '../../components/TimeInput';
import { ClassificationFields } from './ClassificationFields';
import { removeMemoryFromAlbum } from './albumActions';
import { memoryEditVersion } from './editVersion';
import { AudiencePreview, ProposedAudience } from './AudiencePreview';

type CaptureTime = NonNullable<Memory['capture_time']>;

interface Props {
  target: ResourceRef | 'new';
  session: Session;
  categories: LibraryNode[];
  tags: LibraryNode[];
  collections: LibraryNode[];
  initialCollection?: string;
  picked: Location | null;
  picking: boolean;
  onDirty: (dirty: boolean) => void;
  onPicking: (value: boolean) => void;
  onClose: () => void;
  onSaved: (memory?: Memory) => void;
  onFocus: (location: Location) => void;
}
export function MemoryPanel(props: Props) {
  const { onDirty } = props;
  const id = props.target === 'new' ? 'new' : props.target.id;
  const ownerID = props.target === 'new' ? '' : props.target.owner_id;
  const panel = useRef<HTMLElement>(null);
  const confirmation = useRef<HTMLDivElement>(null);
  const confirmationOpener = useRef<HTMLElement | null>(null);
  const focusEditor = useRef(false);
  const [record, setRecord] = useState<Memory | null>(null);
  const [editing, setEditing] = useState(id === 'new');
  const [title, setTitle] = useState('');
  const [body, setBody] = useState('');
  const [category, setCategory] = useState('');
  const [location, setLocation] = useState<Location | null>(id === 'new' ? props.picked : null);
  const [date, setDate] = useState('');
  const [timezone, setTimezone] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [dirty, setDirty] = useState(false);
  const [privacy, setPrivacy] = useState<Operation | null>(null);
  const [confirm, setConfirm] = useState<'trash' | 'unpublish' | null>(null);
  const [tagIDs, setTagIDs] = useState<string[]>([]);
  const [collectionIDs, setCollectionIDs] = useState<string[]>(
    id === 'new' && props.initialCollection ? [props.initialCollection] : [],
  );
  const [audienceOpen, setAudienceOpen] = useState(false);
  const [dateChanged, setDateChanged] = useState(false);
  const [offset, setOffset] = useState('');
  const [dateMode, setDateMode] = useState<CaptureTime['timezone_status']>('UNKNOWN');
  const [precision, setPrecision] = useState<CaptureTime['precision']>('INSTANT');
  const [tagPending, setTagPending] = useState(false);
  const [albumPending, setAlbumPending] = useState(false);
  const createKey = useRef(crypto.randomUUID());
  useEffect(() => {
    if (confirm) {
      confirmation.current?.focus();
    }
  }, [confirm]);
  const requestConfirmation = (action: 'trash' | 'unpublish') => {
    confirmationOpener.current = document.activeElement as HTMLElement;
    setConfirm(action);
  };
  const cancelConfirmation = () => {
    setConfirm(null);
    confirmationOpener.current?.focus();
  };
  useEffect(() => {
    if (!editing || !panel.current) {
      return;
    }
    panel.current.scrollTop = 0;
    if (focusEditor.current) {
      panel.current
        .querySelector<HTMLInputElement>('.memory-form input')
        ?.focus({ preventScroll: true });
      focusEditor.current = false;
    }
  }, [editing]);
  const revealField = () => {
    const root = panel.current;
    const field = document.activeElement;
    if (
      !root ||
      !(field instanceof HTMLElement) ||
      !field.matches('input,textarea,select') ||
      !root.contains(field)
    ) {
      return;
    }
    const rect = field.getBoundingClientRect();
    const bounds = root.getBoundingClientRect();
    const top =
      bounds.top + (root.querySelector('.drawer-header')?.getBoundingClientRect().height ?? 0) + 12;
    const bottom =
      bounds.bottom -
      (root.querySelector('.panel-actions')?.getBoundingClientRect().height ?? 0) -
      12;
    if (rect.top < top || rect.bottom > bottom) {
      root.scrollTop += rect.top - top - Math.max(0, (bottom - top - rect.height) / 2);
    }
  };
  useEffect(() => {
    if (!panel.current) {
      return;
    }
    let frame = 0;
    const resize = new ResizeObserver(() => {
      cancelAnimationFrame(frame);
      frame = requestAnimationFrame(revealField);
    });
    resize.observe(panel.current);
    return () => {
      resize.disconnect();
      cancelAnimationFrame(frame);
    };
  }, []);
  const fill = (value: Memory) => {
    setRecord(value);
    setTitle(value.title);
    setBody(value.body_markdown);
    setCategory(value.category_id);
    setLocation(value.location ?? null);
    setDate(value.capture_time?.local ?? '');
    setTimezone(value.capture_time?.timezone ?? '');
    setDateMode(value.capture_time?.timezone_status ?? 'UNKNOWN');
    setOffset(
      value.capture_time?.offset_minutes === undefined ||
        value.capture_time?.offset_minutes === null
        ? ''
        : String(value.capture_time.offset_minutes),
    );
    setPrecision(value.capture_time?.precision ?? 'INSTANT');
    setDateChanged(false);
    setTagIDs(value.tag_ids);
    setCollectionIDs(value.collection_ids);
    setDirty(false);
  };
  useEffect(() => {
    if (id === 'new') {
      return;
    }
    const abort = new AbortController();
    void api<Memory>(ownedPath('/memories/' + id, ownerID), { signal: abort.signal })
      .then((value) => {
        if (!abort.signal.aborted) {
          fill(value);
        }
      })
      .catch((error) => {
        if (!abort.signal.aborted) {
          setError(errorMessage(error));
        }
      });
    return () => abort.abort();
  }, [id, ownerID]);
  useEffect(() => {
    if (props.picked) {
      setLocation(props.picked);
      setDirty(true);
    }
  }, [props.picked]);
  useEffect(() => {
    if (!dirty) {
      return;
    }
    const warn = (event: BeforeUnloadEvent) => event.preventDefault();
    window.addEventListener('beforeunload', warn);
    return () => window.removeEventListener('beforeunload', warn);
  }, [dirty]);
  useOperationPolling(privacy, (updated) => {
    setPrivacy((current) =>
      current?.operation_id === updated.operation_id ? { ...current, ...updated } : current,
    );
  });
  useEffect(() => {
    onDirty(dirty);
    return () => onDirty(false);
  }, [dirty, onDirty]);
  const close = () => {
    if (!dirty || window.confirm(t('Закрыть без сохранения изменений?'))) {
      props.onPicking(false);
      props.onClose();
    }
  };
  const removeAlbum = async (albumID: string) => {
    if (!record || busy) {
      return;
    }
    setBusy(true);
    setError('');
    try {
      await removeMemoryFromAlbum(record, albumID);
      const updated = await api<Memory>(ownedPath('/memories/' + record.id, record.owner_id));
      setRecord(updated);
      fill(updated);
      props.onSaved(updated);
    } catch (failure) {
      setError(errorMessage(failure));
    } finally {
      setBusy(false);
    }
  };
  const save = async (event: FormEvent) => {
    event.preventDefault();
    if (tagPending || albumPending || busy) {
      return;
    }
    setBusy(true);
    setError('');
    setPrivacy(null);
    const privateCategory = props.categories.find((item) => item.is_private_system);
    const categoryID = category || privateCategory?.id;
    let captureTime = record?.capture_time ?? null;
    if (dateChanged || !record) {
      captureTime = date
        ? {
            local: date.length === 16 ? date + ':00' : date,
            timezone: dateMode === 'KNOWN_ZONE' ? timezone : undefined,
            offset_minutes: dateMode === 'KNOWN_OFFSET' ? Number(offset) : undefined,
            timezone_status: dateMode,
            precision,
            source: 'MANUAL',
          }
        : null;
    }
    const input = {
      title,
      body_markdown: body,
      ...(owned
        ? {
            tag_ids: creatingInSharedAlbum ? [] : tagIDs,
            collection_ids: collectionIDs,
            ...(!creatingInSharedAlbum && categoryID ? { category_id: categoryID } : {}),
          }
        : {}),
      location,
      capture_time: captureTime,
    };
    try {
      const version = record
        ? memoryEditVersion(
            record,
            await api<Memory>(ownedPath('/memories/' + record.id, record.owner_id)),
          )
        : undefined;
      const result = await api<Memory | Operation>(
        ownedPath(record ? '/memories/' + record.id : '/memories', storageOwner),
        {
          method: record ? 'PATCH' : 'POST',
          body: input,
          key: record ? undefined : createKey.current,
          version:
            record && version !== undefined
              ? { kind: 'memory', id: record.id, value: version }
              : undefined,
        },
      );
      if ('operation_id' in result) {
        setPrivacy(result);
      }
      let saved = await api<Memory>(ownedPath('/memories/' + result.id, storageOwner));
      // Retain the durable draft before the second command; retry edits that ID.
      setRecord(saved);
      if (id === 'new' && saved.state === 'DRAFT') {
        try {
          await api(ownedPath('/memories/' + saved.id + '/publish', saved.owner_id), {
            method: 'POST',
            version: { kind: 'memory', id: saved.id, value: saved.version },
          });
          saved = await api<Memory>(ownedPath('/memories/' + saved.id, saved.owner_id));
        } catch (failure) {
          setError(
            t('Черновик сохранён. Не удалось добавить его на карту. Повторите сохранение: ') +
              errorMessage(failure),
          );
          props.onSaved();
          return;
        }
      }
      fill(saved);
      setEditing(false);
      props.onSaved(saved);
    } catch (failure) {
      setError(errorMessage(failure));
    } finally {
      setBusy(false);
    }
  };
  const transition = async (action: 'publish' | 'unpublish' | 'trash') => {
    if (!record) {
      return;
    }
    setBusy(true);
    setError('');
    setPrivacy(null);
    try {
      const result = await api<Memory | Operation>(
        ownedPath(
          '/memories/' + record.id + (action === 'trash' ? '' : '/' + action),
          record.owner_id,
        ),
        {
          method: action === 'trash' ? 'DELETE' : 'POST',
          version: { kind: 'memory', id: record.id, value: record.version },
        },
      );
      if ('operation_id' in result) {
        setPrivacy(result);
      }
      props.onSaved();
      if (action === 'trash') {
        setDirty(false);
        props.onClose();
        return;
      }
      fill(await api<Memory>(ownedPath('/memories/' + record.id, record.owner_id)));
      setConfirm(null);
    } catch (failure) {
      setError(errorMessage(failure));
    } finally {
      setBusy(false);
    }
  };
  const refreshMedia = async (notifyLibrary: boolean) => {
    if (!record) {
      return;
    }
    try {
      const updated = await api<Memory>(ownedPath('/memories/' + record.id, record.owner_id));
      setRecord(updated);
      if (notifyLibrary) {
        props.onSaved();
      }
    } catch (failure) {
      setError(errorMessage(failure));
    }
  };
  const owned = !record || record.owner_id === props.session.user.id;
  const editable = owned || !!record?.can_edit;
  const creationOwner =
    props.collections.find((album) => collectionIDs.includes(album.id))?.owner_id ??
    props.session.user.id;
  const storageOwner =
    record?.owner_id ?? (props.target === 'new' ? creationOwner : props.target.owner_id);
  const creatingInSharedAlbum = !record && storageOwner !== props.session.user.id;
  const availableAlbums = props.collections.filter(
    (item) =>
      !item.owner_id ||
      item.owner_id === props.session.user.id ||
      (!record && item.can_edit) ||
      record?.collection_ids.includes(item.id) ||
      collectionIDs.includes(item.id),
  );
  const startEditing = () => {
    if (!record || busy) {
      return;
    }
    fill(record);
    setConfirm(null);
    setPrivacy(null);
    setError('');
    focusEditor.current = true;
    setEditing(true);
  };
  return (
    <section
      ref={panel}
      onFocusCapture={revealField}
      data-picking-hint={t('Нажмите на место воспоминания на карте')}
      className={'memory-panel' + (props.picking ? ' choosing-point' : '')}
      aria-label={t('Воспоминание')}
    >
      <div className="drawer-header memory-toolbar">
        {!editing && record && editable ? (
          <button
            className="secondary-button memory-edit-button"
            disabled={busy}
            onClick={startEditing}
          >
            <Pencil size={17} />
            {t('Редактировать')}
          </button>
        ) : (
          <span className="eyebrow">
            {id === 'new'
              ? t('НОВОЕ ВОСПОМИНАНИЕ')
              : record?.state === 'DRAFT'
                ? t('ЧЕРНОВИК')
                : t('ВОСПОМИНАНИЕ')}
          </span>
        )}
        <button
          className="icon-button"
          onClick={props.picking ? () => props.onPicking(false) : close}
          aria-label={props.picking ? t('Отменить выбор места') : t('Закрыть воспоминание')}
        >
          <X size={20} />
        </button>
      </div>
      {editing ? (
        <form onSubmit={save} className="memory-form">
          <h2>{record ? t('Редактировать воспоминание') : t('Новое воспоминание')}</h2>
          <label>
            {t('Название')}
            <input
              required={id === 'new'}
              value={title}
              onChange={(e) => {
                setTitle(e.target.value);
                setDirty(true);
              }}
              placeholder={t('Например, прогулка по Сеулу')}
              maxLength={200}
            />
          </label>
          <label>
            {t('Описание · необязательно')}
            <textarea
              aria-label={t('Описание · необязательно')}
              value={body}
              onChange={(e) => {
                setBody(e.target.value);
                setDirty(true);
              }}
              placeholder={t('Что вы хотите запомнить?')}
              maxLength={100000}
              rows={4}
            />
          </label>
          <section className="memory-date" aria-label={t('Дата воспоминания')}>
            <DateInput
              label={t('День воспоминания')}
              value={date.slice(0, 10)}
              onEdited={() => setDirty(true)}
              onChange={(value) => {
                setDate(value ? value + (date.slice(10) || 'T00:00:00') : '');
                setPrecision('DAY');
                setDateChanged(true);
                setDirty(true);
              }}
            />
            <details>
              <summary>{t('Уточнить время и часовой пояс')}</summary>
              <TimeInput
                label={t('Местное время')}
                value={date.slice(11)}
                disabled={!date}
                onEdited={() => setDirty(true)}
                onChange={(value) => {
                  setDate(date.slice(0, 10) + 'T' + (value || '00:00:00'));
                  setPrecision(value ? 'INSTANT' : 'DAY');
                  setDateChanged(true);
                  setDirty(true);
                }}
              />
              {!date && (
                <p className="field-explanation">{t('Сначала укажите день воспоминания.')}</p>
              )}
              <label>
                {t('Точность даты')}
                <select
                  value={precision}
                  onChange={(e) => {
                    const selected = (['INSTANT', 'DAY', 'MONTH', 'YEAR', 'UNKNOWN'] as const).find(
                      (value) => value === e.target.value,
                    );
                    if (!selected) {
                      return;
                    }
                    setPrecision(selected);
                    setDateChanged(true);
                    setDirty(true);
                  }}
                >
                  {[
                    ['INSTANT', t('Дата и время')],
                    ['DAY', t('Только день')],
                    ['MONTH', t('Только месяц')],
                    ['YEAR', t('Только год')],
                    ['UNKNOWN', t('Неизвестна')],
                  ].map(([value, label]) => (
                    <option key={value} value={value}>
                      {label}
                    </option>
                  ))}
                </select>
              </label>
              <label>
                {t('Часовой пояс')}
                <select
                  value={dateMode}
                  onChange={(e) => {
                    const selected = (['UNKNOWN', 'KNOWN_ZONE', 'KNOWN_OFFSET'] as const).find(
                      (value) => value === e.target.value,
                    );
                    if (!selected) {
                      return;
                    }
                    setDateMode(selected);
                    setDateChanged(true);
                    setDirty(true);
                  }}
                >
                  <option value="UNKNOWN">{t('Неизвестен')}</option>
                  <option value="KNOWN_ZONE">{t('Выбрать часовой пояс')}</option>
                  <option value="KNOWN_OFFSET">{t('Указать смещение UTC')}</option>
                </select>
              </label>
              {dateMode === 'KNOWN_ZONE' && (
                <label>
                  {t('Часовой пояс места')}
                  <input
                    required
                    value={timezone}
                    onChange={(e) => {
                      setTimezone(e.target.value);
                      setDateChanged(true);
                      setDirty(true);
                    }}
                    placeholder="Asia/Seoul"
                    list="timezones"
                  />
                  <datalist id="timezones">
                    {['Asia/Seoul', 'Europe/Moscow', 'Asia/Tashkent', 'UTC'].map((zone) => (
                      <option key={zone} value={zone} />
                    ))}
                  </datalist>
                </label>
              )}
              {dateMode === 'KNOWN_OFFSET' && (
                <label>
                  {t('Смещение UTC в минутах')}
                  <input
                    required
                    type="number"
                    min={-840}
                    max={840}
                    value={offset}
                    onChange={(e) => {
                      setOffset(e.target.value);
                      setDateChanged(true);
                      setDirty(true);
                    }}
                    placeholder={t('540 для UTC+09:00')}
                  />
                </label>
              )}
            </details>
          </section>
          <div className="location-card">
            <MapPin size={19} />
            <div>
              <strong>
                {location?.place_label ||
                  (location ? t('Место выбрано на карте') : t('Место пока не выбрано'))}
              </strong>
              <small>{t('Место воспоминания')}</small>
            </div>
          </div>
          <div className="inline-actions">
            <button
              type="button"
              className="secondary-button"
              onClick={() => props.onPicking(!props.picking)}
            >
              {props.picking ? t('Отменить выбор') : t('Выбрать на карте')}
            </button>
            {location && record?.state === 'DRAFT' && (
              <button
                type="button"
                className="text-button"
                onClick={() => {
                  setLocation(null);
                  setDirty(true);
                }}
              >
                {t('Очистить координаты')}
              </button>
            )}
          </div>
          {owned && record?.state === 'PUBLISHED' && (
            <p className="field-explanation">
              {t(
                'Место на карте можно изменить. Чтобы убрать координаты совсем, сначала верните воспоминание в черновики через «Снять с публикации».',
              )}
            </p>
          )}
          {owned ? (
            <>
              <ClassificationFields
                kind="collections"
                viewerID={props.session.user.id}
                nodes={availableAlbums}
                selected={collectionIDs}
                onPending={setAlbumPending}
                onChange={(ids) => {
                  const added = ids.find((id) => !collectionIDs.includes(id));
                  const chosen = props.collections.find((album) => album.id === added);
                  const storageOwner = chosen?.owner_id ?? props.session.user.id;
                  setCollectionIDs(
                    !record && added
                      ? ids.filter(
                          (id) =>
                            (props.collections.find((album) => album.id === id)?.owner_id ??
                              props.session.user.id) === storageOwner,
                        )
                      : ids,
                  );
                  if (!ids.length) {
                    setCategory('');
                  }
                  setDirty(true);
                }}
              />
              {creatingInSharedAlbum && (
                <p className="album-audience-note">
                  {t(
                    'Запись и её материалы будут храниться у создателя альбома и занимать его место. После отзыва доступа запись останется у него.',
                  )}
                </p>
              )}
              {collectionIDs.length ? (
                <p className="album-audience-note">
                  {t(
                    'Кому видно, задают настройки альбома. Его читатели увидят все опубликованные воспоминания. Чтобы оставить запись личной, уберите ее из альбома.',
                  )}
                </p>
              ) : (
                <>
                  <label>
                    {t('Кому видно')}
                    <select
                      value={
                        props.categories.find((item) => item.id === category)?.is_private_system
                          ? ''
                          : category
                      }
                      onChange={(event) => {
                        setCategory(event.target.value);
                        setDirty(true);
                      }}
                    >
                      <option value="">{t('Только мне')}</option>
                      {props.categories
                        .filter((item) => !item.is_private_system)
                        .map((item) => (
                          <option key={item.id} value={item.id}>
                            {item.name}
                            {item.group_ids.length
                              ? t(' · групп: ') + item.group_ids.length
                              : t(' · только мне')}
                          </option>
                        ))}
                    </select>
                  </label>
                  <ProposedAudience
                    category={
                      category || props.categories.find((item) => item.is_private_system)?.id || ''
                    }
                    groups={props.categories.find((item) => item.id === category)?.group_ids ?? []}
                  />
                </>
              )}
              <details className="form-disclosure">
                <summary>{t('Теги')}</summary>
                <ClassificationFields
                  kind="tags"
                  nodes={props.tags}
                  selected={tagIDs}
                  onPending={setTagPending}
                  onChange={(ids) => {
                    setTagIDs(ids);
                    setDirty(true);
                  }}
                />
              </details>
            </>
          ) : (
            <p className="field-explanation">
              {t(
                'Вы редактируете общее воспоминание. Альбомы, доступ и файлы меняет автор записи.',
              )}
            </p>
          )}
          <details>
            <summary>{t('Координаты вручную')}</summary>
            <div className="field-row">
              <label>
                {t('Широта')}
                <input
                  aria-label={t('Широта воспоминания')}
                  type="number"
                  min={-90}
                  max={90}
                  step="any"
                  value={location?.lat ?? ''}
                  onChange={(e) => {
                    setLocation({
                      lon: location?.lon ?? 0,
                      lat: Number(e.target.value),
                      source: 'MANUAL',
                    });
                    setDirty(true);
                  }}
                />
              </label>
              <label>
                {t('Долгота')}
                <input
                  aria-label={t('Долгота воспоминания')}
                  type="number"
                  min={-180}
                  max={180}
                  step="any"
                  value={location?.lon ?? ''}
                  onChange={(e) => {
                    setLocation({
                      lat: location?.lat ?? 0,
                      lon: Number(e.target.value),
                      source: 'MANUAL',
                    });
                    setDirty(true);
                  }}
                />
              </label>
            </div>
          </details>
          {error && (
            <div className="form-error" role="alert">
              {error}
              {record && (
                <button
                  type="button"
                  className="text-button"
                  onClick={() => {
                    if (
                      window.confirm(
                        t('Загрузить сохранённую версию? Несохранённые изменения будут потеряны.'),
                      )
                    ) {
                      void api<Memory>(ownedPath('/memories/' + record.id, record.owner_id))
                        .then((value) => {
                          fill(value);
                          setError('');
                        })
                        .catch((e) => setError(errorMessage(e)));
                    }
                  }}
                >
                  {t('Загрузить сохранённую версию')}
                </button>
              )}
            </div>
          )}
          <div className="panel-actions">
            <button
              className="primary-button"
              disabled={
                busy || tagPending || albumPending || (id === 'new' && (!title.trim() || !location))
              }
            >
              <Save size={17} />
              {busy
                ? t('Сохраняем…')
                : id === 'new'
                  ? t('Сохранить на карте')
                  : t('Сохранить изменения')}
            </button>
            {record && (
              <button
                type="button"
                className="text-button"
                onClick={() => {
                  if (!dirty || window.confirm(t('Отменить изменения?'))) {
                    fill(record);
                    setEditing(false);
                  }
                }}
              >
                {t('Отмена')}
              </button>
            )}
          </div>
        </form>
      ) : record ? (
        <div className="memory-content">
          <h2>{record.title || t('Без названия')}</h2>
          <div className="memory-byline">
            {t('Автор:')} {memoryAuthor(record)} ·{' '}
            {record.capture_time?.local
              ? formatLocalDate(record.capture_time.local, record.capture_time.precision)
              : formatInstant(record.created_at, false)}
          </div>
          {editable && record.state === 'DRAFT' && (
            <div className="memory-state-note">
              <p>
                {t(
                  'Черновик не показывается читателям альбома. Добавьте его на карту, когда будете готовы.',
                )}
              </p>
              <button
                className="primary-button"
                disabled={busy || !record.location}
                onClick={() => void transition('publish')}
              >
                <Check size={18} />
                {t('Добавить на карту')}
              </button>
              {!record.location && (
                <p className="field-explanation">
                  {t('Чтобы добавить воспоминание на карту, выберите место в редакторе.')}
                </p>
              )}
            </div>
          )}
          {record.location && (
            <button className="location-card" onClick={() => props.onFocus(record.location!)}>
              <MapPin size={19} />
              <span>{record.location.place_label || t('Показать на карте')}</span>
            </button>
          )}
          {record.body_markdown && <div className="memory-text">{record.body_markdown}</div>}
          {owned && (record.tag_ids.length > 0 || record.collection_ids.length > 0) && (
            <div className="classification-summary">
              {props.tags
                .filter((node) => record.tag_ids.includes(node.id))
                .map((node) => (
                  <span key={node.id}>#{node.name}</span>
                ))}
              {props.collections
                .filter((node) => record.collection_ids.includes(node.id))
                .map((node) => (
                  <span className="album-membership" key={node.id}>
                    {node.name}
                    <button
                      type="button"
                      className="icon-button"
                      disabled={busy}
                      aria-label={t('Убрать из альбома') + ': ' + node.name}
                      onClick={() => void removeAlbum(node.id)}
                    >
                      <X size={14} />
                    </button>
                  </span>
                ))}
            </div>
          )}
          <MediaGallery
            memory={record}
            userID={props.session.user.id}
            onChanged={() => refreshMedia(true)}
            onUploaded={() => refreshMedia(false)}
          />
          <MemoryDetails key={resourceKey(record)} memory={record} />
          {owned && (
            <details
              className="audience-details"
              onToggle={(event) => setAudienceOpen(event.currentTarget.open)}
            >
              <summary>{t('Кому видно воспоминание')}</summary>
              {audienceOpen && <AudiencePreview memory={record} />}
            </details>
          )}
          {editable && (
            <div className="memory-actions">
              {record.state === 'PUBLISHED' && (
                <button
                  type="button"
                  className="secondary-button"
                  disabled={busy}
                  onClick={() => requestConfirmation('unpublish')}
                >
                  <MapPinOff size={18} />
                  {t('Снять с публикации')}
                </button>
              )}
              <button
                type="button"
                className="text-button danger"
                disabled={busy}
                onClick={() => requestConfirmation('trash')}
              >
                <Trash2 size={18} />
                {t('Переместить в корзину')}
              </button>
            </div>
          )}
          {privacy && privacy.privacy_state !== 'DURABLE' && (
            <div className="form-message" role="status">
              {t('Изменения уже действуют. Завершаем сохранение…')}
            </div>
          )}
          {error && (
            <div className="form-error" role="alert">
              {error}
            </div>
          )}
          {confirm && (
            <div
              ref={confirmation}
              tabIndex={-1}
              className="confirm-box"
              role="group"
              aria-label={
                confirm === 'trash' ? t('Удаление воспоминания') : t('Снятие с публикации')
              }
            >
              <strong>
                {confirm === 'trash'
                  ? t('Переместить в корзину?')
                  : t('Вернуть воспоминание в черновики?')}
              </strong>
              <p>
                {confirm === 'trash'
                  ? t(
                      'Воспоминание исчезнет с карты и станет недоступно друзьям. Восстановить его можно из корзины в течение 30 дней.',
                    )
                  : t(
                      'Воспоминание и файлы сохранятся в разделе «Черновики» и исчезнут с карты. Вернуть воспоминание на карту можно в любой момент.',
                    )}
              </p>
              <div className="inline-actions">
                <button
                  className={confirm === 'trash' ? 'danger-button' : 'secondary-button'}
                  disabled={busy}
                  onClick={() => void transition(confirm)}
                >
                  {confirm === 'trash' ? t('В корзину') : t('В черновики')}
                </button>
                <button className="text-button" disabled={busy} onClick={cancelConfirmation}>
                  {t('Отмена')}
                </button>
              </div>
            </div>
          )}
        </div>
      ) : (
        <p className="muted">{error || t('Загружаем воспоминание…')}</p>
      )}
    </section>
  );
}

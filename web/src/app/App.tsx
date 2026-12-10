import { memoryAuthor } from '../features/memories/attribution';
import { t, useLocale, setLocale, setDisplayTimezone } from '../i18n/locale';
import { lazy, Suspense, useEffect, useRef, useState, type CSSProperties } from 'react';
import {
  ArrowRight,
  Globe2,
  MapPin,
  Search,
  Sparkles,
  LogOut,
  ChevronDown,
  List,
  Plus,
  UserRound,
  X,
} from 'lucide-react';
import {
  api,
  APIError,
  errorMessage,
  setCSRF,
  type Location,
  type MapConfig,
  type Session,
} from '../api/client';
import type { MapCommand } from '../map/Globe';
import { ownedPath, resourceKey, type ResourceRef } from '../api/owner';
import type { SearchFocus } from '../map/search';
import { usePlaceSearch } from '../map/usePlaceSearch';
const Globe = lazy(() => import('../map/Globe').then((module) => ({ default: module.Globe })));
import {
  MemoryAudience,
  FriendPicker,
  type AudienceScope,
} from '../features/memories/MemoryAudience';
import { AlbumFilter } from '../features/memories/AlbumFilter';
import { previewURL } from '../features/media/preview';
import { removeMemoryFromAlbum } from '../features/memories/albumActions';
import { LibraryFilters } from '../features/memories/LibraryFilters';
import { ClusterPanel } from '../features/memories/ClusterPanel';
import { AuthDialog } from '../features/auth/AuthDialog';
import { useMemories } from '../features/memories/useMemories';
import { MemoryPanel } from '../features/memories/MemoryPanel';
import type { Memory, MemorySummary, Operation } from '../api/client';
import { SettingsDialog, type LibrarySelection } from '../features/settings/SettingsDialog';
import { Avatar } from '../components/Avatar';
import { useMobileViewport } from './useMobileViewport';
import { clearUploadResume } from '../features/media/upload';
import { uploadManager } from '../features/media/uploadManager';
import { BackgroundUploads } from '../features/media/BackgroundUploads';

export function App() {
  const locale = useLocale();
  const mobile = useMobileViewport();
  const [mobilePanel, setMobilePanel] = useState(false);
  useEffect(() => {
    document.documentElement.lang = locale;
  }, [locale]);
  const destinations = [
    { name: t('Сеул'), local: '서울', lon: 126.978, lat: 37.5665, letter: 'S' },
    { name: t('Инчхон'), local: '인천', lon: 126.7052, lat: 37.4563, letter: 'I' },
    { name: t('Москва'), local: t('Россия'), lon: 37.6173, lat: 55.7558, letter: 'M' },
    { name: t('Ташкент'), local: 'Toshkent', lon: 69.2401, lat: 41.2995, letter: 'T' },
  ];
  const [config, setConfig] = useState<MapConfig | null>(null);
  const [session, setSession] = useState<Session | null>(null);
  useEffect(() => {
    if (session) {
      setDisplayTimezone(session.user.display_timezone);
      setLocale(session.user.locale);
    }
  }, [session]);
  const [auth, setAuth] = useState(false);
  const [notice, setNotice] = useState('');
  const [command, setCommand] = useState<MapCommand | null>(null);
  const [picked, setPicked] = useState<Location | null>(null);
  const [selected, setSelected] = useState<ResourceRef | 'new' | null>(null);
  const [picking, setPicking] = useState(false);
  const [confirmedPoint, setConfirmedPoint] = useState<Location | null>(null);
  const [cluster, setCluster] = useState<string | null>(null);
  const searchInput = useRef<HTMLInputElement>(null);
  const searchFocus = useRef<SearchFocus | undefined>(undefined);
  const [settings, setSettings] = useState(false);
  const [settingsInitialTab, setSettingsInitialTab] = useState<'friends' | undefined>();
  const [friendPicker, setFriendPicker] = useState(false);
  const [audienceHeight, setAudienceHeight] = useState(0);
  const [selectionNames, setSelectionNames] = useState<Record<string, string>>({});
  const memories = useMemories(session, setNotice);
  const { setOwner, setState, setQuery, setCategory, setExtra } = memories;
  useEffect(() => {
    uploadManager.setUser(session?.user.id ?? '');
    return () => uploadManager.setUser('');
  }, [session?.user.id]);
  useEffect(() => uploadManager.onCompleted(memories.refresh), [memories.refresh]);

  useEffect(() => {
    setSelectionNames({});
    setFriendPicker(false);
    setOwner('all');
    setState('');
    setQuery('');
    setCategory('');
    setExtra({
      author: '',
      tag: '',
      collection: '',
      from: '',
      to: '',
      media: '',
      withoutLocation: false,
    });
  }, [session?.user.id, setOwner, setState, setQuery, setCategory, setExtra]);
  const dirty = useRef(false);
  const setDirty = useRef((value: boolean) => {
    dirty.current = value;
  }).current;
  const canLeave = () => !dirty.current || window.confirm(t('Закрыть без сохранения изменений?'));
  const openMemory = (id: ResourceRef | 'new') => {
    if (
      (id !== 'new' &&
        selected &&
        selected !== 'new' &&
        resourceKey(id) === resourceKey(selected)) ||
      !canLeave()
    ) {
      return;
    }
    if (id === 'new') {
      const selected = memories.collections.find(
        (item) =>
          item.id === memories.extra.collection &&
          (item.can_edit || !item.owner_id || item.owner_id === session?.user.id),
      );
      const collection = selected?.id ?? '';
      const author =
        selected?.owner_id && selected.owner_id !== session?.user.id ? selected.owner_id : '';
      memories.setOwner(author ? 'friends' : 'me');
      memories.setState('');
      memories.setCategory('');
      memories.setQuery('');
      if (!author) {
        setSelectionNames({});
      }
      memories.setExtra({
        author,
        tag: '',
        collection,
        from: '',
        to: '',
        media: '',
        withoutLocation: false,
      });
    }
    setNotice('');
    setSettings(false);
    dirty.current = false;
    setMobilePanel(false);
    setCluster(null);
    setPicked(null);
    setConfirmedPoint(null);
    setSelected(id === 'new' ? null : { id: id.id, owner_id: id.owner_id });
    setPicking(id === 'new');
  };
  const openSettings = (tab?: 'friends') => {
    if (settings || !canLeave()) {
      return;
    }
    setFriendPicker(false);
    setSettingsInitialTab(tab);
    setNotice('');
    dirty.current = false;
    setMobilePanel(false);
    setSelected(null);
    setPicking(false);
    setCluster(null);
    setSettings(true);
  };
  const closeSettings = () => {
    if (!canLeave()) {
      return;
    }
    setNotice('');
    dirty.current = false;
    setSettings(false);
    setMobilePanel(false);
  };
  const showMap = () => {
    if (!canLeave()) {
      return;
    }
    memories.setState('');
    setNotice('');
    dirty.current = false;
    setSettings(false);
    setMobilePanel(false);
    setSelected(null);
    setCluster(null);
    setPicking(false);
  };
  const showLibrary = () => {
    if (mobilePanel && !settings && !selected && !picking && !cluster) {
      setNotice('');
      return;
    }
    if (!canLeave()) {
      return;
    }
    setNotice('');
    dirty.current = false;
    setSettings(false);
    setSelected(null);
    setCluster(null);
    setPicking(false);
    setMobilePanel(true);
  };
  const browseSelection = (selection: LibrarySelection, label: string) => {
    if (!canLeave()) {
      return;
    }
    dirty.current = false;
    setSelectionNames(Object.fromEntries(Object.values(selection).map((id) => [id, label])));
    memories.setState('');
    memories.setOwner(
      selection.author ? (selection.author === session?.user.id ? 'me' : 'friends') : 'all',
    );
    memories.setQuery('');
    memories.setCategory('');
    memories.setExtra({
      author: '',
      tag: '',
      collection: '',
      from: '',
      to: '',
      media: '',
      withoutLocation: false,
      ...selection,
    });
    showLibrary();
  };
  const changeAudience = (scope: AudienceScope, author = '', name = '') => {
    if (!canLeave()) {
      return;
    }
    dirty.current = false;
    setNotice('');
    setSelected(null);
    setCluster(null);
    setPicking(false);
    setFriendPicker(false);
    memories.setState('');
    memories.setOwner(scope);
    memories.setQuery('');
    memories.setCategory('');
    memories.setExtra({
      author,
      tag: '',
      collection: '',
      from: '',
      to: '',
      media: '',
      withoutLocation: false,
    });
    setSelectionNames(author ? { [author]: name } : {});
  };
  const audienceScope: AudienceScope = memories.extra.author
    ? memories.extra.author === session?.user.id
      ? 'me'
      : 'friends'
    : (memories.owner as AudienceScope);
  const friendName =
    audienceScope === 'friends' && memories.extra.author
      ? selectionNames[memories.extra.author] ||
        memories.facets.authors.find((author) => author.id === memories.extra.author)?.name ||
        t('Друг')
      : undefined;
  const audienceProps = {
    scope: audienceScope,
    friendName,
    onScope: changeAudience,
    onChooseFriend: () => {
      if (!canLeave()) {
        return;
      }
      dirty.current = false;
      setSelected(null);
      setCluster(null);
      setFriendPicker(true);
    },
  };
  const removeAlbumItem = async (record: MemorySummary, albumID: string) => {
    try {
      const full = await api<Memory>(ownedPath('/memories/' + record.id, record.owner_id));
      if (full.version !== record.version) {
        throw new APIError(412, 'version_conflict');
      }
      await removeMemoryFromAlbum(full, albumID);
      memories.refresh();
      setNotice(t('Воспоминание убрано из альбома.'));
    } catch (failure) {
      setNotice(errorMessage(failure));
    }
  };
  const choosePoint = (value: boolean) => {
    setPicked(null);
    setPicking(value);
  };
  const confirmPoint = () => {
    if (!picked) {
      return;
    }
    setConfirmedPoint({ ...picked });
    setPicking(false);
    setPicked(null);
    if (!selected) {
      setSelected('new');
    }
  };
  const initialMode =
    window.location.pathname === '/verify'
      ? 'verify'
      : window.location.pathname === '/reset'
        ? 'reset'
        : 'login';

  useEffect(() => {
    const abort = new AbortController();
    api<MapConfig>('/map/config', { signal: abort.signal })
      .then(setConfig)
      .catch((error) => {
        if (!abort.signal.aborted) {
          setNotice(errorMessage(error));
        }
      });
    api<Session>('/auth/session', { signal: abort.signal })
      .then((value) => {
        setSession(value);
        setCSRF(value.csrf_token);
      })
      .catch((error) => {
        if (!abort.signal.aborted && !(error instanceof APIError && error.status === 401)) {
          setNotice(errorMessage(error));
        }
      });
    if (initialMode !== 'login') {
      setAuth(true);
    }
    return () => abort.abort();
  }, [initialMode]);
  const goTo = (place: {
    lon: number;
    lat: number;
    name?: string;
    zoom?: number;
    highlight?: boolean;
  }) => {
    searchInput.current?.blur();
    setCommand({
      id: Date.now(),
      lon: place.lon,
      lat: place.lat,
      label: place.name,
      highlight: place.highlight,
      zoom: place.zoom ?? 15.8,
    });
    placeSearch.dismiss();
    setMobilePanel(false);
  };
  const logout = async () => {
    if (!canLeave()) {
      return;
    }
    try {
      await api('/auth/logout', { method: 'POST' });
      if (session) {
        clearUploadResume(session.user.id);
      }
      setSession(null);
      setCSRF('');
      setPicked(null);
      setSelected(null);
      setPicking(false);
      setSettings(false);
    } catch (error) {
      setNotice(errorMessage(error));
    }
  };
  const restore = async (record: MemorySummary) => {
    try {
      await api(ownedPath('/memories/' + record.id + '/restore', record.owner_id), {
        method: 'POST',
        version: { kind: 'memory', id: record.id, value: record.version },
      });
      memories.refresh();
      setNotice(t('Воспоминание восстановлено в категории «Личное».'));
    } catch (error) {
      setNotice(errorMessage(error));
    }
  };
  const purge = async (record: MemorySummary) => {
    if (
      !window.confirm(
        t('Удалить воспоминание и его файлы окончательно? Восстановить их будет нельзя.'),
      )
    ) {
      return;
    }
    try {
      const result = await api<Operation>(
        ownedPath('/memories/' + record.id + '/purge', record.owner_id),
        {
          method: 'POST',
          body: { confirm: true },
          version: { kind: 'memory', id: record.id, value: record.version },
        },
      );
      memories.refresh();
      setNotice(
        result.privacy_state === 'DURABLE'
          ? t('Принято на окончательное удаление.')
          : t('Доступ закрыт. Подтверждаем отзыв; очистка файлов выполняется в фоне.'),
      );
    } catch (error) {
      setNotice(errorMessage(error));
    }
  };

  const selectedAlbum = memories.collections.find((item) => item.id === memories.extra.collection);
  const canContribute =
    !!selectedAlbum &&
    (selectedAlbum.can_edit ||
      !selectedAlbum.owner_id ||
      selectedAlbum.owner_id === session?.user.id);
  const occludedMap = mobile && !picking && (mobilePanel || !!cluster || !!selected);
  const placeSearch = usePlaceSearch(
    config,
    searchFocus,
    !(settings || auth || friendPicker || occludedMap),
  );
  return (
    <main
      style={{ '--audience-height': `${audienceHeight}px` } as CSSProperties}
      className={'planet-app' + (picking ? ' is-picking' : '') + (settings ? ' settings-open' : '')}
    >
      <header className="topbar" inert={friendPicker}>
        <a
          className="brand"
          href="/"
          onClick={(event) => {
            event.preventDefault();
            showMap();
          }}
          aria-label="Memory Planet"
        >
          <img src="/planet.svg" alt="" />
          <span>
            memory<span className="brand-light">planet</span>
            <small>{t('МЕСТА ВАШЕЙ ИСТОРИИ')}</small>
          </span>
        </a>
        <form
          inert={settings || auth || occludedMap}
          className="place-search"
          aria-busy={placeSearch.searching}
          onSubmit={(event) => {
            event.preventDefault();
            void placeSearch.submit();
          }}
          role="search"
        >
          <Search size={18} />
          <input
            ref={searchInput}
            enterKeyHint="search"
            autoComplete="off"
            aria-label={t('Поиск города, улицы или места')}
            value={placeSearch.query}
            onChange={(event) => placeSearch.changeQuery(event.target.value)}
            onCompositionStart={() => placeSearch.changeComposition(true)}
            onCompositionEnd={() => placeSearch.changeComposition(false)}
            onKeyDown={(event) => {
              if (
                event.key === 'Enter' &&
                (event.nativeEvent.isComposing || event.keyCode === 229)
              ) {
                event.preventDefault();
                return;
              }
              if (event.key === 'Escape') {
                event.preventDefault();
                placeSearch.dismiss();
              }
            }}
            placeholder={t('Город, адрес или место')}
            minLength={2}
            maxLength={200}
          />
          {placeSearch.query && (
            <button
              type="button"
              className="clear-search"
              aria-label={t('Очистить поиск')}
              onClick={() => {
                placeSearch.changeQuery('');
                searchInput.current?.focus();
              }}
            >
              <X size={18} />
            </button>
          )}
          <button type="submit" disabled={placeSearch.searching}>
            {placeSearch.searching ? '…' : t('Найти')}
          </button>
          {(placeSearch.items.length > 0 || placeSearch.message) && (
            <div className="place-results">
              {placeSearch.message && (
                <p className="search-notice" role="status">
                  {placeSearch.message}
                </p>
              )}
              {placeSearch.items.map((place) => (
                <button
                  type="button"
                  key={place.id}
                  onClick={() => goTo({ ...place, highlight: true })}
                >
                  <MapPin size={18} />
                  <span>
                    <strong>{place.name}</strong>
                    <small>
                      {place.detail}
                      {place.source === 'GEONAMES' ? ' · GeoNames' : ' · OpenStreetMap'}
                    </small>
                  </span>
                  <ArrowRight size={15} />
                </button>
              ))}
              {placeSearch.items.length > 0 && (
                <small className="search-attribution">
                  <a href="https://www.geonames.org/" target="_blank" rel="noopener noreferrer">
                    GeoNames
                  </a>{' '}
                  ·{' '}
                  <a
                    href="https://creativecommons.org/licenses/by/4.0/"
                    target="_blank"
                    rel="noopener noreferrer"
                  >
                    CC BY 4.0
                  </a>{' '}
                  ·{' '}
                  <a
                    href="https://www.openstreetmap.org/copyright"
                    target="_blank"
                    rel="noopener noreferrer"
                  >
                    © OpenStreetMap
                  </a>
                </small>
              )}
            </div>
          )}
        </form>
        <div className="topbar-actions">
          {!session && (
            <select
              className="locale-select"
              aria-label={t('Language / Язык')}
              value={locale}
              onChange={(event) => setLocale(event.target.value as 'ru' | 'en')}
            >
              <option value="ru">RU</option>
              <option value="en">EN</option>
            </select>
          )}
          <span className="privacy-pill">
            <span />
            {t('Личное пространство')}
          </span>
          {session ? (
            <>
              <button
                className="profile-button"
                title={session.user.email}
                aria-label={t('Открыть профиль')}
                onClick={() => openSettings()}
              >
                <Avatar value={session.user.avatar} />
                <span className="profile-name">{session.user.display_name}</span>
                <ChevronDown size={14} />
              </button>
              <button
                className="icon-button desktop-logout"
                onClick={logout}
                aria-label={t('Выйти')}
              >
                <LogOut size={18} />
              </button>
            </>
          ) : (
            <button className="top-login" onClick={() => setAuth(true)}>
              {t('Войти ')}
              <ArrowRight size={16} />
            </button>
          )}
        </div>
      </header>
      {session ? (
        <aside
          inert={settings || friendPicker}
          className={'explore-panel library-panel' + (mobilePanel ? ' mobile-sheet-open' : '')}
        >
          <div className="mobile-sheet-header">
            <h2>{session ? t('Воспоминания') : t('Места')}</h2>
            <button
              className="icon-button"
              aria-label={t('Вернуться к карте')}
              onClick={() => setMobilePanel(false)}
            >
              <X size={22} />
            </button>
          </div>

          <h1 className="library-title">{t('Воспоминания')}</h1>
          <MemoryAudience {...audienceProps} />
          {(audienceScope !== 'friends' || canContribute) && (
            <button className="primary-button" onClick={() => openMemory('new')}>
              {canContribute ? t('Добавить в альбом') : t('Новое воспоминание')}
              <ArrowRight size={18} />
            </button>
          )}
          {audienceScope !== 'friends' && (
            <div className="library-tabs" role="group" aria-label={t('Состояние воспоминаний')}>
              {[
                { value: '', label: t('Все записи') },
                { value: 'draft', label: t('Черновики') },
                { value: 'trashed', label: t('Корзина') },
              ].map((tab) => (
                <button
                  className={memories.state === tab.value ? 'active' : ''}
                  key={tab.value}
                  onClick={() => {
                    memories.setState(tab.value);
                    memories.setOwner(tab.value ? 'me' : audienceScope);
                    memories.setCategory('');
                    memories.setQuery('');
                    memories.setExtra({
                      author: tab.value ? '' : memories.extra.author,
                      tag: '',
                      collection: '',
                      from: '',
                      to: '',
                      media: '',
                      withoutLocation: false,
                    });
                    if (tab.value) {
                      setSelectionNames({});
                    }
                  }}
                >
                  {tab.label}
                </button>
              ))}
            </div>
          )}
          <LibraryFilters memories={memories} names={selectionNames} />
          <div className="memory-list" aria-busy={memories.loading}>
            {!memories.items.length && memories.loading && (
              <p role="status">{t('Загружаем воспоминания…')}</p>
            )}
            {!memories.items.length && !memories.loading && (
              <div className="empty-library">
                <span>✧</span>
                <h3>
                  {memories.state === 'trashed'
                    ? t('Корзина пуста')
                    : memories.extra.author || memories.owner === 'friends'
                      ? t('Нет доступных воспоминаний')
                      : t('Пока нет воспоминаний')}
                </h3>
                <p>
                  {memories.state === 'trashed'
                    ? t('Удалённые записи хранятся здесь 30 дней.')
                    : memories.extra.author || memories.owner === 'friends'
                      ? t(
                          'Здесь появятся воспоминания, которыми друг поделится с вами. Проверьте также выбранные фильтры.',
                        )
                      : t(
                          'Создайте воспоминание в любом месте мира. Сначала оно будет видно только вам.',
                        )}
                </p>
              </div>
            )}
            {memories.items.map((record) => (
              <article key={resourceKey(record)} className="memory-list-item">
                <button
                  className="memory-list-open"
                  onClick={() => memories.state !== 'trashed' && openMemory(record)}
                  disabled={memories.state === 'trashed'}
                >
                  <span className="memory-list-icon">
                    <MapPin size={19} />
                    {record.cover && (
                      <img
                        src={previewURL(record.cover)}
                        alt=""
                        loading="lazy"
                        decoding="async"
                        onError={(event) => {
                          event.currentTarget.hidden = true;
                        }}
                      />
                    )}
                  </span>
                  <span>
                    <strong>{record.title || t('Без названия')}</strong>
                    <small>
                      {record.state === 'DRAFT' ? t('Черновик · ') : ''}
                      {record.owner_id !== session.user.id
                        ? memoryAuthor(record) +
                          (record.location?.place_label ? ' · ' + record.location.place_label : '')
                        : record.location?.place_label || memoryAuthor(record)}
                    </small>
                  </span>
                  <ArrowRight size={15} />
                </button>
                {memories.extra.collection &&
                  record.owner_id === session.user.id &&
                  memories.state !== 'trashed' && (
                    <button
                      className="text-button album-remove"
                      onClick={() => void removeAlbumItem(record, memories.extra.collection)}
                    >
                      {t('Убрать из альбома')}
                    </button>
                  )}
                {memories.state === 'trashed' && (
                  <div className="inline-actions">
                    <button className="text-button" onClick={() => void restore(record)}>
                      {t('Восстановить')}
                    </button>
                    <button className="text-button danger" onClick={() => void purge(record)}>
                      {t('Удалить навсегда')}
                    </button>
                  </div>
                )}
              </article>
            ))}
          </div>
          {memories.nextCursor && (
            <button
              className="secondary-button full-width"
              disabled={memories.loading}
              onClick={() => void memories.loadMore()}
            >
              {t('Показать ещё')}
            </button>
          )}
        </aside>
      ) : (
        <aside
          inert={settings || friendPicker}
          className={'explore-panel' + (mobilePanel ? ' mobile-sheet-open' : '')}
        >
          <div className="mobile-sheet-header">
            <h2>{session ? t('Воспоминания') : t('Места')}</h2>
            <button
              className="icon-button"
              aria-label={t('Вернуться к карте')}
              onClick={() => setMobilePanel(false)}
            >
              <X size={22} />
            </button>
          </div>
          <div className="panel-heading">
            <span className="eyebrow">
              <Globe2 size={16} />
              Memory Planet
            </span>
          </div>
          <h1>{t('Ваши воспоминания на карте мира')}</h1>
          <p className="intro-copy">
            {t('Отмечайте любимые места, добавляйте фото и делитесь с близкими.')}
          </p>
          <button className="primary-button" onClick={() => setAuth(true)}>
            {t('Сохранить воспоминание')}
            <ArrowRight size={18} />
          </button>
          <div className="panel-divider" />
          <div className="section-caption">
            <span>{t('КУДА ОТПРАВИМСЯ?')}</span>
            <Sparkles size={15} />
          </div>
          <div className="destination-list">
            {destinations.map((destination, index) => (
              <button key={destination.name} onClick={() => goTo(destination)}>
                <span className={'city-monogram city-' + index}>
                  {destination.letter}
                  <span>✦</span>
                </span>
                <span className="city-name">
                  <strong>{destination.name}</strong>
                  <small>{destination.local}</small>
                </span>
                <ArrowRight size={16} />
              </button>
            ))}
          </div>
        </aside>
      )}
      <div className="map-workspace" inert={settings || auth || occludedMap || friendPicker}>
        {session && mobile && !settings && !occludedMap && !picking && (
          <div className="map-audience">
            <MemoryAudience {...audienceProps} onHeight={setAudienceHeight}>
              <AlbumFilter memories={memories} names={selectionNames} compact />
            </MemoryAudience>
          </div>
        )}
        {config ? (
          <Suspense
            fallback={
              <div className="globe-stage">
                <div className="map-loading">
                  <span className="orbit-loader" />
                  {t('Готовим глобус')}
                </div>
              </div>
            }
          >
            <Globe
              config={config}
              preferences={session?.user.map_preferences}
              cameraKey={'memoryplanet:camera:' + (session?.user.id ?? 'visitor')}
              command={command}
              pins={memories.pins}
              pinsScope={memories.pinsScope}
              onMapMoveStart={memories.onMapMoveStart}
              picking={picking}
              candidate={picking ? picked : null}
              onPick={setPicked}
              onSelect={openMemory}
              onCluster={(token) => {
                if (!canLeave()) {
                  return;
                }
                setCluster(token);
                setSelected(null);
                setPicking(false);
              }}
              onCamera={(focus) => {
                searchFocus.current = focus;
              }}
              onViewport={memories.onViewport}
            />
          </Suspense>
        ) : (
          <div className="globe-stage">
            <div className="map-loading">
              <span className="orbit-loader" />
              {t('Соединяемся с Memory Planet')}
            </div>
          </div>
        )}
      </div>
      {picking && (
        <section className="point-confirmation" aria-label={t('Выбор места')}>
          <div>
            <MapPin size={23} />
            <span>
              <strong>
                {picked ? t('Создать здесь воспоминание?') : t('Где случился этот момент?')}
              </strong>
              <small>
                {picked
                  ? picked.place_label || `${picked.lat.toFixed(5)}, ${picked.lon.toFixed(5)}`
                  : t('Нажмите на нужное место на карте')}
              </small>
            </span>
            <button
              className="icon-button"
              aria-label={t('Отменить выбор места')}
              onClick={() => choosePoint(false)}
            >
              <X size={20} />
            </button>
          </div>
          {picked && (
            <>
              <p>{t('Можно нажать в другом месте, чтобы передвинуть метку.')}</p>
              <button className="primary-button" onClick={confirmPoint}>
                {t('Да, здесь')}
                <ArrowRight size={18} />
              </button>
            </>
          )}
        </section>
      )}
      <nav inert={friendPicker} className="mobile-navigation" aria-label={t('Основная навигация')}>
        <button aria-pressed={!mobilePanel && !selected && !settings} onClick={showMap}>
          <Globe2 size={22} />
          <span>{t('Карта')}</span>
        </button>
        <button aria-pressed={mobilePanel && !settings} onClick={showLibrary}>
          <List size={22} />
          <span>{session ? t('Список') : t('Места')}</span>
        </button>
        <button
          className="mobile-add"
          onClick={() => (session ? openMemory('new') : setAuth(true))}
        >
          <Plus size={23} />
          <span>{session ? t('Добавить') : t('Сохранить')}</span>
        </button>
        <button aria-pressed={settings} onClick={() => (session ? openSettings() : setAuth(true))}>
          <UserRound size={22} />
          <span>{session ? t('Профиль') : t('Войти')}</span>
        </button>
      </nav>
      {cluster && session && (
        <ClusterPanel token={cluster} onClose={() => setCluster(null)} onSelect={openMemory} />
      )}
      {selected && session && (
        <MemoryPanel
          onDirty={setDirty}
          key={selected === 'new' ? 'new' : resourceKey(selected)}
          target={selected}
          session={session}
          categories={memories.categories}
          tags={memories.tags}
          collections={memories.collections}
          initialCollection={
            memories.collections.some((item) => item.id === memories.extra.collection)
              ? memories.extra.collection
              : undefined
          }
          picked={confirmedPoint}
          picking={picking}
          onPicking={choosePoint}
          onClose={() => {
            setSelected(null);
            setPicking(false);
          }}
          onSaved={(record) => {
            memories.refresh();
            if (record && selected === 'new') {
              setSelected({ id: record.id, owner_id: record.owner_id });
            }
          }}
          onFocus={(location) => {
            goTo(location);
            if (mobile) {
              setSelected(null);
            }
          }}
        />
      )}
      {settings && session && (
        <SettingsDialog
          initialTab={settingsInitialTab}
          onBrowse={browseSelection}
          onDirty={setDirty}
          onLogout={() => void logout()}
          session={session}
          onSession={(value) =>
            setSession((current) =>
              current &&
              current.user.id === value.user.id &&
              current.user.version <= value.user.version
                ? { ...current, user: value.user }
                : current,
            )
          }
          onClose={closeSettings}
          onChanged={memories.refresh}
          onSignedOut={() => {
            clearUploadResume(session.user.id);
            setSession(null);
            setCSRF('');
            setSettings(false);
            setSelected(null);
            setPicked(null);
          }}
        />
      )}

      {friendPicker && session && (
        <FriendPicker
          onSelect={(friend) => changeAudience('friends', friend.user_id, friend.display_name)}
          onClose={() => setFriendPicker(false)}
          onManage={() => openSettings('friends')}
        />
      )}
      {session && <BackgroundUploads userID={session.user.id} onOpen={openMemory} />}
      {notice && (
        <div className="toast" role="status">
          {notice}
          <button onClick={() => setNotice('')} aria-label={t('Закрыть уведомление')}>
            ×
          </button>
        </div>
      )}
      {picked && (
        <span className="sr-only">
          {picked.lat}, {picked.lon}
        </span>
      )}
      {auth && (
        <AuthDialog
          initialMode={initialMode}
          onClose={() => {
            setAuth(false);
            if (initialMode !== 'login') {
              window.history.replaceState(null, '', '/');
            }
          }}
          onLogin={(value) => {
            setSession(value);
            setAuth(false);
            setNotice('');
          }}
        />
      )}
    </main>
  );
}

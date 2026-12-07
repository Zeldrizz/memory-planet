import { t } from '../../i18n/locale';
import { useState } from 'react';
import { AlbumFilter } from './AlbumFilter';
import { DateInput } from '../../components/DateInput';
import type { ExtraFilters, useMemories } from './useMemories';

export function LibraryFilters({
  memories: m,
  names = {},
}: {
  memories: ReturnType<typeof useMemories>;
  names?: Record<string, string>;
}) {
  const [dateReset, setDateReset] = useState(0);
  const set = <K extends keyof ExtraFilters>(key: K, value: ExtraFilters[K]) =>
    m.setExtra((old) => ({ ...old, [key]: value }));
  const selections = [{ key: 'tag' as const, label: t('Тег'), options: m.facets.tags }].filter(
    (item) => m.extra[item.key],
  );
  return (
    <div className="library-filters">
      {!!selections.length && (
        <div className="active-library-filters" aria-label={t('Выбранные фильтры')}>
          {selections.map((item) => (
            <div key={item.key}>
              <span>
                {item.label}:{' '}
                <strong>
                  {item.options.find((option) => option.id === m.extra[item.key])?.name ??
                    names[m.extra[item.key]] ??
                    t('Выбрано')}
                </strong>
              </span>
              <button
                className="icon-button"
                aria-label={t('Сбросить фильтр') + ': ' + item.label}
                onClick={() => set(item.key, '')}
              >
                ×
              </button>
            </div>
          ))}
        </div>
      )}
      <input
        aria-label={t('Поиск по воспоминаниям')}
        placeholder={t('Найти воспоминание')}
        value={m.query}
        onChange={(event) => m.setQuery(event.target.value)}
      />
      <AlbumFilter memories={m} names={names} />
      <details className="advanced-filters">
        <summary>{t('Другие фильтры')}</summary>
        <label>
          {t('Категория воспоминаний')}
          <select
            aria-label={t('Категория воспоминаний')}
            value={m.category}
            onChange={(event) => m.setCategory(event.target.value)}
          >
            <option value="">{t('Все категории')}</option>
            {m.facets.categories.map((item) => (
              <option key={item.id} value={item.id}>
                {item.name}
              </option>
            ))}
          </select>
        </label>
        <div className="field-row">
          <DateInput
            label={t('С даты')}
            value={m.extra.from}
            max={m.extra.to || undefined}
            resetKey={dateReset}
            onChange={(value) => set('from', value)}
          />
          <DateInput
            label={t('По дату')}
            value={m.extra.to}
            min={m.extra.from || undefined}
            resetKey={dateReset}
            onChange={(value) => set('to', value)}
          />
        </div>
        <label>
          {t('Тег')}
          <select value={m.extra.tag} onChange={(event) => set('tag', event.target.value)}>
            <option value="">{t('Любой')}</option>
            {m.facets.tags.map((item) => (
              <option key={item.id} value={item.id}>
                {item.name}
              </option>
            ))}
          </select>
        </label>
        <label>
          {t('Материалы')}
          <select value={m.extra.media} onChange={(event) => set('media', event.target.value)}>
            <option value="">{t('Любые')}</option>
            <option value="IMAGE">{t('Фотографии')}</option>
            <option value="VIDEO">{t('Видео')}</option>
            <option value="AUDIO">{t('Аудио')}</option>
            <option value="ATTACHMENT">{t('Документы и файлы')}</option>
          </select>
        </label>
        {m.owner !== 'friends' && (
          <label className="checkbox-label">
            <input
              type="checkbox"
              checked={m.extra.withoutLocation}
              onChange={(event) => set('withoutLocation', event.target.checked)}
            />
            {t('Мои записи без места')}
          </label>
        )}
        <button
          className="text-button"
          onClick={() => {
            m.setExtra({
              author: m.extra.author,
              tag: '',
              collection: '',
              from: '',
              to: '',
              media: '',
              withoutLocation: false,
            });
            m.setCategory('');
            m.setQuery('');
            setDateReset((value) => value + 1);
          }}
        >
          {t('Сбросить фильтры')}
        </button>
        <small>{t('Фильтр по дате скрывает воспоминания, у которых дата не указана.')}</small>
      </details>
    </div>
  );
}

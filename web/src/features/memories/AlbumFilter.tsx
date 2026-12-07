import { ChevronDown } from 'lucide-react';
import { t } from '../../i18n/locale';
import type { FilterOption, useMemories } from './useMemories';

type Library = ReturnType<typeof useMemories>;

export function albumChoices(
  library: Pick<Library, 'owner' | 'extra' | 'facets' | 'collections' | 'userID'>,
): FilterOption[] {
  const personal = (id: string, owner: string | undefined) =>
    owner === library.userID ||
    library.collections.some((album) => album.id === id && album.can_edit);
  const mine = library.collections
    .filter((item) => {
      const owner = item.owner_id || library.userID;
      return (
        (!library.extra.author || owner === library.extra.author) &&
        (library.owner === 'friends' || personal(item.id, owner)) &&
        (library.owner !== 'friends' || owner !== library.userID)
      );
    })
    .map((item) => ({ id: item.id, name: item.name, owner_id: item.owner_id || library.userID }));
  const visible = library.facets.collections.filter(
    (item) =>
      (!library.extra.author || item.owner_id === library.extra.author) &&
      (library.owner === 'friends' || personal(item.id, item.owner_id ?? '')) &&
      (library.owner !== 'friends' || item.owner_id !== library.userID),
  );
  return [...new Map([...visible, ...mine].map((item) => [item.id, item])).values()].sort((a, b) =>
    a.name.localeCompare(b.name),
  );
}

export function AlbumFilter({
  memories,
  names = {},
  compact = false,
}: {
  memories: Library;
  names?: Record<string, string>;
  compact?: boolean;
}) {
  const options = albumChoices(memories);
  return (
    <label className="album-filter">
      <span className="album-filter-label">{t('Альбом')}</span>
      <span className="album-select">
        <select
          aria-label={t('Альбом')}
          value={memories.extra.collection}
          onChange={(event) => {
            const collection = event.currentTarget.value;
            memories.setExtra((old) => ({ ...old, collection }));
          }}
        >
          <option value="">{compact ? t('Альбомы') : t('Все альбомы')}</option>
          {memories.extra.collection &&
            !options.some((item) => item.id === memories.extra.collection) && (
              <option value={memories.extra.collection}>
                {names[memories.extra.collection] || t('Выбранный альбом')}
              </option>
            )}
          {options.map((item) => {
            const author =
              item.owner_id &&
              item.owner_id !== memories.userID &&
              item.owner_id !== memories.extra.author
                ? memories.facets.authors.find((person) => person.id === item.owner_id)?.name ||
                  item.owner_name
                : '';
            return (
              <option key={item.id} value={item.id}>
                {item.name}
                {author ? ' · ' + author : ''}
              </option>
            );
          })}
        </select>
        <ChevronDown size={16} strokeWidth={1.75} aria-hidden="true" />
      </span>
    </label>
  );
}

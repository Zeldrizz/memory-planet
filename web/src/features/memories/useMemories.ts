import { useCallback, useEffect, useRef, useState } from 'react';
import {
  api,
  directory,
  errorMessage,
  type LibraryNode,
  type MemorySummary,
  type Session,
} from '../../api/client';
import type { Pin } from '../../map/Globe';
import { resourceKey } from '../../api/owner';
import {
  bufferedViewport,
  clusterLevel,
  coversViewport,
  type Viewport,
} from '../../map/clusterViewport';
export type { Viewport } from '../../map/clusterViewport';

export interface FilterOption {
  id: string;
  name: string;
  owner_id?: string;
  owner_name?: string;
}
export interface Facets {
  authors: FilterOption[];
  categories: FilterOption[];
  tags: FilterOption[];
  collections: FilterOption[];
}
export interface ExtraFilters {
  author: string;
  tag: string;
  collection: string;
  from: string;
  to: string;
  media: string;
  withoutLocation: boolean;
}
export function useMemories(session: Session | null, report: (message: string) => void) {
  const [items, setItems] = useState<MemorySummary[]>([]);
  const [pins, setPins] = useState<Pin[]>([]);
  const [pinsFilter, setPinsFilter] = useState('');
  const [categories, setCategories] = useState<LibraryNode[]>([]);
  const [tags, setTags] = useState<LibraryNode[]>([]);
  const [collections, setCollections] = useState<LibraryNode[]>([]);
  const [directoryOwner, setDirectoryOwner] = useState<string>();
  const [facetsOwner, setFacetsOwner] = useState<string>();
  const pagination = useRef<AbortController | null>(null);
  const [owner, setOwner] = useState('all');
  const [state, setState] = useState('');
  const [query, setQuery] = useState('');
  const [category, setCategory] = useState('');
  const [extra, setExtra] = useState<ExtraFilters>({
    author: '',
    tag: '',
    collection: '',
    from: '',
    to: '',
    media: '',
    withoutLocation: false,
  });
  const [facets, setFacets] = useState<Facets>({
    authors: [],
    categories: [],
    tags: [],
    collections: [],
  });
  const [nextCursor, setNextCursor] = useState('');
  const [loading, setLoading] = useState(false);
  const [revision, setRevision] = useState(0);
  const [loadedFilter, setLoadedFilter] = useState('');
  const [viewport, setViewport] = useState<Viewport | null>(null);
  const epoch = useRef(0);
  const mapRequest = useRef<AbortController | null>(null);
  const moving = useRef(false);
  const loadedRegion = useRef<{
    viewport: Viewport;
    filter: string;
    revision: number;
    at: number;
  } | null>(null);
  const level = useRef<number | undefined>(undefined);
  const reportRef = useRef(report);
  reportRef.current = report;
  const end = extra.to
    ? new Date(Date.parse(extra.to + 'T00:00:00Z') + 86400000).toISOString().slice(0, 10)
    : '';
  const filters = new URLSearchParams({
    owner,
    ...(extra.author ? { author_id: extra.author } : {}),
    ...(extra.tag ? { tag_id: extra.tag } : {}),
    ...(extra.collection ? { collection_id: extra.collection } : {}),
    ...(extra.media ? { media_kind: extra.media } : {}),
    ...(extra.from ? { date_from: extra.from } : {}),
    ...(end ? { date_to: end } : {}),
    ...(extra.withoutLocation ? { has_location: 'false' } : {}),
    ...(state ? { state } : {}),
    ...(query ? { q: query } : {}),
    ...(category ? { category_id: category } : {}),
  }).toString();
  const userID = session?.user.id;
  const filterKey = (userID ?? '') + ':' + filters;
  const latestFilter = useRef(filterKey);
  latestFilter.current = filterKey;
  const refresh = useCallback(() => setRevision((value) => value + 1), []);
  const onMapMoveStart = useCallback(() => {
    moving.current = true;
    ++epoch.current;
    mapRequest.current?.abort();
  }, []);
  const onViewport = useCallback((value: Viewport) => {
    moving.current = false;
    setViewport(value);
  }, []);
  useEffect(() => {
    if (!userID) {
      setItems([]);
      setPins([]);
      setCategories([]);
      setTags([]);
      setCollections([]);
      setFacets({ authors: [], categories: [], tags: [], collections: [] });
      return;
    }
    const abort = new AbortController();
    setLoading(true);
    const timer = window.setTimeout(() => {
      void api<{ items: MemorySummary[]; next_cursor?: string }>('/memories?' + filters, {
        signal: abort.signal,
      })
        .then((page) => {
          if (!abort.signal.aborted) {
            setItems(page.items);
            setNextCursor(page.next_cursor ?? '');
            setLoadedFilter(filterKey);
          }
        })
        .catch((error) => {
          if (!abort.signal.aborted) {
            reportRef.current(errorMessage(error));
          }
        })
        .finally(() => {
          if (!abort.signal.aborted) {
            setLoading(false);
          }
        });
    }, 180);
    return () => {
      window.clearTimeout(timer);
      abort.abort();
      pagination.current?.abort();
      pagination.current = null;
    };
  }, [userID, filters, filterKey, revision]);
  useEffect(() => {
    if (!userID) {
      return;
    }
    const abort = new AbortController();
    void Promise.all(
      ['/access-categories', '/tags', '/collections?include_shared=true'].map((path) =>
        directory<LibraryNode>(path, { signal: abort.signal }),
      ),
    )
      .then(([categories, tags, collections]) => {
        if (abort.signal.aborted) {
          return;
        }
        setCategories(categories.items);
        setTags(tags.items);
        setCollections(collections.items);
        setDirectoryOwner(userID);
      })
      .catch((error) => {
        if (!abort.signal.aborted) {
          reportRef.current(errorMessage(error));
        }
      });
    void loadFacets(abort.signal)
      .then((value) => {
        if (!abort.signal.aborted) {
          setFacets(value);
          setFacetsOwner(userID);
        }
      })
      .catch((error) => {
        if (!abort.signal.aborted) {
          reportRef.current(errorMessage(error));
        }
      });
    return () => abort.abort();
  }, [userID, revision]);
  useEffect(() => {
    if (!userID || !viewport || state) {
      loadedRegion.current = null;
      setPins([]);
      return;
    }
    if (moving.current) {
      return;
    }
    level.current = clusterLevel(viewport.zoom, level.current);
    const loaded = loadedRegion.current;
    if (
      loaded?.filter === filterKey &&
      loaded.revision === revision &&
      Date.now() - loaded.at < 15000 &&
      coversViewport(loaded.viewport, viewport, level.current)
    ) {
      return;
    }
    const region = bufferedViewport(viewport, level.current);
    const abort = new AbortController();
    mapRequest.current = abort;
    const current = ++epoch.current;
    const params = new URLSearchParams(filters);
    for (const [key, value] of Object.entries(region)) {
      params.set(key, String(value));
    }
    params.set('viewport_id', String(current));
    const timer = window.setTimeout(() => {
      if (abort.signal.aborted || moving.current) {
        return;
      }
      void api<{ items: Pin[]; viewport_id: string }>('/map/memories?' + params, {
        signal: abort.signal,
      })
        .then((page) => {
          if (
            !abort.signal.aborted &&
            current === epoch.current &&
            !moving.current &&
            page.viewport_id === String(current)
          ) {
            setPins(page.items);
            setPinsFilter(filterKey);
            loadedRegion.current = {
              viewport: region,
              filter: filterKey,
              revision,
              at: Date.now(),
            };
          }
        })
        .catch((error) => {
          if (!abort.signal.aborted) {
            reportRef.current(errorMessage(error));
          }
        });
    }, 100);
    return () => {
      window.clearTimeout(timer);
      abort.abort();
    };
  }, [userID, viewport, filters, filterKey, state, revision]);
  const loadMore = async () => {
    if (!nextCursor || loading || pagination.current) {
      return;
    }
    const expected = filterKey;
    const abort = new AbortController();
    pagination.current = abort;
    setLoading(true);
    try {
      const page = await api<{ items: MemorySummary[]; next_cursor?: string }>(
        '/memories?' + filters + '&cursor=' + encodeURIComponent(nextCursor),
        { signal: abort.signal },
      );
      // Callers disable paging when a new filter request is in flight.
      if (!abort.signal.aborted && expected === latestFilter.current) {
        setItems((old) => [
          ...old,
          ...page.items.filter(
            (item) => !old.some((existing) => resourceKey(existing) === resourceKey(item)),
          ),
        ]);
        setNextCursor(page.next_cursor ?? '');
      }
    } catch (error) {
      if (!abort.signal.aborted && expected === latestFilter.current) {
        reportRef.current(errorMessage(error));
      }
    } finally {
      if (pagination.current === abort) {
        pagination.current = null;
      }
      if (!abort.signal.aborted && expected === latestFilter.current) {
        setLoading(false);
      }
    }
  };
  return {
    userID,
    items: loadedFilter === filterKey ? items : [],
    pins: pinsFilter === filterKey && !state ? pins : [],
    pinsScope: filterKey,
    onMapMoveStart,
    categories: directoryOwner === userID ? categories : [],
    tags: directoryOwner === userID ? tags : [],
    collections: directoryOwner === userID ? collections : [],
    facets:
      facetsOwner === userID ? facets : { authors: [], categories: [], tags: [], collections: [] },
    extra,
    setExtra,
    owner,
    setOwner,
    state,
    setState,
    query,
    setQuery,
    category,
    setCategory,
    loading,
    nextCursor: loadedFilter === filterKey ? nextCursor : '',
    loadMore,
    refresh,
    onViewport,
  };
}

async function loadFacets(signal: AbortSignal): Promise<Facets> {
  const kinds = ['authors', 'categories', 'tags', 'collections'] as const;
  const facets: Facets = { authors: [], categories: [], tags: [], collections: [] };
  const cursors = new Set<string>();
  let cursor = '';
  do {
    const page = await api<Facets & { next_cursor: string }>(
      '/memory-filters?limit=100' + (cursor ? '&cursor=' + encodeURIComponent(cursor) : ''),
      { signal },
    );
    for (const kind of kinds) {
      facets[kind].push(...page[kind]);
    }
    cursor = page.next_cursor;
    if (cursor && cursors.has(cursor)) {
      throw new Error('Repeated facet cursor');
    }
    cursors.add(cursor);
  } while (cursor);
  for (const kind of kinds) {
    facets[kind] = [...new Map(facets[kind].map((item) => [item.id, item])).values()].sort((a, b) =>
      a.name.localeCompare(b.name),
    );
  }
  return facets;
}

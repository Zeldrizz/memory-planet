import { useCallback, useEffect, useRef, useState, type RefObject } from 'react';
import type { MapConfig } from '../api/client';
import { t, useLocale } from '../i18n/locale';
import { searchPlaces, type Place, type SearchFocus } from './search';

const suggestionDelay = 500;
const minimumSuggestionLength = 3;

export function usePlaceSearch(
  config: MapConfig | null,
  focus: RefObject<SearchFocus | undefined>,
  enabled = true,
) {
  const locale = useLocale();
  const [query, setQuery] = useState('');
  const [items, setItems] = useState<Place[]>([]);
  const [message, setMessage] = useState('');
  const [searching, setSearching] = useState(false);
  const [automatic, setAutomatic] = useState(false);
  const [composing, setComposing] = useState(false);
  const timer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  const request = useRef<{ query: string; controller: AbortController } | null>(null);

  const cancel = useCallback(() => {
    clearTimeout(timer.current);
    timer.current = undefined;
    request.current?.controller.abort();
    request.current = null;
  }, []);

  const run = useCallback(
    async (value: string) => {
      const term = value.trim();
      clearTimeout(timer.current);
      timer.current = undefined;
      if (!config || !enabled || term.length < 2 || term.length > 200) {
        return;
      }
      // Enter during an automatic search reuses that request instead of
      // issuing the same provider queries twice.
      if (request.current?.query === term) {
        return;
      }
      cancel();
      const current = { query: term, controller: new AbortController() };
      request.current = current;
      setSearching(true);
      setItems([]);
      setMessage('');
      try {
        const result = await searchPlaces(config, term, current.controller.signal, focus.current);
        if (request.current !== current || current.controller.signal.aborted) {
          return;
        }
        setItems(result.items);
        if (!result.items.length) {
          setMessage(
            t('Место не найдено. Попробуйте местное название или выберите точку на карте.'),
          );
        } else if (result.partial) {
          setMessage(t('Часть поиска недоступна. Показаны результаты доступных источников.'));
        }
      } catch {
        if (request.current === current && !current.controller.signal.aborted) {
          setMessage(t('Поиск мест временно недоступен. Можно исследовать карту вручную.'));
        }
      } finally {
        if (request.current === current) {
          request.current = null;
          setSearching(false);
        }
      }
    },
    [config, enabled, focus, cancel],
  );

  useEffect(() => {
    setSearching(false);
    setItems([]);
    setMessage('');
    if (
      config &&
      enabled &&
      automatic &&
      !config.search.on_submit_only &&
      !composing &&
      query.trim().length >= minimumSuggestionLength
    ) {
      timer.current = setTimeout(() => void run(query), suggestionDelay);
    }
    return cancel;
  }, [query, automatic, composing, config, enabled, locale, run, cancel]);

  const resetResults = () => {
    cancel();
    setSearching(false);
    setItems([]);
    setMessage('');
  };
  const changeQuery = (value: string) => {
    resetResults();
    setQuery(value);
    setAutomatic(true);
  };
  const dismiss = () => {
    resetResults();
    setAutomatic(false);
  };
  const changeComposition = (value: boolean) => {
    resetResults();
    setComposing(value);
  };

  return {
    query,
    items,
    message,
    searching,
    changeQuery,
    changeComposition,
    dismiss,
    submit: () => (composing ? Promise.resolve() : run(query)),
  };
}

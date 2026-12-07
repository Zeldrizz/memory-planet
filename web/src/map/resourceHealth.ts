/** MapLibre emits both resource failures and rendering/programming errors.
 * Keep user messages specific, while retaining the original error for diagnostics.
 * Only a positively identified cancellation can be ignored. */
export type ResourceKind =
  'tiles' | 'labels' | 'icons' | 'style' | 'renderer' | 'memories' | 'unknown';
export interface ResourceIssue {
  kind: ResourceKind;
  message: string;
  retryable: true;
}
interface TileLike {
  state?: string;
  tileID?: { key?: string | number };
}
export interface ResourceEvent {
  error?: unknown;
  sourceId?: string;
  tile?: TileLike;
  coord?: { key?: string | number };
  sourceDataType?: string;
  resourceType?: 'style';
}
const messages: Record<ResourceKind, string> = {
  tiles: 'Не удалось загрузить часть карты. Проверьте соединение и повторите загрузку.',
  labels: 'Не загрузились подписи на карте. Попробуйте загрузить карту снова.',
  icons: 'Не загрузились значки мест. Попробуйте загрузить карту снова.',
  style: 'Не удалось загрузить оформление карты. Попробуйте загрузить карту снова.',
  renderer: 'Не удалось отобразить карту. Попробуйте восстановить её. Ваши воспоминания сохранены.',
  memories: 'Не удалось обновить отметки на карте. Воспоминания доступны в списке.',
  unknown: 'На карте возникла ошибка. Попробуйте восстановить карту.',
};
function errorFields(error: unknown): {
  name?: unknown;
  message?: unknown;
  url?: unknown;
  cause?: unknown;
} {
  return typeof error === 'object' && error !== null
    ? error
    : { message: typeof error === 'string' ? error : '' };
}
export function classifyMapResourceError(event: ResourceEvent): ResourceIssue | null {
  const error = errorFields(event.error);
  // Names survive the browser/worker boundary more reliably than instanceof.
  if (error.name === 'AbortError' || errorFields(error.cause).name === 'AbortError') {
    return null;
  }
  const description = [error.message, error.url]
    .filter((value) => typeof value === 'string')
    .join(' ')
    .toLowerCase();
  let kind: ResourceKind;
  if (/webgl|shader|gpu|graphics context/.test(description)) {
    kind = 'renderer';
  } else if (/glyph|font|\/fonts\//.test(description)) {
    kind = 'labels';
  } else if (/sprite|\/sprites\//.test(description)) {
    kind = 'icons';
  } else if (event.resourceType === 'style' || /style\.json|\/styles\//.test(description)) {
    kind = 'style';
  } else if (event.sourceId === 'mp-memories') {
    kind = 'memories';
  } else if (
    event.tile ||
    event.sourceId ||
    /tilejson|\.pbf(?:\?|\s|$)|\.mvt(?:\?|\s|$)/.test(description)
  ) {
    kind = 'tiles';
  } else {
    kind = 'unknown';
  }
  return { kind, message: messages[kind], retryable: true };
}
function tileKey(event: ResourceEvent): string | undefined {
  const key = event.tile?.tileID?.key ?? event.coord?.key;
  return key === undefined ? undefined : String(key);
}
interface Failure {
  issue: ResourceIssue;
  source?: string;
  tileKey?: string;
  tile?: TileLike;
}
export class MapResourceHealth {
  private readonly failures = new Map<string, Failure>();
  current(): ResourceIssue | null {
    return [...this.failures.values()].at(-1)?.issue ?? null;
  }
  fail(event: ResourceEvent): ResourceIssue | null {
    const issue = classifyMapResourceError(event);
    if (!issue) {
      return this.current();
    }
    const key = `${issue.kind}:${event.sourceId ?? ''}:${tileKey(event) ?? ''}`;
    if (!this.failures.has(key)) {
      // A long offline session must not retain an unbounded number of Tile objects.
      if (this.failures.size >= 256) {
        this.failures.delete(this.failures.keys().next().value!);
      }
      this.failures.set(key, {
        issue,
        source: event.sourceId,
        tileKey: tileKey(event),
        tile: event.tile,
      });
    }
    return this.current();
  }
  recover(event: ResourceEvent): ResourceIssue | null {
    for (const [key, failure] of this.failures) {
      if (event.sourceId !== failure.source) {
        continue;
      }
      // Idle/isSourceLoaded mean requests settled, not that they succeeded.
      if (
        failure.tileKey !== undefined &&
        tileKey(event) === failure.tileKey &&
        event.tile?.state === 'loaded'
      ) {
        this.failures.delete(key);
      } else if (
        failure.tileKey === undefined &&
        failure.source &&
        failure.issue.kind === 'tiles' &&
        event.sourceDataType === 'metadata'
      ) {
        this.failures.delete(key);
      }
    }
    return this.current();
  }
  settle(): ResourceIssue | null {
    for (const [key, failure] of this.failures) {
      // A recovered tile, or one unloaded after moving elsewhere, no longer
      // degrades this view. 'errored' remains active even when the map is idle.
      if (failure.tile?.state === 'loaded' || failure.tile?.state === 'unloaded') {
        this.failures.delete(key);
      }
    }
    return this.current();
  }
  clear(): void {
    this.failures.clear();
  }
}

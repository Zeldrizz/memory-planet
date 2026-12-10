import { api, type MemorySummary } from '../api/client';
import type { MemoryPin, Pin } from './Globe';
import { resourceKey } from '../api/owner';

// The existing signed cluster token keeps the actor, audience and filters in
// force on every page. Keep the result local to the current, cancellable fan.
export async function clusterLeaves(
  pin: Pin,
  signal: AbortSignal,
): Promise<MemoryPin[] | undefined> {
  const items = new Map<string, MemoryPin>();
  const cursors = new Set<string>();
  let cursor = '';
  do {
    const page = await api<{ items: MemorySummary[]; next_cursor?: string }>(
      '/map/clusters/expand',
      {
        method: 'POST',
        body: { cluster_token: pin.cluster_token, cursor, limit: 100 },
        signal,
      },
    );
    if (signal.aborted) {
      return;
    }
    for (const item of page.items) {
      const location = item.location;
      if (
        !item.id ||
        !item.owner_id ||
        !location ||
        !Number.isFinite(location.lon) ||
        !Number.isFinite(location.lat)
      ) {
        return;
      }
      items.set(resourceKey(item), {
        id: item.id,
        owner_id: item.owner_id,
        title: item.title,
        lon: location.lon,
        lat: location.lat,
        count: 1,
        type: 'pin',
        preview: item.cover,
      });
    }
    // A concurrently changed group belongs in the refreshable list rather
    // than a partial or misleading fan. There is no truncation of its members.
    if (items.size > (pin.count ?? 0)) {
      return;
    }
    cursor = page.next_cursor ?? '';
    if (cursor && cursors.has(cursor)) {
      return;
    }
    cursors.add(cursor);
  } while (cursor);
  return items.size === pin.count
    ? [...items.values()].sort((a, b) => resourceKey(a).localeCompare(resourceKey(b)))
    : undefined;
}

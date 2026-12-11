import { api, APIError } from '../api/client';
import type { Preview } from '../features/media/preview';

const concurrency = 2;
const startInterval = 250;
const pageSize = 16;
const requestTimeout = 5000;
const emptyPageRetry = 2000;
type PreviewPage = { items: Preview[]; next_cursor?: string };

export type ClusterPreviewFeed = {
  token: string;
  cursor: string;
  next?: PreviewPage;
  request?: AbortController;
  deadline?: ReturnType<typeof setTimeout>;
  singlePage: boolean;
  stopped: boolean;
  retryAt: number;
  failures: number;
  ready: () => boolean;
  empty: () => void;
};

// One shared scheduler bounds both request concurrency and start rate. Each
// cluster keeps at most one prefetched page; pagination never caps total covers.
// A removed scope cannot publish a late response even if fetch ignores abort.
export class ClusterPreviewPages {
  private feeds = new Set<ClusterPreviewFeed>();
  private active = 0;
  private lastStart = -Infinity;

  constructor(private suspended: () => boolean) {}

  add(token: string, ready: () => boolean, empty: () => void): ClusterPreviewFeed {
    const feed = {
      token,
      cursor: '',
      singlePage: false,
      stopped: false,
      retryAt: 0,
      failures: 0,
      ready,
      empty,
    };
    this.feeds.add(feed);
    return feed;
  }

  remove(feed: ClusterPreviewFeed | undefined) {
    if (!feed) {
      return;
    }
    this.feeds.delete(feed);
    this.cancel(feed);
  }

  take(feed: ClusterPreviewFeed): Preview[] | undefined {
    const items = feed.next?.items;
    feed.next = undefined;
    return items;
  }

  pause() {
    for (const feed of this.feeds) {
      this.cancel(feed);
    }
  }

  private cancel(feed: ClusterPreviewFeed) {
    clearTimeout(feed.deadline);
    feed.request?.abort();
  }

  private retry(feed: ClusterPreviewFeed) {
    feed.retryAt = Date.now() + Math.min(60000, 1000 * 2 ** Math.min(feed.failures++, 6));
  }

  pump() {
    if (
      this.suspended() ||
      this.active >= concurrency ||
      Date.now() - this.lastStart < startInterval
    ) {
      return;
    }
    const feed = [...this.feeds].find(
      (item) =>
        item.ready() &&
        !item.request &&
        !item.next &&
        !item.singlePage &&
        !item.stopped &&
        item.retryAt <= Date.now(),
    );
    if (!feed) {
      return;
    }
    const request = new AbortController();
    const cursor = feed.cursor;
    feed.request = request;
    const deadline = setTimeout(() => {
      if (this.feeds.has(feed)) {
        this.retry(feed);
      }
      request.abort();
    }, requestTimeout);
    feed.deadline = deadline;
    this.active++;
    this.lastStart = Date.now();
    void api<PreviewPage>('/map/clusters/previews', {
      method: 'POST',
      body: { cluster_token: feed.token, cursor, limit: pageSize },
      signal: request.signal,
    })
      .then((page) => {
        if (request.signal.aborted || !this.feeds.has(feed)) {
          return;
        }
        if (page.next_cursor && page.next_cursor === cursor) {
          feed.stopped = true;
          return;
        }
        feed.failures = 0;
        if (!page.items.length) {
          if (!cursor) {
            feed.stopped = true;
            feed.empty();
          } else {
            feed.cursor = '';
            feed.retryAt = Date.now() + emptyPageRetry;
          }
          return;
        }
        feed.singlePage = !cursor && !page.next_cursor;
        feed.next = page;
        feed.cursor = page.next_cursor ?? '';
      })
      .catch((failure) => {
        if (request.signal.aborted || !this.feeds.has(feed)) {
          return;
        }
        if (failure instanceof APIError && ![429, 502, 503, 504].includes(failure.status)) {
          feed.stopped = true;
          if ([401, 403, 404].includes(failure.status)) {
            feed.empty();
          }
        } else {
          this.retry(feed);
        }
      })
      .finally(() => {
        clearTimeout(deadline);
        if (feed.deadline === deadline) {
          feed.deadline = undefined;
        }
        this.active--;
        if (feed.request === request) {
          feed.request = undefined;
        }
      });
  }
}

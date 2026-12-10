// @vitest-environment jsdom
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { t } from '../../i18n/locale';
import type { MemorySummary } from '../../api/client';
import { ClusterPanel } from './ClusterPanel';

const mocks = vi.hoisted(() => ({ api: vi.fn() }));
vi.mock('../../api/client', async (original) => ({
  ...(await original<object>()),
  api: mocks.api,
}));
afterEach(() => {
  cleanup();
  mocks.api.mockReset();
});

function summary(id: string, title: string): MemorySummary {
  return {
    id,
    title,
    owner_id: 'owner',
    created_by: 'creator',
    creator_name: 'Мария',
    body_excerpt: 'Короткая подпись',
    state: 'PUBLISHED',
    version: 1,
    location: null,
    created_at: '2026-01-02T03:04:05Z',
    capture_time: { local: '2026-01-02T03:04:05', precision: 'DAY' },
    cover: { owner_id: 'storage-owner', asset_id: 'asset', variant_id: 'thumbnail' },
  };
}

it('renders the author, capture date and cover directly from a summary', async () => {
  mocks.api.mockResolvedValue({ items: [summary('one', 'У реки')], next_cursor: '' });
  const select = vi.fn();
  render(<ClusterPanel token="cell-one" onClose={vi.fn()} onSelect={select} />);
  await screen.findByText('У реки');
  expect(screen.getByText(/Мария/)).toBeTruthy();
  const image = document.querySelector('img')!;
  expect(image.getAttribute('src')).toBe(
    '/api/v1/media/asset/variants/thumbnail/content?owner_id=storage-owner',
  );
  fireEvent.click(screen.getByText('У реки'));
  expect(select).toHaveBeenCalledWith(expect.objectContaining({ id: 'one', owner_id: 'owner' }));
});

it('cancels paging and ignores late rows after selecting another cluster', async () => {
  let finish!: (value: { items: MemorySummary[] }) => void;
  let signal!: AbortSignal;
  mocks.api
    .mockResolvedValueOnce({ items: [summary('one', 'Первая ячейка')], next_cursor: 'next-a' })
    .mockImplementationOnce((_path: string, options: { signal: AbortSignal }) => {
      signal = options.signal;
      return new Promise((resolve) => {
        finish = resolve;
      });
    })
    .mockResolvedValueOnce({ items: [summary('two', 'Вторая ячейка')], next_cursor: '' });
  const { rerender } = render(<ClusterPanel token="cell-a" onClose={vi.fn()} onSelect={vi.fn()} />);
  await screen.findByText('Первая ячейка');
  await waitFor(() =>
    expect(screen.getByRole('button', { name: t('Показать ещё') }).hasAttribute('disabled')).toBe(
      false,
    ),
  );
  fireEvent.click(screen.getByRole('button', { name: t('Показать ещё') }));
  rerender(<ClusterPanel token="cell-b" onClose={vi.fn()} onSelect={vi.fn()} />);
  await screen.findByText('Вторая ячейка');
  expect(signal.aborted).toBe(true);
  await act(async () => finish({ items: [summary('late', 'Устаревший ответ')] }));
  expect(screen.queryByText('Устаревший ответ')).toBeNull();
  expect(screen.getByText('Вторая ячейка')).toBeTruthy();
});

it('keeps owner-qualified identities on subsequent cluster pages', async () => {
  mocks.api
    .mockResolvedValueOnce({ items: [summary('same', 'Первая запись')], next_cursor: 'next' })
    .mockResolvedValueOnce({
      items: [{ ...summary('same', 'Другая запись'), owner_id: 'other-owner' }],
      next_cursor: '',
    });
  const select = vi.fn();
  render(<ClusterPanel token="cell" onClose={vi.fn()} onSelect={select} />);
  await screen.findByText('Первая запись');
  fireEvent.click(await screen.findByRole('button', { name: t('Показать ещё') }));
  fireEvent.click(await screen.findByText('Другая запись'));
  expect(screen.getByText('Первая запись')).toBeTruthy();
  expect(select).toHaveBeenCalledWith({ id: 'same', owner_id: 'other-owner' });
});

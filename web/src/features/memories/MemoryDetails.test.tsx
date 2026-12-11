// @vitest-environment jsdom
import { cleanup, fireEvent, render, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { api, type Memory } from '../../api/client';
import { MemoryDetails } from './MemoryDetails';
import { memoryAuthor } from './attribution';

vi.mock('../../api/client', () => ({
  api: vi.fn(),
  errorMessage: () => 'Нет доступа к воспоминанию',
}));
const memory = {
  id: 'shared',
  owner_id: 'owner',
  owner_name: 'Марат',
  created_by: 'editor',
  creator_name: 'Аня',
  version: 1,
  media: [],
} as unknown as Memory;
const event = {
  id: 'event',
  actor_id: 'owner',
  actor_name: 'Марат',
  action: 'memory.updated',
  fields: ['body_markdown'],
  created_at: '2026-10-30T10:00:00Z',
};

function expand(container: HTMLElement) {
  const details = container.querySelector('details')!;
  details.open = true;
  fireEvent(details, new Event('toggle'));
}
beforeEach(() => vi.mocked(api).mockResolvedValue({ items: [event], next_cursor: '' }));
afterEach(() => {
  cleanup();
  vi.resetAllMocks();
});

describe('Memory attribution and activity', () => {
  it('distinguishes the author from the owner and loads history only when expanded', async () => {
    const view = render(<MemoryDetails memory={memory} />);
    expect(memoryAuthor(memory)).toBe('Аня');
    expect(api).not.toHaveBeenCalled();
    expect(view.getByText('Аня')).toBeTruthy();
    expect(view.getByText('Марат')).toBeTruthy();
    expand(view.container);
    await view.findByText('Изменено воспоминание');
    expect(view.getByText('Описание')).toBeTruthy();
    expect(api).toHaveBeenCalledWith('/memories/shared/activity?owner_id=owner', expect.anything());
  });

  it('does not invent authorship for an unknown or deleted account', () => {
    expect(memoryAuthor({ ...memory, created_by: null, creator_name: '' })).toBe('Автор не указан');
    expect(memoryAuthor({ ...memory, creator_name: '' })).toBe('Удалённый аккаунт');
  });

  it('retains the first page when a continuation fails and retries that page without duplicating items', async () => {
    vi.mocked(api)
      .mockResolvedValueOnce({ items: [event], next_cursor: 'next' })
      .mockRejectedValueOnce(new Error('revoked'))
      .mockResolvedValueOnce({
        items: [
          { ...event, id: 'second', action: 'memory.created', fields: [], actor_name: 'Аня' },
        ],
        next_cursor: '',
      });
    const view = render(<MemoryDetails memory={memory} />);
    expand(view.container);
    fireEvent.click(await view.findByRole('button', { name: 'Показать ещё' }));
    await view.findByRole('alert');
    fireEvent.click(view.getByRole('button', { name: 'Попробовать снова' }));
    await view.findByText('Создано воспоминание');
    await waitFor(() => expect(view.queryByRole('alert')).toBeNull());
    expect(view.container.querySelectorAll('li')).toHaveLength(2);
    expect(vi.mocked(api).mock.calls[2][0]).toBe(
      '/memories/shared/activity?cursor=next&owner_id=owner',
    );
  });
});

it('does not reuse history when the same memory ID belongs to another owner', async () => {
  vi.mocked(api)
    .mockResolvedValueOnce({ items: [event], next_cursor: 'old-page' })
    .mockResolvedValueOnce({
      items: [{ ...event, id: 'new-event', actor_name: 'Другой автор' }],
      next_cursor: '',
    });
  const view = render(<MemoryDetails memory={memory} />);
  expand(view.container);
  await view.findByRole('button', { name: 'Показать ещё' });
  view.rerender(<MemoryDetails memory={{ ...memory, owner_id: 'other-owner' }} />);
  await view.findByText('Другой автор');
  expect(vi.mocked(api).mock.lastCall?.[0]).toBe('/memories/shared/activity?owner_id=other-owner');
  expect(view.queryByRole('button', { name: 'Показать ещё' })).toBeNull();
  expect(view.container.querySelectorAll('li')).toHaveLength(1);
});

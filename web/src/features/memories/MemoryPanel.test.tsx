// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { ComponentProps } from 'react';
import { act, cleanup, fireEvent, render, waitFor } from '@testing-library/react';
import { MemoryPanel } from './MemoryPanel';
import { api, type Memory, type Session } from '../../api/client';

vi.mock('../../api/client', () => ({
  api: vi.fn(),
  errorMessage: () => 'Ошибка запроса',
}));
vi.mock('../media/MediaGallery', () => ({
  MediaGallery: ({
    memory,
    onChanged,
    onUploaded,
  }: {
    memory: Memory;
    onChanged: () => void | Promise<void>;
    onUploaded?: () => void | Promise<void>;
  }) => (
    <>
      <span aria-label="Gallery revision">{memory.version}</span>
      <button onClick={() => void (onUploaded ?? onChanged)()}>Complete upload</button>
      <button onClick={() => void onChanged()}>Complete media edit</button>
    </>
  ),
}));
vi.mock('./AudiencePreview', () => ({
  AudiencePreview: () => null,
  ProposedAudience: () => null,
}));

const session = { user: { id: 'owner' } } as Session;
const original: Memory = {
  id: 'memory',
  owner_id: 'owner',
  owner_name: 'Автор',
  category_id: 'private',
  title: 'Сеул',
  body_markdown: '',
  state: 'PUBLISHED',
  version: 1,
  tag_ids: [],
  collection_ids: [],
  media: [],
  created_at: '2026-09-22T09:00:00Z',
  updated_at: '2026-09-22T09:00:00Z',
  location: { lat: 37.56, lon: 126.98, source: 'MANUAL' },
  capture_time: {
    local: '2026-09-22T18:12:05',
    timezone: 'Asia/Seoul',
    timezone_status: 'KNOWN_ZONE',
    precision: 'INSTANT',
    source: 'EXIF',
  },
};
let stored: Memory;
function openPanel(onClose = vi.fn(), overrides: Partial<ComponentProps<typeof MemoryPanel>> = {}) {
  return render(
    <MemoryPanel
      target={{ id: 'memory', owner_id: 'owner' }}
      session={session}
      categories={[]}
      tags={[]}
      collections={[]}
      picked={null}
      picking={false}
      onDirty={() => {}}
      onPicking={() => {}}
      onClose={onClose}
      onSaved={() => {}}
      onFocus={() => {}}
      {...overrides}
    />,
  );
}
beforeEach(() => {
  stored = structuredClone(original);
  vi.stubGlobal(
    'ResizeObserver',
    class {
      observe() {}
      disconnect() {}
    },
  );
  vi.mocked(api).mockImplementation(async (path, options) => {
    const pathname = new URL(path, 'https://memoryplanet.test').pathname;
    if (pathname.endsWith('/unpublish')) {
      stored = { ...stored, state: 'DRAFT', version: stored.version + 1 };
    }
    if (pathname.endsWith('/publish')) {
      stored = { ...stored, state: 'PUBLISHED', version: stored.version + 1 };
    }
    if (options?.method === 'DELETE') {
      return {
        id: stored.id,
        operation_id: 'trash-operation',
        owner: 'memories',
        privacy_state: 'APPLIED_PENDING_JOURNAL',
        effective: true,
      } as never;
    }
    if (options?.method === 'PATCH') {
      stored = {
        ...stored,
        ...(options.body as Partial<Memory>),
        version: stored.version + 1,
      };
    }
    return stored as never;
  });
});
afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe('memory actions and local date preservation', () => {
  it('requires an explained confirmation before removing a memory from the map, then allows restoring it', async () => {
    const view = openPanel();
    await view.findByRole('button', { name: 'Редактировать' });
    fireEvent.click(view.getByRole('button', { name: 'Снять с публикации' }));
    expect(view.getByRole('group', { name: 'Снятие с публикации' }).textContent).toContain(
      'сохранятся в разделе «Черновики»',
    );
    expect(api).not.toHaveBeenCalledWith(
      '/memories/memory/unpublish?owner_id=owner',
      expect.anything(),
    );
    fireEvent.click(view.getByRole('button', { name: 'Отмена' }));
    expect(stored.state).toBe('PUBLISHED');
    fireEvent.click(view.getByRole('button', { name: 'Снять с публикации' }));
    fireEvent.click(view.getByRole('button', { name: 'В черновики' }));
    fireEvent.click(await view.findByRole('button', { name: 'Добавить на карту' }));
    await waitFor(() => expect(stored.state).toBe('PUBLISHED'));
    expect(stored.location).toEqual(original.location);
  });
  it.each(['PUBLISHED', 'DRAFT'] as const)(
    'moves a %s memory directly to trash only after confirmation',
    async (state) => {
      stored.state = state;
      const onClose = vi.fn();
      const view = openPanel(onClose);
      const trash = await view.findByRole('button', { name: 'Переместить в корзину' });
      expect(trash.closest('details')).toBeNull();
      fireEvent.click(trash);
      expect(view.getByRole('group', { name: 'Удаление воспоминания' }).textContent).toContain(
        'Восстановить его можно из корзины в течение 30 дней.',
      );
      expect(api).not.toHaveBeenCalledWith(
        '/memories/memory?owner_id=owner',
        expect.objectContaining({ method: 'DELETE' }),
      );
      fireEvent.click(view.getByRole('button', { name: 'Отмена' }));
      expect(stored.state).toBe(state);
      expect(onClose).not.toHaveBeenCalled();
      fireEvent.click(trash);
      fireEvent.click(view.getByRole('button', { name: 'В корзину' }));
      await waitFor(() => expect(onClose).toHaveBeenCalledOnce());
      expect(api).toHaveBeenCalledTimes(2);
      expect(api).toHaveBeenCalledWith('/memories/memory?owner_id=owner', {
        method: 'DELETE',
        version: { kind: 'memory', id: 'memory', value: 1 },
      });
      expect(api).not.toHaveBeenCalledWith(
        '/memories/memory/unpublish?owner_id=owner',
        expect.anything(),
      );
      expect(api).not.toHaveBeenCalledWith(
        '/memories/memory?owner_id=owner',
        expect.objectContaining({ method: 'PATCH' }),
      );
    },
  );
  it('explains the published location requirement before allowing an invalid edit', async () => {
    const view = openPanel();
    fireEvent.click(await view.findByRole('button', { name: 'Редактировать' }));
    expect(view.queryByRole('button', { name: 'Очистить координаты' })).toBeNull();
    expect(view.getByText(/Чтобы убрать координаты совсем/)).toBeTruthy();
    fireEvent.change(view.getByLabelText('Название'), { target: { value: 'Вечер в Сеуле' } });
    fireEvent.submit(view.container.querySelector('form')!);
    await waitFor(() => expect(stored.title).toBe('Вечер в Сеуле'));
    expect(stored.location).toEqual(original.location);
  });
  it('allows clearing coordinates in a draft without trashing the memory', async () => {
    stored.state = 'DRAFT';
    const view = openPanel();
    fireEvent.click(await view.findByRole('button', { name: 'Редактировать' }));
    fireEvent.click(view.getByRole('button', { name: 'Очистить координаты' }));
    fireEvent.submit(view.container.querySelector('form')!);
    await waitFor(() => expect(stored.location).toBeNull());
    expect(stored.state).toBe('DRAFT');
    expect(api).not.toHaveBeenCalledWith(
      '/memories/memory?owner_id=owner',
      expect.objectContaining({ method: 'DELETE' }),
    );
  });
  it('saves a text edit against the newer attachment-only version', async () => {
    const view = openPanel();
    fireEvent.click(await view.findByRole('button', { name: 'Редактировать' }));
    fireEvent.change(view.getByLabelText('Название'), { target: { value: 'My pending edit' } });
    stored = { ...stored, version: 3 };
    fireEvent.submit(view.container.querySelector('form')!);
    await waitFor(() => expect(stored.title).toBe('My pending edit'));
    expect(api).toHaveBeenCalledWith(
      '/memories/memory?owner_id=owner',
      expect.objectContaining({
        method: 'PATCH',
        version: { kind: 'memory', id: 'memory', value: 3 },
      }),
    );
  });
  it('keeps the unsaved form when another editor changed the text', async () => {
    const view = openPanel();
    fireEvent.click(await view.findByRole('button', { name: 'Редактировать' }));
    fireEvent.change(view.getByLabelText('Название'), { target: { value: 'My pending edit' } });
    stored = { ...stored, title: 'Changed elsewhere', version: 3 };
    fireEvent.submit(view.container.querySelector('form')!);
    await view.findByRole('alert');
    expect((view.getByLabelText('Название') as HTMLInputElement).value).toBe('My pending edit');
    expect(api).not.toHaveBeenCalledWith(
      '/memories/memory?owner_id=owner',
      expect.objectContaining({ method: 'PATCH' }),
    );
    expect(stored.title).toBe('Changed elsewhere');
  });
  it('preserves the original local date, source, precision and timezone on an unrelated edit', async () => {
    const view = openPanel();
    fireEvent.click(await view.findByRole('button', { name: 'Редактировать' }));
    fireEvent.change(view.getByLabelText('Название'), {
      target: { value: 'Вечер в Сеуле' },
    });
    fireEvent.submit(view.container.querySelector('form')!);
    await waitFor(() => expect(stored.title).toBe('Вечер в Сеуле'));
    expect(stored.capture_time).toEqual(original.capture_time);
  });
  it('edits the calendar day without shifting local time or losing a known timezone', async () => {
    const view = openPanel();
    fireEvent.click(await view.findByRole('button', { name: 'Редактировать' }));
    expect(view.getByLabelText('День воспоминания').closest('details')).toBeNull();
    const field = view.getByLabelText('День воспоминания') as HTMLInputElement;
    expect(field.value).toBe('22.09.2026');
    fireEvent.change(field, { target: { value: '23092026' } });
    fireEvent.submit(view.container.querySelector('form')!);
    await waitFor(() => expect(stored.capture_time?.local).toBe('2026-09-23T18:12:05'));
    expect(stored.capture_time).toEqual({
      local: '2026-09-23T18:12:05',
      timezone: 'Asia/Seoul',
      timezone_status: 'KNOWN_ZONE',
      precision: 'DAY',
      source: 'MANUAL',
    });
  });
  it('does not expose editing or lifecycle controls on a friend’s memory', async () => {
    stored.owner_id = 'friend';
    const view = openPanel();
    await view.findByRole('heading', { name: 'Сеул' });
    expect(view.queryByRole('button', { name: 'Редактировать' })).toBeNull();
    expect(view.queryByRole('button', { name: 'Переместить в корзину' })).toBeNull();
    expect(view.queryByRole('button', { name: 'Снять с публикации' })).toBeNull();
  });
  it('keeps one explicit Edit in the toolbar and focuses the editor when it is activated', async () => {
    const view = openPanel();
    const edit = await view.findByRole('button', { name: 'Редактировать' });
    expect(edit.closest('.memory-toolbar')).not.toBeNull();
    expect(view.getAllByRole('button', { name: 'Редактировать' })).toHaveLength(1);
    fireEvent.click(edit);
    expect(document.activeElement).toBe(view.getByLabelText('Название'));
    expect(view.queryByRole('button', { name: 'Редактировать' })).toBeNull();
    fireEvent.click(view.getByRole('button', { name: 'Отмена' }));
    expect(view.getAllByRole('button', { name: 'Редактировать' })).toHaveLength(1);
  });
  it('does not describe a normal journalled edit as a visibility-settings change or restore an obsolete status', async () => {
    const polls: (() => void)[] = [];
    const timers: Pick<Window, 'setTimeout' | 'clearTimeout'> = window;
    const originalTimeout = timers.setTimeout.bind(timers);
    const originalClearTimeout = timers.clearTimeout.bind(timers);
    vi.spyOn(timers, 'setTimeout').mockImplementation((callback, delay, ...args) => {
      if (delay !== 2000) {
        return originalTimeout(callback, delay, ...args);
      }
      polls.push(callback as () => void);
      return -polls.length;
    });
    vi.spyOn(timers, 'clearTimeout').mockImplementation((id) => {
      if (id === undefined || id >= 0) {
        originalClearTimeout(id);
      }
    });
    let operation = 0;
    let resolveOld!: (value: unknown) => void;
    const oldPoll = new Promise((resolve) => {
      resolveOld = resolve;
    });
    vi.mocked(api).mockImplementation(async (path, options) => {
      if (path === '/operations/op1?owner=memories') {
        return oldPoll as never;
      }
      if (path === '/operations/op2?owner=memories') {
        return {
          operation_id: 'op2',
          owner: 'memories',
          privacy_state: 'DURABLE',
          effective: true,
        } as never;
      }
      if (options?.method === 'PATCH') {
        stored = {
          ...stored,
          ...(options.body as Partial<Memory>),
          version: stored.version + 1,
        };
        return {
          id: stored.id,
          operation_id: 'op' + ++operation,
          owner: 'memories',
          privacy_state: 'APPLIED_PENDING_JOURNAL',
          effective: true,
        } as never;
      }
      return stored as never;
    });
    const view = openPanel();
    fireEvent.click(await view.findByRole('button', { name: 'Редактировать' }));
    fireEvent.change(view.getByLabelText('Название'), {
      target: { value: 'Первая правка' },
    });
    fireEvent.submit(view.container.querySelector('form')!);
    expect((await view.findByRole('status')).textContent).toBe(
      'Изменения уже действуют. Завершаем сохранение…',
    );
    // Rendering the status can precede React's passive polling effect.
    await waitFor(() => expect(polls).toHaveLength(1));
    await act(async () => polls[0]());
    fireEvent.click(view.getByRole('button', { name: 'Редактировать' }));
    expect(view.queryByRole('status')).toBeNull();
    fireEvent.change(view.getByLabelText('Название'), {
      target: { value: 'Вторая правка' },
    });
    fireEvent.submit(view.container.querySelector('form')!);
    await view.findByRole('status');
    await waitFor(() => expect(polls).toHaveLength(2));
    await act(async () =>
      resolveOld({
        operation_id: 'op1',
        owner: 'memories',
        privacy_state: 'DURABLE',
        effective: true,
      }),
    );
    expect(view.getByRole('status').textContent).toBe(
      'Изменения уже действуют. Завершаем сохранение…',
    );
    await act(async () => polls.at(-1)!());
    await waitFor(() => expect(view.queryByRole('status')).toBeNull());
    expect(view.queryByText('Настройки видимости сохранены.')).toBeNull();
  });
});

describe('shared memory storage routing', () => {
  it('creates, reads and publishes a new memory at the album owner, not the editor', async () => {
    const dispatch = vi.mocked(api).getMockImplementation()!;
    vi.mocked(api).mockImplementation(async (path, options) => {
      if (
        options?.method === 'POST' &&
        new URL(path, 'https://memoryplanet.test').pathname === '/memories'
      ) {
        expect(path).toBe('/memories?owner_id=album-owner');
        expect(options.body).toEqual(
          expect.objectContaining({ collection_ids: ['shared'], tag_ids: [] }),
        );
        expect(options.body).not.toHaveProperty('category_id');
        stored = {
          ...original,
          owner_id: 'album-owner',
          created_by: 'editor',
          can_edit: true,
          state: 'DRAFT',
          collection_ids: ['shared'],
        };
      }
      return dispatch(path, options);
    });
    const saved = vi.fn();
    const view = openPanel(vi.fn(), {
      target: 'new',
      session: { user: { id: 'editor' } } as Session,
      collections: [
        {
          id: 'shared',
          owner_id: 'album-owner',
          name: 'Общий',
          can_edit: true,
          description: '',
          version: 1,
          is_private_system: false,
          group_ids: [],
          memory_count: 0,
        },
      ],
      initialCollection: 'shared',
      picked: original.location,
      onSaved: saved,
    });
    fireEvent.change(view.getByLabelText('Название'), { target: { value: 'Общая прогулка' } });
    fireEvent.submit(view.container.querySelector('form')!);
    await waitFor(() =>
      expect(saved).toHaveBeenCalledWith(
        expect.objectContaining({ owner_id: 'album-owner', state: 'PUBLISHED' }),
      ),
    );
    const requests = vi.mocked(api).mock.calls.filter(([path]) => path.startsWith('/memories'));
    expect(requests.length).toBeGreaterThanOrEqual(4);
    for (const [path] of requests) {
      expect(new URL(path, 'https://memoryplanet.test').searchParams.getAll('owner_id')).toEqual([
        'album-owner',
      ]);
    }
  });

  it('retains the shared owner for a contributor edit and the attachment version check', async () => {
    stored = { ...original, owner_id: 'album-owner', created_by: 'editor', can_edit: true };
    const view = openPanel(vi.fn(), {
      target: { id: stored.id, owner_id: stored.owner_id },
      session: { user: { id: 'editor' } } as Session,
    });
    fireEvent.click(await view.findByRole('button', { name: 'Редактировать' }));
    fireEvent.change(view.getByLabelText('Название'), { target: { value: 'Совместная правка' } });
    stored = { ...stored, version: 3 };
    fireEvent.submit(view.container.querySelector('form')!);
    await waitFor(() => expect(stored.title).toBe('Совместная правка'));
    expect(api).toHaveBeenCalledWith(
      '/memories/memory?owner_id=album-owner',
      expect.objectContaining({
        method: 'PATCH',
        version: { kind: 'memory', id: 'memory', value: 3 },
      }),
    );
    for (const [path] of vi.mocked(api).mock.calls) {
      expect(new URL(path, 'https://memoryplanet.test').searchParams.get('owner_id')).toBe(
        'album-owner',
      );
    }
  });
});

it('refreshes the card after uploading without a second library invalidation', async () => {
  const saved = vi.fn();
  const view = openPanel(vi.fn(), { onSaved: saved });
  await view.findByRole('button', { name: 'Редактировать' });
  stored = { ...stored, version: 3 };
  fireEvent.click(view.getByRole('button', { name: 'Complete upload' }));
  await waitFor(() => expect(view.getByLabelText('Gallery revision').textContent).toBe('3'));
  expect(saved).not.toHaveBeenCalled();
  stored = { ...stored, version: 4 };
  fireEvent.click(view.getByRole('button', { name: 'Complete media edit' }));
  await waitFor(() => expect(view.getByLabelText('Gallery revision').textContent).toBe('4'));
  expect(saved).toHaveBeenCalledOnce();
});

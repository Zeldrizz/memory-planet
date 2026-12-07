// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, waitFor } from '@testing-library/react';
import type { Session } from '../../api/client';
import { SettingsDialog } from './SettingsDialog';

const mocks = vi.hoisted(() => ({ api: vi.fn(), directory: vi.fn() }));
vi.mock('../../api/client', async (original) => ({
  ...(await original<object>()),
  api: mocks.api,
  directory: mocks.directory,
}));
const user = {
  id: 'owner',
  handle: 'owner',
  display_name: 'Original',
  email: 'owner@example.test',
  display_timezone: 'UTC',
  locale: 'ru',
  avatar: 'planet-sage',
  version: 1,
};
const session = { user, csrf_token: 'test' } as Session;
function pending<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}
function setup(initialTab: 'profile' | 'tags' | 'collections' | 'access-categories' = 'profile') {
  const props = {
    session,
    onSession: vi.fn(),
    onClose: vi.fn(),
    onChanged: vi.fn(),
    onSignedOut: vi.fn(),
    onLogout: vi.fn(),
    onDirty: vi.fn(),
    initialTab,
  };
  return { ...render(<SettingsDialog {...props} />), props };
}
function unload() {
  const event = new Event('beforeunload', { cancelable: true });
  window.dispatchEvent(event);
  return event.defaultPrevented;
}
beforeEach(() => {
  Element.prototype.scrollTo = vi.fn();
  Element.prototype.scrollIntoView = vi.fn();
  vi.spyOn(window, 'confirm').mockReturnValue(true);
  mocks.api.mockImplementation(async (path: string) =>
    path === '/me/sessions'
      ? { items: [{ id: 'second', current: false, last_seen_at: '2026-09-22T00:00:00Z' }] }
      : undefined,
  );
  mocks.directory.mockResolvedValue({ items: [] });
});
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  mocks.api.mockReset();
  mocks.directory.mockReset();
});
describe('settings unsaved changes', () => {
  it('keeps a form dirty when another session is revoked', async () => {
    const view = setup();
    await view.findByRole('button', { name: 'Завершить' });
    fireEvent.change(view.getByLabelText('Ваше имя'), { target: { value: 'Unsaved name' } });
    fireEvent.click(view.getByRole('button', { name: 'Завершить' }));
    await view.findByRole('status');
    expect(view.props.onDirty).toHaveBeenLastCalledWith(true);
    expect(unload()).toBe(true);
    expect((view.getByLabelText('Ваше имя') as HTMLInputElement).value).toBe('Unsaved name');
  });
  it('does not discard changes when selecting the current section', () => {
    const view = setup();
    fireEvent.change(view.getByLabelText('Ваше имя'), { target: { value: 'Unsaved' } });
    fireEvent.click(view.getByRole('button', { name: 'Личные данные' }));
    expect(window.confirm).not.toHaveBeenCalled();
    expect(view.props.onDirty).toHaveBeenLastCalledWith(true);
    expect(unload()).toBe(true);
  });
  it('preserves edits typed while an earlier save is pending', async () => {
    const request = pending<unknown>();
    mocks.api.mockImplementation((path: string) =>
      path === '/me' ? request.promise : Promise.resolve({ items: [] }),
    );
    const view = setup();
    fireEvent.change(view.getByLabelText('Ваше имя'), { target: { value: 'Submitted' } });
    fireEvent.click(view.getByRole('button', { name: 'Сохранить профиль' }));
    fireEvent.change(view.getByLabelText('Ваше имя'), { target: { value: 'New unsaved edit' } });
    await act(async () => {
      request.resolve({ ...user, display_name: 'Submitted', version: 2 });
      await request.promise;
    });
    expect(view.props.onSession).toHaveBeenCalled();
    expect(view.props.onDirty).toHaveBeenLastCalledWith(true);
    expect(unload()).toBe(true);
    expect((view.getByLabelText('Ваше имя') as HTMLInputElement).value).toBe('New unsaved edit');
  });
  it('does not apply old section status or clear new section edits', async () => {
    const request = pending<unknown>();
    mocks.api.mockImplementation((path: string) =>
      path === '/me' ? request.promise : Promise.resolve({ items: [] }),
    );
    const view = setup();
    fireEvent.change(view.getByLabelText('Ваше имя'), { target: { value: 'Submitted' } });
    fireEvent.click(view.getByRole('button', { name: 'Сохранить профиль' }));
    fireEvent.click(view.getByRole('button', { name: 'Теги' }));
    fireEvent.change(view.getByLabelText('Название'), { target: { value: 'New unsaved tag' } });
    expect((view.getByRole('button', { name: 'Создать' }) as HTMLButtonElement).disabled).toBe(
      false,
    );
    await act(async () => {
      request.resolve({ ...user, display_name: 'Submitted', version: 2 });
      await request.promise;
    });
    expect(view.props.onSession).toHaveBeenCalled();
    expect(view.props.onChanged).toHaveBeenCalled();
    expect(view.queryByRole('status')).toBeNull();
    expect(view.props.onDirty).toHaveBeenLastCalledWith(true);
    expect(unload()).toBe(true);
  });
  it('clears only the submitted form after a successful save', async () => {
    mocks.api.mockImplementation(async (path: string) =>
      path === '/me' ? { ...user, version: 2 } : { items: [] },
    );
    const view = setup();
    fireEvent.change(view.getByLabelText('Ваше имя'), { target: { value: 'Saved name' } });
    fireEvent.click(view.getByText('Изменить пароль', { exact: true }));
    fireEvent.change(view.getByLabelText('Новый пароль'), {
      target: { value: 'Unsaved password 123' },
    });
    fireEvent.click(view.getByRole('button', { name: 'Сохранить профиль' }));
    await view.findByRole('status');
    expect(unload()).toBe(true);
  });
  it('preserves text entered after album creation while its directory is still loading', async () => {
    const album = { id: 'album', name: 'Summer', description: '', group_ids: [], version: 1 };
    const refresh = pending<{ items: (typeof album)[] }>();
    let reads = 0;
    mocks.directory.mockImplementation((path: string) =>
      path !== '/collections'
        ? Promise.resolve({ items: [] })
        : ++reads === 1
          ? Promise.resolve({ items: [] })
          : refresh.promise,
    );
    mocks.api.mockResolvedValue(album);
    const view = setup('collections');
    fireEvent.change(view.getByLabelText('Название'), { target: { value: 'Summer' } });
    fireEvent.click(view.getByRole('button', { name: 'Создать' }));
    await view.findByRole('status');
    fireEvent.change(view.getByLabelText('Название'), { target: { value: 'Summer — favourites' } });
    await act(async () => {
      refresh.resolve({ items: [album] });
      await refresh.promise;
    });
    expect((view.getByLabelText('Название') as HTMLInputElement).value).toBe('Summer — favourites');
    expect(view.props.onDirty).toHaveBeenLastCalledWith(true);
    expect(unload()).toBe(true);
    expect(view.getByRole('button', { name: 'Сохранить изменения' })).toBeTruthy();
  });
  it('adopts the created album identity without losing edits made during POST, then updates that album', async () => {
    const album = {
      id: 'album',
      name: 'Summer',
      description: 'Original description',
      group_ids: [],
      version: 1,
    };
    let saved: typeof album | null = null;
    const request = pending<typeof album>();
    mocks.directory.mockImplementation(async (path: string) => ({
      items: path === '/collections' && saved ? [saved] : [],
    }));
    mocks.api.mockImplementation(
      (
        _path: string,
        options: { method: string; body: { title: string; description: string } },
      ) => {
        if (options.method === 'POST') {
          return request.promise;
        }
        saved = {
          ...album,
          name: options.body.title,
          description: options.body.description,
          version: 2,
        };
        return Promise.resolve(saved);
      },
    );
    const view = setup('collections');
    const name = view.getByLabelText('Название') as HTMLInputElement;
    const description = view.getByLabelText('Описание') as HTMLTextAreaElement;
    fireEvent.change(name, { target: { value: album.name } });
    fireEvent.change(description, { target: { value: album.description } });
    fireEvent.click(view.getByRole('button', { name: 'Создать' }));
    fireEvent.change(name, { target: { value: 'Summer — favourites' } });
    fireEvent.change(description, { target: { value: 'New unsaved description' } });
    await act(async () => {
      saved = album;
      request.resolve(album);
      await request.promise;
    });
    expect(view.getByLabelText('Название')).toBe(name);
    expect(view.getByLabelText('Описание')).toBe(description);
    expect(name.value).toBe('Summer — favourites');
    expect(description.value).toBe('New unsaved description');
    expect(unload()).toBe(true);
    fireEvent.click(view.getByRole('button', { name: 'Сохранить изменения' }));
    await waitFor(() =>
      expect(mocks.api).toHaveBeenCalledWith(
        '/collections/album',
        expect.objectContaining({
          method: 'PATCH',
          body: {
            title: 'Summer — favourites',
            description: 'New unsaved description',
            share_with_friends: false,
            collaborative: false,
            members: [],
            category_id: '',
          },
          version: { kind: 'collection', id: 'album', value: 1 },
        }),
      ),
    );
    await waitFor(() => expect(unload()).toBe(false));
    expect(mocks.api.mock.calls.filter(([, options]) => options.method === 'POST')).toHaveLength(1);
    fireEvent.click(view.getByRole('button', { name: '+ Создать' }));
    expect((view.getByLabelText('Название') as HTMLInputElement).value).toBe('');
    expect((view.getByLabelText('Описание') as HTMLTextAreaElement).value).toBe('');
    fireEvent.click(view.getByRole('button', { name: 'Summer — favourites' }));
    expect((view.getByLabelText('Название') as HTMLInputElement).value).toBe('Summer — favourites');
    expect((view.getByLabelText('Описание') as HTMLTextAreaElement).value).toBe(
      'New unsaved description',
    );
  });
  it('does not select a late created album after leaving its section', async () => {
    const request = pending<unknown>();
    mocks.api.mockImplementation(() => request.promise);
    const view = setup('collections');
    fireEvent.change(view.getByLabelText('Название'), { target: { value: 'Pending album' } });
    fireEvent.click(view.getByRole('button', { name: 'Создать' }));
    fireEvent.click(view.getByRole('button', { name: 'Теги' }));
    fireEvent.change(view.getByLabelText('Название'), { target: { value: 'New unsaved tag' } });
    await act(async () => {
      request.resolve({ id: 'album', name: 'Pending album', version: 1 });
      await request.promise;
    });
    expect((view.getByLabelText('Название') as HTMLInputElement).value).toBe('New unsaved tag');
    expect(view.queryByRole('status')).toBeNull();
    expect(view.queryByRole('button', { name: 'Pending album' })).toBeNull();
    expect(view.props.onChanged).toHaveBeenCalled();
    expect(unload()).toBe(true);
  });
  it('does not return to a created album after selecting another album', async () => {
    const request = pending<unknown>();
    const other = { id: 'other', name: 'Existing album', description: 'Existing text', version: 1 };
    mocks.directory.mockImplementation(async (path: string) => ({
      items: path === '/collections' ? [other] : [],
    }));
    mocks.api.mockImplementation(() => request.promise);
    const view = setup('collections');
    await view.findByRole('button', { name: 'Existing album' });
    fireEvent.change(view.getByLabelText('Название'), { target: { value: 'Pending album' } });
    fireEvent.click(view.getByRole('button', { name: 'Создать' }));
    fireEvent.click(view.getByRole('button', { name: 'Existing album' }));
    fireEvent.change(view.getByLabelText('Описание'), {
      target: { value: 'Unsaved text on existing album' },
    });
    await act(async () => {
      request.resolve({ id: 'album', name: 'Pending album', version: 1 });
      await request.promise;
    });
    expect((view.getByLabelText('Название') as HTMLInputElement).value).toBe('Existing album');
    expect((view.getByLabelText('Описание') as HTMLTextAreaElement).value).toBe(
      'Unsaved text on existing album',
    );
    expect(view.queryByRole('status')).toBeNull();
    expect(unload()).toBe(true);
  });
  it('keeps pending audience choices when category details are saved', async () => {
    const category = { id: 'cat', name: 'Trips', description: '', group_ids: [], version: 1 };
    const group = { id: 'group', name: 'Family' };
    mocks.directory.mockImplementation(async (path: string) => ({
      items:
        path === '/access-categories' ? [category] : path === '/audience-groups' ? [group] : [],
    }));
    mocks.api.mockImplementation(async () => ({ ...category, name: 'Updated', version: 2 }));
    const view = setup('access-categories');
    fireEvent.click(await view.findByRole('button', { name: 'Trips' }));
    await waitFor(() =>
      expect((view.getByLabelText('Название') as HTMLInputElement).value).toBe('Trips'),
    );
    fireEvent.click(view.getByRole('checkbox', { name: 'Family' }));
    fireEvent.change(view.getByLabelText('Название'), { target: { value: 'Updated' } });
    fireEvent.click(view.getByRole('button', { name: 'Сохранить изменения' }));
    await view.findByRole('status');
    await waitFor(() =>
      expect((view.getByRole('checkbox', { name: 'Family' }) as HTMLInputElement).checked).toBe(
        true,
      ),
    );
    expect(unload()).toBe(true);
  });
});

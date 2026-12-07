// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it } from 'vitest';
import type { LibraryNode } from '../../api/client';
import type { Friend } from './settingsTypes';
import { AlbumSharing } from './AlbumSharing';

afterEach(cleanup);
const friends = [
  { user_id: 'friend-a', display_name: 'Аня', handle: 'anya' },
  { user_id: 'friend-b', display_name: 'Борис', handle: 'boris' },
] as Friend[];
const formMembers = (container: HTMLElement) =>
  JSON.parse(String(new FormData(container.querySelector('form')!).get('members')));

describe('Per-person album sharing', () => {
  it('starts private and grants view-only access until an editor is explicitly selected', () => {
    const view = render(
      <form>
        <AlbumSharing friends={friends} />
      </form>,
    );
    expect(formMembers(view.container)).toEqual([]);
    fireEvent.click(screen.getByRole('radio', { name: 'Выбранные друзья' }));
    fireEvent.click(screen.getByLabelText('Доступ для Аня'));
    expect(formMembers(view.container)).toEqual([{ user_id: 'friend-a', role: 'viewer' }]);
    fireEvent.change(screen.getByLabelText('Права для Аня'), { target: { value: 'editor' } });
    expect(formMembers(view.container)).toEqual([{ user_id: 'friend-a', role: 'editor' }]);
    expect((screen.getByLabelText('Доступ для Борис') as HTMLInputElement).checked).toBe(false);
    fireEvent.click(screen.getByRole('radio', { name: 'Только мне' }));
    expect(formMembers(view.container)).toEqual([]);
  });

  it('preserves other selections while searching and removes a grant when unchecked', () => {
    const album = { members: [{ user_id: 'friend-a', role: 'editor' }] } as LibraryNode;
    const view = render(
      <form>
        <AlbumSharing album={album} friends={friends} />
      </form>,
    );
    expect((screen.getByLabelText('Права для Аня') as HTMLSelectElement).value).toBe('editor');
    fireEvent.change(screen.getByLabelText('Найти друга'), { target: { value: 'Борис' } });
    expect(formMembers(view.container)).toEqual(album.members);
    fireEvent.click(screen.getByLabelText('Доступ для Борис'));
    expect(formMembers(view.container)).toHaveLength(2);
    fireEvent.click(screen.getByLabelText('Доступ для Борис'));
    expect(formMembers(view.container)).toEqual(album.members);
  });

  it('converts a legacy audience after the asynchronous friend directory arrives', () => {
    const album = { share_with_friends: true, collaborative: false } as LibraryNode;
    const view = render(
      <form>
        <AlbumSharing album={album} friends={[]} />
      </form>,
    );
    view.rerender(
      <form>
        <AlbumSharing album={album} friends={friends} />
      </form>,
    );
    expect(formMembers(view.container)).toEqual(
      friends.map((friend) => ({ user_id: friend.user_id, role: 'viewer' })),
    );
  });
});

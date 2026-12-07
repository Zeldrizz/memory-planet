// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render } from '@testing-library/react';
import { AlbumFilter, albumChoices } from './AlbumFilter';
import type { useMemories } from './useMemories';

type Library = ReturnType<typeof useMemories>;
const base = {
  userID: 'me',
  owner: 'all',
  extra: { author: '', collection: '' },
  collections: [
    { id: 'empty', name: 'Empty album' },
    { id: 'mine', name: 'My album' },
    { id: 'shared', name: 'Shared album', owner_id: 'friend', can_edit: true },
  ],
  facets: {
    authors: [{ id: 'friend', name: 'Friend' }],
    collections: [
      { id: 'mine', name: 'My album', owner_id: 'me' },
      { id: 'theirs', name: 'Trip', owner_id: 'friend' },
      { id: 'other', name: 'Elsewhere', owner_id: 'other' },
    ],
  },
} as Library;
afterEach(cleanup);
describe('album navigation', () => {
  it('includes empty owned albums and removes duplicates', () => {
    expect(
      albumChoices(base)
        .map((item) => item.id)
        .sort(),
    ).toEqual(['empty', 'mine', 'shared']);
  });
  it('restricts choices to a selected friend and never mixes in my albums', () => {
    expect(
      albumChoices({ ...base, owner: 'friends', extra: { ...base.extra, author: 'friend' } }).map(
        (item) => item.id,
      ),
    ).toEqual(['shared', 'theirs']);
    expect(
      albumChoices({ ...base, owner: 'me' })
        .map((item) => item.id)
        .sort(),
    ).toEqual(['empty', 'mine', 'shared']);
  });
  it('shows album choice without opening advanced filters and preserves the other filters', () => {
    const setExtra = vi.fn();
    const view = render(<AlbumFilter memories={{ ...base, setExtra }} />);
    fireEvent.change(view.getByRole('combobox', { name: 'Альбом' }), { target: { value: 'mine' } });
    const update = setExtra.mock.calls[0][0];
    expect(update({ ...base.extra, tag: 'tag', author: 'friend' })).toMatchObject({
      collection: 'mine',
      tag: 'tag',
      author: 'friend',
    });
  });
});

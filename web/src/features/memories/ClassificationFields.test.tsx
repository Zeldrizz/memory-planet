// @vitest-environment jsdom
import { afterEach, expect, test, vi } from 'vitest';
import { cleanup, fireEvent, render, waitFor } from '@testing-library/react';
import { api, type LibraryNode } from '../../api/client';
import { ClassificationFields } from './ClassificationFields';
vi.mock('../../api/client', async (original) => ({
  ...(await original<typeof import('../../api/client')>()),
  api: vi.fn(),
}));
afterEach(() => {
  cleanup();
  vi.resetAllMocks();
});
const nodes = [
  { id: 'summer', name: 'Лето', owner_id: 'owner' },
  { id: 'shared', name: 'Вместе', owner_id: 'friend', owner_name: 'Друг' },
] as LibraryNode[];
function open(selected: string[] = []) {
  const change = vi.fn();
  const pending = vi.fn();
  const view = render(
    <ClassificationFields
      kind="collections"
      viewerID="owner"
      nodes={nodes}
      selected={selected}
      onChange={change}
      onPending={pending}
    />,
  );
  return { ...view, change, pending };
}
test('selects an existing shared album without creating a new album or showing a large input', () => {
  const view = open();
  expect(view.queryByPlaceholderText('Название нового альбома')).toBeNull();
  fireEvent.change(view.getByLabelText('Добавить в альбом'), { target: { value: 'shared' } });
  expect(view.change).toHaveBeenCalledWith(['shared']);
  expect(view.getByText('Вместе · Друг')).toBeTruthy();
  expect(api).not.toHaveBeenCalled();
});
test('creates an album explicitly, selects it and closes the creation field', async () => {
  vi.mocked(api).mockResolvedValue({ id: 'new', name: 'Зима' });
  const view = open(['summer']);
  fireEvent.click(view.getByRole('button', { name: 'Создать альбом' }));
  fireEvent.change(view.getByLabelText('Название альбома'), { target: { value: 'Зима' } });
  fireEvent.click(view.getByRole('button', { name: 'Создать альбом' }));
  await waitFor(() => expect(view.change).toHaveBeenCalledWith(['summer', 'new']));
  expect(view.queryByPlaceholderText('Название нового альбома')).toBeNull();
  expect(view.pending.mock.calls.map(([value]) => value)).toEqual([true, false]);
});
test('does not create a duplicate and keeps the existing selection', async () => {
  const view = open();
  fireEvent.click(view.getByRole('button', { name: 'Создать альбом' }));
  fireEvent.change(view.getByLabelText('Название альбома'), { target: { value: 'лето' } });
  fireEvent.click(view.getByRole('button', { name: 'Создать альбом' }));
  await waitFor(() => expect(view.change).toHaveBeenCalledWith(['summer']));
  expect(api).not.toHaveBeenCalled();
});

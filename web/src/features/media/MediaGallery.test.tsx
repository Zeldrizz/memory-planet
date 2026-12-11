// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { beforeEach, afterEach, describe, expect, it, vi } from 'vitest';
import { api, type Memory } from '../../api/client';
import { MediaGallery } from './MediaGallery';

beforeEach(() =>
  vi.stubGlobal(
    'ResizeObserver',
    class {
      observe() {}
      disconnect() {}
    },
  ),
);
afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  vi.clearAllMocks();
});

vi.mock('../../api/client', async (original) => ({
  ...(await original<object>()),
  api: vi.fn(),
}));

vi.mock('./UploadQueue', () => ({
  UploadQueue: ({ onChanged }: { onChanged: () => void | Promise<void> }) => (
    <div>
      Upload controls<button onClick={() => void onChanged()}>Complete upload</button>
    </div>
  ),
}));
vi.mock('./MediaStorage', () => ({ MediaStorage: () => <div>Storage controls</div> }));

const memory = {
  id: 'memory',
  owner_id: 'owner',
  media: [
    {
      id: 'photo',
      kind: 'IMAGE',
      state: 'READY',
      caption: '',
      display_name: 'IMG_4356.JPG',
      version: 1,
      original_available: true,
      variants: [{ id: 'display', role: 'DISPLAY', width: 400, height: 300 }],
    },
    {
      id: 'video',
      kind: 'VIDEO',
      state: 'READY',
      caption: 'Вечер у моря',
      display_name: 'VID_4234.MP4',
      version: 1,
      original_available: true,
      variants: [
        { id: 'playback', role: 'PLAYBACK' },
        { id: 'poster', role: 'POSTER' },
      ],
    },
  ],
} as Memory;

describe('MediaGallery viewing and management', () => {
  it('shows media and captions without file names or management controls, including the lightbox', () => {
    render(<MediaGallery memory={memory} userID="owner" onChanged={vi.fn()} />);
    expect(screen.getByText('Вечер у моря')).toBeTruthy();
    expect(document.body.textContent).not.toContain('IMG_4356');
    expect(document.body.textContent).not.toContain('VID_4234');
    expect(screen.queryByText('Storage controls')).toBeNull();
    expect(screen.queryByText('Upload controls')).toBeNull();
    expect(screen.queryByText('Подпись')).toBeNull();
    fireEvent.click(screen.getByAltText('Фотография'));
    expect(screen.getByRole('dialog', { name: 'Просмотр фотографии' })).toBeTruthy();
    expect(document.body.textContent).not.toContain('IMG_4356');
    fireEvent.click(screen.getByRole('button', { name: 'Закрыть фотографию' }));
  });

  it('reveals file operations only after choosing management and hides them on completion', async () => {
    render(<MediaGallery memory={memory} userID="owner" onChanged={vi.fn()} />);
    fireEvent.click(screen.getByRole('button', { name: 'Изменить материалы' }));
    expect(screen.getByText('Upload controls')).toBeTruthy();
    expect(
      screen
        .getByText('Upload controls')
        .compareDocumentPosition(document.querySelector('.media-grid')!) &
        Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Изменить подпись IMG_4356.JPG' })).toBeTruthy();
    fireEvent.click(screen.getByRole('button', { name: 'Изменить подпись IMG_4356.JPG' }));
    expect(screen.getByRole('textbox', { name: 'Подпись' })).toBeTruthy();
    expect(screen.queryByRole('textbox', { name: 'Название файла' })).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'Готово' }));
    await waitFor(() => expect(screen.queryByText('Upload controls')).toBeNull());
    expect(screen.queryByRole('textbox', { name: 'Подпись' })).toBeNull();
    expect(screen.queryByText('Storage controls')).toBeNull();
  });

  it('keeps the upload queue mounted while the first file is being added', () => {
    const view = render(
      <MediaGallery memory={{ ...memory, media: [] }} userID="owner" onChanged={vi.fn()} />,
    );
    expect(screen.getByText('Upload controls')).toBeTruthy();
    view.rerender(<MediaGallery memory={memory} userID="owner" onChanged={vi.fn()} />);
    expect(screen.getByText('Upload controls')).toBeTruthy();
    fireEvent.click(screen.getByRole('button', { name: 'Готово' }));
    expect(screen.queryByText('Upload controls')).toBeNull();
  });

  it('keeps the viewer read-only for other users and resets management for another memory', () => {
    const view = render(<MediaGallery memory={memory} userID="viewer" onChanged={vi.fn()} />);
    expect(screen.queryByRole('button', { name: 'Изменить материалы' })).toBeNull();
    view.rerender(<MediaGallery memory={memory} userID="owner" onChanged={vi.fn()} />);
    fireEvent.click(screen.getByRole('button', { name: 'Изменить материалы' }));
    view.rerender(
      <MediaGallery memory={{ ...memory, id: 'another' }} userID="owner" onChanged={vi.fn()} />,
    );
    expect(screen.queryByText('Upload controls')).toBeNull();
    expect(
      screen.getByRole('button', { name: 'Изменить материалы' }).getAttribute('aria-pressed'),
    ).toBe('false');
  });
});

it('uses the album storage owner for shared media, the lightbox and editor commands', async () => {
  vi.mocked(api).mockResolvedValue(undefined);
  const shared = { ...memory, owner_id: 'album-owner', can_edit: true };
  render(<MediaGallery memory={shared} userID="editor" onChanged={vi.fn()} />);
  expect(screen.getByAltText('Фотография').getAttribute('src')).toBe(
    '/api/v1/media/photo/variants/display/content?owner_id=album-owner',
  );
  expect(document.querySelector('video')?.getAttribute('src')).toBe(
    '/api/v1/media/video/variants/playback/content?owner_id=album-owner',
  );
  fireEvent.click(screen.getByAltText('Фотография'));
  const dialog = screen.getByRole('dialog', { name: 'Просмотр фотографии' });
  expect(dialog.querySelector('img')?.getAttribute('src')).toBe(
    '/api/v1/media/photo/variants/display/content?owner_id=album-owner',
  );
  fireEvent.click(screen.getByRole('button', { name: 'Закрыть фотографию' }));
  fireEvent.click(screen.getByRole('button', { name: 'Изменить материалы' }));
  expect(screen.queryByText('Дополнительные действия')).toBeNull();
  fireEvent.click(screen.getByRole('button', { name: 'Изменить подпись IMG_4356.JPG' }));
  fireEvent.change(screen.getByRole('textbox', { name: 'Подпись' }), {
    target: { value: 'Shared caption' },
  });
  fireEvent.click(screen.getByRole('button', { name: 'Сохранить подпись' }));
  await waitFor(() =>
    expect(api).toHaveBeenCalledWith(
      '/media/photo?owner_id=album-owner',
      expect.objectContaining({ method: 'PATCH' }),
    ),
  );
});

it('reports upload completion separately from an ordinary media edit', () => {
  const changed = vi.fn();
  const uploaded = vi.fn();
  render(
    <MediaGallery
      memory={{ ...memory, media: [] }}
      userID="owner"
      onChanged={changed}
      onUploaded={uploaded}
    />,
  );
  fireEvent.click(screen.getByRole('button', { name: 'Complete upload' }));
  expect(uploaded).toHaveBeenCalledOnce();
  expect(changed).not.toHaveBeenCalled();
});

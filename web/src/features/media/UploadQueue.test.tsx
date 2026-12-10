// @vitest-environment jsdom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, waitFor } from '@testing-library/react';
import { UploadQueue } from './UploadQueue';
import { uploadFile, type Upload } from './upload';
import { uploadManager } from './uploadManager';
vi.mock('./upload', async (original) => ({
  ...(await original<typeof import('./upload')>()),
  uploadFile: vi.fn(),
}));
vi.mock('./CameraCapture', () => ({ CameraCapture: () => null }));
beforeEach(() => uploadManager.setUser('owner'));
afterEach(() => {
  cleanup();
  uploadManager.setUser('');
  vi.resetAllMocks();
});
it('retains an active transfer across hiding management and opening another memory', async () => {
  let finish!: (upload: Upload) => void;
  const pending = new Promise<Upload>((resolve) => {
    finish = resolve;
  });
  vi.mocked(uploadFile).mockReturnValue(pending);
  const changed = vi.fn();
  const first = render(
    <UploadQueue
      memory={{ id: 'one', owner_id: 'owner' }}
      userID="owner"
      title="One"
      onChanged={changed}
    />,
  );
  fireEvent.change(first.getByLabelText('Файлы воспоминания'), {
    target: { files: [new File(['photo'], 'one.jpg')] },
  });
  await waitFor(() => expect(uploadFile).toHaveBeenCalledOnce());
  first.unmount();
  const other = render(
    <UploadQueue
      memory={{ id: 'two', owner_id: 'owner' }}
      userID="owner"
      title="Two"
      onChanged={vi.fn()}
    />,
  );
  expect(vi.mocked(uploadFile).mock.calls[0][3].aborted).toBe(false);
  expect(other.queryByText('one.jpg')).toBeNull();
  other.unmount();
  const reopened = render(
    <UploadQueue
      memory={{ id: 'one', owner_id: 'owner' }}
      userID="owner"
      title="One"
      onChanged={changed}
    />,
  );
  expect(reopened.getByText('one.jpg')).toBeTruthy();
  await act(async () => finish({} as Upload));
  await waitFor(() => expect(reopened.queryByText('one.jpg')).toBeNull());
  expect(changed).toHaveBeenCalledOnce();
});

it('warns before leaving the page while files remain in the application queue', async () => {
  const { BackgroundUploads } = await import('./BackgroundUploads');
  vi.mocked(uploadFile).mockImplementation(
    (_file, _memory, _user, signal) =>
      new Promise((_resolve, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), { once: true });
      }),
  );
  const view = render(<BackgroundUploads userID="owner" onOpen={vi.fn()} />);
  await act(async () =>
    uploadManager.enqueue('owner', { id: 'memory', owner_id: 'owner' }, 'Album', [
      new File(['photo'], 'one.jpg'),
    ]),
  );
  const event = new Event('beforeunload', { cancelable: true });
  window.dispatchEvent(event);
  expect(event.defaultPrevented).toBe(true);
  view.unmount();
  const afterUnmount = new Event('beforeunload', { cancelable: true });
  window.dispatchEvent(afterUnmount);
  expect(afterUnmount.defaultPrevented).toBe(false);
});

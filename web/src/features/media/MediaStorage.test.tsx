// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { MediaStorage } from './MediaStorage';
import { setLocale } from '../../i18n/locale';

const mocks = vi.hoisted(() => ({ api: vi.fn() }));
vi.mock('../../api/client', async (original) => ({
  ...(await original<object>()),
  api: mocks.api,
}));
const preview = {
  asset_id: 'file',
  version: 7,
  state: 'AVAILABLE',
  eligible: true,
  reason: '',
  original_bytes: 5 * 1024 ** 2,
  retained_bytes: 1024 ** 2,
  reclaimable_bytes: 5 * 1024 ** 2,
  variant_id: 'copy',
  mime: 'image/webp',
  width: 1200,
  height: 800,
  apply_after: null,
};
function expand(container: HTMLElement) {
  const details = container.querySelector('details')!;
  details.open = true;
  fireEvent(details, new Event('toggle'));
}
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});
beforeEach(() => {
  mocks.api.mockReset();
  setLocale('ru');
});
describe('file economy consent', () => {
  it('requires consent and uses the exact preview version and copy', async () => {
    mocks.api.mockResolvedValueOnce(preview).mockResolvedValueOnce({
      ...preview,
      version: 8,
      state: 'PENDING',
      eligible: false,
      apply_after: '2026-09-24T10:00:00Z',
    });
    const onChanged = vi.fn();
    const view = render(
      <MediaStorage assetID="file" ownerID="owner" version={7} onChanged={onChanged} />,
    );
    expand(view.container);
    const save = await screen.findByRole('button', { name: 'Освободить место' });
    expect((save as HTMLButtonElement).disabled).toBe(true);
    expect(mocks.api).toHaveBeenCalledTimes(1);
    fireEvent.click(screen.getByRole('checkbox'));
    fireEvent.click(save);
    await screen.findByRole('button', { name: 'Оставить оригинал' });
    expect(mocks.api.mock.calls[1][1]).toMatchObject({
      method: 'POST',
      version: { kind: 'media', id: 'file', value: 7 },
      body: { variant_id: 'copy', accept_original_deletion: true },
    });
    expect(onChanged).toHaveBeenCalledTimes(1);
    expect(mocks.api.mock.calls.map(([path]) => path)).toEqual([
      '/media/file/economy?owner_id=owner',
      '/media/file/economy?owner_id=owner',
    ]);
  });
  it('shows persisted pending work and lets the owner cancel without consenting again', async () => {
    mocks.api
      .mockResolvedValueOnce({
        ...preview,
        state: 'PENDING',
        eligible: false,
        apply_after: '2026-09-24T10:00:00Z',
      })
      .mockResolvedValueOnce({ ...preview, state: 'CANCELLED', version: 8 });
    const view = render(
      <MediaStorage assetID="file" ownerID="owner" version={7} onChanged={() => {}} />,
    );
    expand(view.container);
    fireEvent.click(await screen.findByRole('button', { name: 'Оставить оригинал' }));
    await screen.findByRole('checkbox');
    expect(mocks.api.mock.calls[1][1]).toMatchObject({ method: 'DELETE', version: { value: 7 } });
  });
  it('retains the idempotency key when the response is lost', async () => {
    mocks.api
      .mockResolvedValueOnce(preview)
      .mockRejectedValueOnce(new Error('offline'))
      .mockResolvedValueOnce({ ...preview, state: 'PENDING' });
    const view = render(
      <MediaStorage assetID="file" ownerID="owner" version={7} onChanged={() => {}} />,
    );
    expand(view.container);
    await screen.findByRole('checkbox');
    fireEvent.click(screen.getByRole('checkbox'));
    fireEvent.click(screen.getByRole('button', { name: 'Освободить место' }));
    await screen.findByRole('alert');
    await waitFor(() =>
      expect(
        (screen.getByRole('button', { name: 'Освободить место' }) as HTMLButtonElement).disabled,
      ).toBe(false),
    );
    fireEvent.click(screen.getByRole('button', { name: 'Освободить место' }));
    await screen.findByRole('button', { name: 'Оставить оригинал' });
    expect(mocks.api.mock.calls[2][1].key).toBe(mocks.api.mock.calls[1][1].key);
  });
});

it('routes the retained copy download by the explicit storage owner', async () => {
  mocks.api.mockResolvedValue({ ...preview, state: 'APPLIED' });
  const view = render(
    <MediaStorage assetID="file" ownerID="storage-owner" version={7} onChanged={() => {}} />,
  );
  expand(view.container);
  const download = await screen.findByRole('link', { name: 'Скачать сжатую версию' });
  expect(download.getAttribute('href')).toBe(
    '/api/v1/media/file/variants/copy/content?owner_id=storage-owner',
  );
});

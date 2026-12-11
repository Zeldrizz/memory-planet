// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render } from '@testing-library/react';
import { MediaPlayback } from './MediaPlayback';

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});
describe('media playback state', () => {
  it('keeps the playing element and time when metadata changes', () => {
    const view = render(<MediaPlayback kind="video" src="/original-rendition" label="Video" />);
    const video = view.getByLabelText('Video') as HTMLVideoElement;
    video.currentTime = 4;
    view.rerender(
      <MediaPlayback kind="video" src="/original-rendition" label="New caption" poster="/poster" />,
    );
    expect(view.getByLabelText('New caption')).toBe(video);
    expect(video.currentTime).toBe(4);
    view.rerender(<MediaPlayback kind="video" src="/new-rendition" label="New caption" />);
    expect(view.getByLabelText('New caption')).not.toBe(video);
  });
  it('shows a network failure and retries only when requested', () => {
    const load = vi.spyOn(HTMLMediaElement.prototype, 'load').mockImplementation(() => {});
    const view = render(<MediaPlayback kind="video" src="/video" label="Video" />);
    const video = view.getByLabelText('Video');
    Object.defineProperty(video, 'error', { configurable: true, value: { code: 2 } });
    fireEvent.error(video);
    expect(view.getByRole('alert').textContent).toContain('Проверьте соединение');
    expect(load).not.toHaveBeenCalled();
    fireEvent.click(view.getByRole('button', { name: 'Загрузить снова' }));
    expect(load).toHaveBeenCalledOnce();
    expect(view.queryByRole('alert')).toBeNull();
  });
  it('does not report an intentional user abort as a playback failure', () => {
    const view = render(<MediaPlayback kind="audio" src="/audio" label="Audio" />);
    const audio = view.getByLabelText('Audio');
    Object.defineProperty(audio, 'error', { configurable: true, value: { code: 1 } });
    fireEvent.error(audio);
    expect(view.queryByRole('alert')).toBeNull();
  });
});

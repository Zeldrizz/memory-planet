// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render } from '@testing-library/react';
import { CameraCapture } from './CameraCapture';

function pendingStream() {
  let resolve!: (value: MediaStream) => void;
  const promise = new Promise<MediaStream>((done) => {
    resolve = done;
  });
  const stop = vi.fn();
  const stream = { getTracks: () => [{ stop }] } as unknown as MediaStream;
  return { promise, stop, resolve: () => resolve(stream) };
}
afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});
describe('camera permission lifecycle', () => {
  it('stops a stream granted after closing the dialog', async () => {
    const pending = pendingStream();
    vi.stubGlobal('isSecureContext', true);
    Object.defineProperty(navigator, 'mediaDevices', {
      configurable: true,
      value: { getUserMedia: () => pending.promise },
    });
    const view = render(<CameraCapture mode="photo" onAccept={() => {}} onClose={() => {}} />);
    view.unmount();
    await act(async () => {
      pending.resolve();
      await pending.promise;
    });
    expect(pending.stop).toHaveBeenCalledOnce();
  });
  it('discards an old camera request after switching cameras', async () => {
    const old = pendingStream();
    const current = pendingStream();
    const getUserMedia = vi
      .fn()
      .mockReturnValueOnce(old.promise)
      .mockReturnValueOnce(current.promise);
    vi.stubGlobal('isSecureContext', true);
    vi.spyOn(HTMLMediaElement.prototype, 'play').mockResolvedValue();
    Object.defineProperty(navigator, 'mediaDevices', {
      configurable: true,
      value: { getUserMedia },
    });
    const view = render(<CameraCapture mode="photo" onAccept={() => {}} onClose={() => {}} />);
    fireEvent.click(view.getByRole('button', { name: 'Переключить камеру' }));
    await act(async () => {
      current.resolve();
      await current.promise;
      old.resolve();
      await old.promise;
    });
    expect(old.stop).toHaveBeenCalledOnce();
    expect(current.stop).not.toHaveBeenCalled();
    expect(getUserMedia.mock.calls[1][0].video.facingMode.ideal).toBe('user');
    view.unmount();
    expect(current.stop).toHaveBeenCalledOnce();
  });
  it('does not activate a pending browser camera after accepting a native camera file', async () => {
    const pending = pendingStream();
    vi.stubGlobal('isSecureContext', true);
    Object.defineProperty(navigator, 'mediaDevices', {
      configurable: true,
      value: { getUserMedia: () => pending.promise },
    });
    URL.createObjectURL = vi.fn().mockReturnValue('blob:test');
    URL.revokeObjectURL = vi.fn();
    const view = render(<CameraCapture mode="photo" onAccept={() => {}} onClose={() => {}} />);
    fireEvent.change(view.getByLabelText('Файл из системной камеры'), {
      target: { files: [new File(['photo'], 'native.jpg', { type: 'image/jpeg' })] },
    });
    await act(async () => {
      pending.resolve();
      await pending.promise;
    });
    expect(pending.stop).toHaveBeenCalledOnce();
    expect(view.getByAltText('Предпросмотр снимка')).toBeTruthy();
    view.unmount();
    expect(URL.revokeObjectURL).toHaveBeenCalledWith('blob:test');
  });
  it('detaches the live stream and uses a separate player for the recorded file', async () => {
    const pending = pendingStream();
    vi.stubGlobal('isSecureContext', true);
    vi.spyOn(HTMLMediaElement.prototype, 'play').mockResolvedValue();
    vi.spyOn(HTMLMediaElement.prototype, 'pause').mockImplementation(() => {});
    Object.defineProperty(navigator, 'mediaDevices', {
      configurable: true,
      value: { getUserMedia: () => pending.promise },
    });
    URL.createObjectURL = vi.fn().mockReturnValue('blob:recorded');
    URL.revokeObjectURL = vi.fn();
    const view = render(<CameraCapture mode="video" onAccept={() => {}} onClose={() => {}} />);
    await act(async () => {
      pending.resolve();
      await pending.promise;
    });
    const live = view.getByLabelText('Предпросмотр камеры') as HTMLVideoElement;
    expect(live.srcObject).toBeTruthy();
    fireEvent.change(view.getByLabelText('Файл из системной камеры'), {
      target: { files: [new File(['recording'], 'native.webm', { type: 'video/webm' })] },
    });
    const playback = view.getByLabelText('Просмотр записанного видео') as HTMLVideoElement;
    expect(playback).not.toBe(live);
    expect(live.srcObject).toBeNull();
    expect(playback.srcObject).toBeFalsy();
    expect(playback.getAttribute('src')).toBe('blob:recorded');
    expect(pending.stop).toHaveBeenCalledOnce();
    view.unmount();
    expect(URL.revokeObjectURL).toHaveBeenCalledWith('blob:recorded');
  });
});

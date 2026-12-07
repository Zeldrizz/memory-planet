import { useEffect, useRef, useState } from 'react';
import { createPortal } from 'react-dom';
import { Camera, RefreshCw, Square, X } from 'lucide-react';
import { useDialogFocus } from '../../components/useDialogFocus';
import { t } from '../../i18n/locale';

// A bounded recording stays in browser memory until the user accepts it.
const MAX_SECONDS = 60;
const MAX_BYTES = 120 * 1024 * 1024;
export function CameraCapture({
  mode,
  onAccept,
  onClose,
}: {
  mode: 'photo' | 'video';
  onAccept: (file: File) => void;
  onClose: () => void;
}) {
  const dialog = useDialogFocus(onClose);
  const video = useRef<HTMLVideoElement>(null);
  const stream = useRef<MediaStream | null>(null);
  const recorder = useRef<MediaRecorder | null>(null);
  const generation = useRef(0);
  const timer = useRef<ReturnType<typeof setInterval> | null>(null);
  const [facing, setFacing] = useState<'environment' | 'user'>('environment');
  const [attempt, setAttempt] = useState(0);
  const [ready, setReady] = useState(false);
  const [recording, setRecording] = useState(false);
  const [seconds, setSeconds] = useState(0);
  const [error, setError] = useState('');
  const [file, setFile] = useState<File | null>(null);
  const [url, setURL] = useState('');
  const nativeInput = useRef<HTMLInputElement>(null);
  const detachCamera = () => {
    if (video.current) {
      video.current.pause();
      video.current.srcObject = null;
    }
    stream.current?.getTracks().forEach((track) => track.stop());
    stream.current = null;
  };
  const stopStream = () => {
    generation.current++;
    detachCamera();
    setReady(false);
  };
  const clearTimer = () => {
    if (timer.current) {
      clearInterval(timer.current);
    }
    timer.current = null;
  };
  useEffect(() => {
    const current = ++generation.current;
    let disposed = false;
    setError('');
    setReady(false);
    if (!window.isSecureContext || !navigator.mediaDevices?.getUserMedia) {
      setError(
        t(
          'Камера браузера доступна по HTTPS или localhost. Можно открыть системную камеру или выбрать файл.',
        ),
      );
      return;
    }
    void navigator.mediaDevices
      .getUserMedia({
        video: { facingMode: { ideal: facing }, width: { ideal: 1920 }, height: { ideal: 1080 } },
        audio: mode === 'video',
      })
      .then((value) => {
        if (disposed || generation.current !== current) {
          value.getTracks().forEach((track) => track.stop());
          return;
        }
        stream.current = value;
        if (video.current) {
          video.current.srcObject = value;
          void video.current.play().catch(() => {});
        }
      })
      .catch((reason) => {
        if (!disposed && generation.current === current) {
          setError(
            reason?.name === 'NotAllowedError'
              ? t('Разрешите доступ к камере') +
                  (mode === 'video' ? t(' и микрофону') : '') +
                  t(' в настройках браузера или используйте системную камеру.')
              : t('Не удалось открыть камеру. Проверьте подключение или выберите файл.'),
          );
        }
      });
    return () => {
      disposed = true;
      generation.current = current + 1;
      clearTimer();
      const active = recorder.current;
      recorder.current = null;
      if (active && active.state !== 'inactive') {
        active.onstop = null;
        active.ondataavailable = null;
        active.stop();
      }
      detachCamera();
    };
  }, [facing, attempt, mode]);
  useEffect(() => {
    if (!file) {
      setURL('');
      return;
    }
    const next = URL.createObjectURL(file);
    setURL(next);
    return () => URL.revokeObjectURL(next);
  }, [file]);
  const photo = () => {
    const element = video.current;
    if (!ready || !element || !element.videoWidth) {
      return;
    }
    const current = generation.current;
    const canvas = document.createElement('canvas');
    canvas.width = element.videoWidth;
    canvas.height = element.videoHeight;
    canvas.getContext('2d')?.drawImage(element, 0, 0);
    canvas.toBlob(
      (blob) => {
        if (generation.current !== current) {
          return;
        }
        if (!blob) {
          setError(t('Не удалось сохранить снимок. Попробуйте ещё раз.'));
          return;
        }
        setFile(new File([blob], `memory-${Date.now()}.jpg`, { type: 'image/jpeg' }));
        stopStream();
      },
      'image/jpeg',
      0.94,
    );
  };
  const startVideo = () => {
    if (!ready || !stream.current) {
      return;
    }
    if (typeof MediaRecorder === 'undefined') {
      setError(t('Запись видео в этом браузере недоступна. Используйте системную камеру.'));
      return;
    }
    try {
      const mimeType = ['video/webm;codecs=vp8,opus', 'video/mp4', 'video/webm'].find((type) =>
        MediaRecorder.isTypeSupported(type),
      );
      const active = new MediaRecorder(stream.current, {
        ...(mimeType ? { mimeType } : {}),
        videoBitsPerSecond: 5000000,
      });
      recorder.current = active;
      const chunks: Blob[] = [];
      let size = 0;
      const current = generation.current;
      const started = Date.now();
      active.ondataavailable = (event) => {
        if (event.data.size) {
          chunks.push(event.data);
          size += event.data.size;
          if (size >= MAX_BYTES && active.state === 'recording') {
            active.stop();
          }
        }
      };
      active.onstop = () => {
        clearTimer();
        recorder.current = null;
        if (current !== generation.current) {
          return;
        }
        setRecording(false);
        stopStream();
        if (!chunks.length) {
          setError(t('Запись пуста. Попробуйте ещё раз.'));
          return;
        }
        const type = active.mimeType || chunks[0].type || 'video/webm';
        setFile(
          new File(chunks, `memory-${Date.now()}.${type.includes('mp4') ? 'mp4' : 'webm'}`, {
            type,
          }),
        );
      };
      active.onerror = () => {
        setError(t('Запись прервана. Проверьте видео перед добавлением.'));
        if (active.state !== 'inactive') {
          active.stop();
        }
      };
      active.start(1000);
      setRecording(true);
      setSeconds(0);
      setError('');
      timer.current = setInterval(() => {
        const elapsed = Math.floor((Date.now() - started) / 1000);
        setSeconds(elapsed);
        if (elapsed >= MAX_SECONDS && active.state === 'recording') {
          active.stop();
        }
      }, 500);
    } catch {
      setError(t('Не удалось начать запись. Используйте системную камеру.'));
    }
  };
  const retake = () => {
    setFile(null);
    setSeconds(0);
    setAttempt((value) => value + 1);
  };
  return createPortal(
    <div className="camera-backdrop">
      <section
        ref={dialog}
        className="camera-dialog"
        role="dialog"
        aria-modal="true"
        aria-label={mode === 'photo' ? t('Снять фото') : t('Записать видео')}
      >
        <header>
          <h2>
            {file
              ? mode === 'photo'
                ? t('Проверьте снимок')
                : t('Проверьте запись')
              : mode === 'photo'
                ? t('Снять фото')
                : t('Записать видео')}
          </h2>
          <button className="icon-button" aria-label={t('Закрыть камеру')} onClick={onClose}>
            <X size={24} />
          </button>
        </header>
        {/* A MediaStream remains the active source even when src changes. Separate
        DOM players prevent the stopped camera from masking the recorded file. */}
        <div className="camera-preview">
          {file ? (
            mode === 'photo' ? (
              <img src={url || undefined} alt={t('Предпросмотр снимка')} />
            ) : (
              <video
                key="recorded-file"
                src={url || undefined}
                controls
                playsInline
                preload="metadata"
                aria-label={t('Просмотр записанного видео')}
                onError={() =>
                  setError(
                    t(
                      'Не удалось воспроизвести запись. Попробуйте переснять видео или выбрать другой файл.',
                    ),
                  )
                }
              />
            )
          ) : (
            <video
              key="live-camera"
              ref={video}
              muted
              autoPlay
              playsInline
              onLoadedData={() => setReady(true)}
              aria-label={t('Предпросмотр камеры')}
            />
          )}
        </div>
        {error && (
          <p role="alert" className="camera-error">
            {error}
          </p>
        )}
        <div className="camera-actions">
          {file ? (
            <>
              <button className="secondary-button" onClick={retake}>
                {t('Переснять')}
              </button>
              <button
                className="primary-button"
                onClick={() => {
                  onAccept(file);
                  onClose();
                }}
              >
                {t('Добавить в воспоминание')}
              </button>
            </>
          ) : (
            <>
              <button
                className="secondary-button"
                disabled={recording}
                aria-label={t('Переключить камеру')}
                onClick={() => {
                  setReady(false);
                  setFacing((value) => (value === 'environment' ? 'user' : 'environment'));
                }}
              >
                <RefreshCw size={22} />
              </button>
              <button
                className={'shutter-button' + (recording ? ' recording' : '')}
                disabled={!ready && !recording}
                aria-label={
                  recording
                    ? t('Остановить запись')
                    : mode === 'photo'
                      ? t('Сделать снимок')
                      : t('Начать запись')
                }
                onClick={() =>
                  recording ? recorder.current?.stop() : mode === 'photo' ? photo() : startVideo()
                }
              >
                {recording ? <Square size={24} fill="currentColor" /> : <Camera size={27} />}
              </button>
              <span className="camera-duration" role="status">
                {mode === 'video' ? `${seconds} / ${MAX_SECONDS} ${t('сек')}` : ''}
              </span>
            </>
          )}
        </div>
        {!file && !recording && (
          <div className="camera-fallback">
            <input
              ref={nativeInput}
              type="file"
              accept={mode === 'photo' ? 'image/*' : 'video/*'}
              capture="environment"
              hidden
              aria-label={t('Файл из системной камеры')}
              onChange={(event) => {
                const value = event.target.files?.[0];
                if (value) {
                  setFile(value);
                  stopStream();
                }
              }}
            />
            <button className="text-button" onClick={() => nativeInput.current?.click()}>
              {t('Открыть системную камеру')}
            </button>
            <p>{t('Или закройте камеру и выберите готовый файл.')}</p>
          </div>
        )}
      </section>
    </div>,
    document.body,
  );
}

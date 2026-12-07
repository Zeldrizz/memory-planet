import { useRef, useState } from 'react';
import { RefreshCw } from 'lucide-react';
import { t } from '../../i18n/locale';

interface Props {
  kind: 'video' | 'audio';
  src?: string;
  poster?: string;
  label: string;
}

// Metadata refreshes must not replace a playing element. Only a new rendition
// resets the player; network/decoder errors remain visible until retried.
export function MediaPlayback(props: Props) {
  return <Player key={props.src} {...props} />;
}

function Player({ kind, src, poster, label }: Props) {
  const player = useRef<HTMLMediaElement | null>(null);
  const [error, setError] = useState('');
  const failed = () => {
    const code = player.current?.error?.code;
    if (code === 1) {
      return;
    } // The user stopped playback or navigated away.
    setError(
      code === 2
        ? t('Не удалось загрузить запись. Проверьте соединение и попробуйте ещё раз.')
        : t(
            'Не удалось открыть запись. Загрузите её снова. Если ошибка повторится, попробуйте другой браузер.',
          ),
    );
  };
  const retry = () => {
    setError('');
    player.current?.load();
  };
  return (
    <div className="media-player">
      {kind === 'video' ? (
        <video
          ref={(node) => {
            player.current = node;
          }}
          src={src}
          poster={poster}
          controls
          preload="metadata"
          playsInline
          aria-label={label}
          onError={failed}
        />
      ) : (
        <audio
          ref={(node) => {
            player.current = node;
          }}
          src={src}
          controls
          preload="metadata"
          aria-label={label}
          onError={failed}
        />
      )}
      {error && (
        <div className="media-playback-error" role="alert">
          <p>{error}</p>
          <button type="button" className="secondary-button" onClick={retry}>
            <RefreshCw size={16} />
            {t('Загрузить снова')}
          </button>
        </div>
      )}
    </div>
  );
}

import { t } from '../i18n/locale';
import { Moon, Orbit, Sparkles, Star } from 'lucide-react';

export const avatarSymbols = () => [
  { id: 'planet', name: t('Планета') },
  { id: 'star', name: t('Звезда') },
  { id: 'moon', name: t('Луна') },
  { id: 'comet', name: t('Комета') },
];
export const avatarColors = () => [
  { id: 'sage', name: t('Серый') },
  { id: 'lavender', name: t('Фиолетовый') },
  { id: 'sand', name: t('Тёплый бежевый') },
  { id: 'ocean', name: t('Синий') },
];
export function Avatar({ value = 'planet-sage' }: { value?: string }) {
  const [symbol, color] = value.split('-');
  const Icon =
    symbol === 'star' ? Star : symbol === 'moon' ? Moon : symbol === 'comet' ? Sparkles : Orbit;
  return (
    <span
      aria-hidden="true"
      className={
        'avatar avatar-' + (avatarColors().some((item) => item.id === color) ? color : 'sage')
      }
    >
      <Icon size={20} />
    </span>
  );
}

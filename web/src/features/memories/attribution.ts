import type { Memory } from '../../api/client';
import { t } from '../../i18n/locale';

export function memoryAuthor(memory: Memory): string {
  return memory.creator_name || (memory.created_by ? t('Удалённый аккаунт') : t('Автор не указан'));
}

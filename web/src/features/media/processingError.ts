import { t } from '../../i18n/locale';

export function processingError(code: string | null | undefined): string {
  if (!code) {
    return t('Обработку не удалось завершить. Попробуйте ещё раз.');
  }
  if (
    [
      'unsupported_or_corrupt_image',
      'unsupported_or_corrupt_media',
      'invalid_media_probe',
      'audio_stream_missing',
    ].includes(code)
  ) {
    return t(
      'Не удалось прочитать этот формат или файл повреждён. Скачайте оригинал и проверьте его на устройстве.',
    );
  }
  if (['image_dimensions_exceeded', 'video_dimensions_exceeded'].includes(code)) {
    return t(
      'Размер кадра слишком большой. Загрузите уменьшенную копию, сохранив оригинал у себя.',
    );
  }
  if (code === 'media_duration_exceeded') {
    return t(
      'Запись слишком длинная или её длительность не удалось определить. Попробуйте более короткую запись.',
    );
  }
  if (
    ['checksum_mismatch', 'upload_checksum_mismatch', 'original_integrity_failed'].includes(code)
  ) {
    return t('Не удалось проверить файл. Выберите исходный файл и загрузите его заново.');
  }
  if (code.includes('quota') || code.includes('capacity')) {
    return t(
      'Недостаточно места для обработки. Освободите место в разделе «Хранилище» и попробуйте ещё раз.',
    );
  }
  if (code.includes('missing') || code.includes('size_mismatch')) {
    return t(
      'Сохранённый файл сейчас недоступен. Попробуйте позже. Если ошибка повторится, загрузите исходный файл заново.',
    );
  }
  return t('Обработку не удалось завершить. Попробуйте ещё раз.');
}

import { afterEach, expect, test } from 'vitest';
import { formatInstant, formatLocalDate, setDisplayTimezone, setLocale, t } from './locale';

afterEach(() => {
  setLocale('ru');
  setDisplayTimezone('UTC');
});
test('language changes preserve dynamic text and whitespace', () => {
  setLocale('en');
  expect(t(' Черновик · ')).toBe(' Draft · ');
  expect(t('Сохранить историю')).toBe('Save story');
  setLocale('ru');
  expect(t('Сохранить историю')).toBe('Сохранить историю');
});
test('display zone changes an instant without inventing a zone for local capture dates', () => {
  setLocale('en');
  setDisplayTimezone('America/Los_Angeles');
  expect(formatInstant('2026-01-01T01:00:00Z', false)).toContain('Dec 31, 2025');
  expect(formatLocalDate('2026-01-01T01:00:00', 'DAY')).toContain('January 1, 2026');
  expect(formatLocalDate('2026-01-01T01:00:00', 'YEAR')).toBe('2026');
  expect(formatInstant('not a date')).toBe('—');
});

import { useSyncExternalStore } from 'react';
import english from './en.json';

export type Locale = 'ru' | 'en';
// One explicit browser preference store. It contains no account or domain data.
// Consumers subscribe at the app root, so a language change never remounts the map.
let locale: Locale = 'ru';
let timezone = 'UTC';
try {
  if (localStorage.getItem('memoryplanet:locale') === 'en') {
    locale = 'en';
  }
} catch {
  /* storage is optional */
}
const listeners = new Set<() => void>();
export function setLocale(value: Locale) {
  if (locale === value) {
    return;
  }
  locale = value;
  try {
    localStorage.setItem('memoryplanet:locale', value);
  } catch {
    /* private mode */
  }
  listeners.forEach((listener) => listener());
}
export function useLocale() {
  useSyncExternalStore(
    (listener) => {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    () => locale + ':' + timezone,
  );
  return locale;
}
export function currentLocale() {
  return locale;
}
export function setDisplayTimezone(value: string) {
  if (timezone !== value) {
    timezone = value;
    listeners.forEach((listener) => listener());
  }
}
export function t(source: string): string {
  if (locale === 'ru') {
    return source;
  }
  const key = source.trim();
  const translated = (english as Record<string, string>)[key];
  return translated === undefined ? source : source.replace(key, translated);
}
export function formatInstant(value: string, withTime = true) {
  const date = new Date(value);
  if (!Number.isFinite(date.getTime())) {
    return '—';
  }
  return new Intl.DateTimeFormat(locale, {
    timeZone: timezone,
    dateStyle: 'medium',
    ...(withTime ? { timeStyle: 'short' as const } : {}),
  }).format(date);
}
export function formatLocalDate(value: string, precision: string) {
  // An unknown local timezone must never be interpreted as the browser's zone.
  const match = /^(\d{4})-(\d{2})-(\d{2})/.exec(value);
  if (!match) {
    return '—';
  }
  const date = new Date(Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3])));
  return new Intl.DateTimeFormat(locale, {
    timeZone: 'UTC',
    year: 'numeric',
    ...(precision !== 'YEAR' ? { month: 'long' as const } : {}),
    ...(!['YEAR', 'MONTH'].includes(precision) ? { day: 'numeric' as const } : {}),
  }).format(date);
}

/** Keep small files visible instead of rounding every value to 0 GB. */
export function formatBytes(bytes: number): string {
  const amount = Math.max(0, bytes);
  const units = ['Б', 'КБ', 'МБ', 'ГБ', 'ТБ'];
  const index =
    amount < 1 ? 0 : Math.min(Math.floor(Math.log(amount) / Math.log(1024)), units.length - 1);
  return (
    new Intl.NumberFormat(currentLocale(), { maximumFractionDigits: index ? 1 : 0 }).format(
      amount / 1024 ** index,
    ) +
    ' ' +
    t(units[index])
  );
}

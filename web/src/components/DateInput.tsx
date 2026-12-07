import { useEffect, useId, useRef, useState } from 'react';
import { t, useLocale } from '../i18n/locale';

interface Props {
  label: string;
  value: string;
  onChange: (isoDate: string) => void;
  onEdited?: () => void;
  min?: string;
  max?: string;
  required?: boolean;
  resetKey?: number;
}

// A date is a local calendar value, not an instant. Never pass it through the
// browser's timezone. Native date widgets use the OS language, which can differ
// from the selected app language; this field has an explicit day-first format.
export function parseCalendarDate(value: string): string | null {
  const text = value.trim();
  if (!text) {
    return '';
  }
  const match =
    /^(\d{2})[./](\d{2})[./](\d{4})$/.exec(text) ?? /^(\d{2})(\d{2})(\d{4})$/.exec(text);
  if (!match) {
    return null;
  }
  const [, day, month, year] = match;
  const date = new Date(0);
  date.setUTCFullYear(Number(year), Number(month) - 1, Number(day));
  if (
    Number(year) < 1 ||
    date.getUTCFullYear() !== Number(year) ||
    date.getUTCMonth() !== Number(month) - 1 ||
    date.getUTCDate() !== Number(day)
  ) {
    return null;
  }
  return `${year}-${month}-${day}`;
}

function displayDate(value: string, locale: string) {
  const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(value);
  if (!match) {
    return '';
  }
  return [match[3], match[2], match[1]].join(locale === 'ru' ? '.' : '/');
}

export function DateInput({
  label,
  value,
  onChange,
  onEdited,
  min,
  max,
  required = false,
  resetKey,
}: Props) {
  const locale = useLocale();
  const id = useId();
  const input = useRef<HTMLInputElement>(null);
  const [text, setText] = useState(() => displayDate(value, locale));
  const [touched, setTouched] = useState(false);
  useEffect(() => {
    setText(displayDate(value, locale));
    setTouched(false);
  }, [value, locale, resetKey]);
  const parsed = parseCalendarDate(text);
  const error =
    parsed === null
      ? t('Укажите существующую дату в формате ДД.ММ.ГГГГ.')
      : required && !parsed
        ? t('Укажите дату.')
        : parsed && min && parsed < min
          ? t('Дата должна быть не раньше ') + displayDate(min, locale) + '.'
          : parsed && max && parsed > max
            ? t('Дата должна быть не позже ') + displayDate(max, locale) + '.'
            : '';
  useEffect(() => {
    input.current?.setCustomValidity(error);
  }, [error]);
  return (
    <div className="date-field">
      <label htmlFor={id}>{label}</label>
      <input
        ref={input}
        id={id}
        type="text"
        inputMode="numeric"
        autoComplete="off"
        placeholder={locale === 'ru' ? 'ДД.ММ.ГГГГ' : 'DD/MM/YYYY'}
        value={text}
        required={required}
        maxLength={10}
        aria-describedby={touched && error ? id + '-error' : undefined}
        aria-invalid={touched && error ? true : undefined}
        onChange={(event) => {
          const next = event.target.value;
          setText(next);
          onEdited?.();
          const date = parseCalendarDate(next);
          if (date !== null && (!date || ((!min || date >= min) && (!max || date <= max)))) {
            onChange(date);
          }
        }}
        onInvalid={(event) => {
          setTouched(true);
          // An invalid optional field may sit in a section the user has closed.
          // Reveal it before the browser focuses the validation error.
          let details = event.currentTarget.closest('details');
          while (details) {
            details.open = true;
            details = details.parentElement?.closest('details') ?? null;
          }
        }}
        onBlur={() => {
          setTouched(true);
          if (parsed !== null) {
            setText(displayDate(parsed, locale));
          }
        }}
      />
      {touched && error && (
        <small id={id + '-error'} className="field-error" role="alert">
          {error}
        </small>
      )}
    </div>
  );
}

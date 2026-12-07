import { useEffect, useId, useRef, useState } from 'react';
import { t, useLocale } from '../i18n/locale';

export function parseClockTime(value: string): string | null {
  const text = value.trim();
  if (!text) {
    return '';
  }
  const match =
    /^(\d{2}):(\d{2})(?::(\d{2}))?$/.exec(text) ?? /^(\d{2})(\d{2})(\d{2})?$/.exec(text);
  if (!match || Number(match[1]) > 23 || Number(match[2]) > 59 || Number(match[3] ?? 0) > 59) {
    return null;
  }
  return `${match[1]}:${match[2]}:${match[3] ?? '00'}`;
}
// Show whole seconds; the parent keeps an existing capture timestamp unchanged
// until the user actually edits this field, including any subsecond precision.
const displayTime = (value: string) => {
  const clock = value.slice(0, 8);
  return clock.endsWith(':00') && clock.length === 8 ? clock.slice(0, 5) : clock;
};

export function TimeInput({
  label,
  value,
  disabled,
  onChange,
  onEdited,
}: {
  label: string;
  value: string;
  disabled?: boolean;
  onChange: (value: string) => void;
  onEdited: () => void;
}) {
  const locale = useLocale();
  const id = useId();
  const field = useRef<HTMLInputElement>(null);
  const [text, setText] = useState(() => displayTime(value));
  const [touched, setTouched] = useState(false);
  useEffect(() => {
    setText(displayTime(value));
    setTouched(false);
  }, [value]);
  const parsed = parseClockTime(text);
  const error =
    parsed === null
      ? t('Укажите время от 00:00 до 23:59. При необходимости добавьте секунды.')
      : '';
  useEffect(() => {
    field.current?.setCustomValidity(error);
  }, [error]);
  return (
    <div className="date-field">
      <label htmlFor={id}>{label}</label>
      <input
        ref={field}
        id={id}
        type="text"
        inputMode="numeric"
        autoComplete="off"
        placeholder={locale === 'ru' ? 'ЧЧ:ММ' : 'HH:MM'}
        maxLength={8}
        value={text}
        disabled={disabled}
        aria-invalid={touched && error ? true : undefined}
        aria-describedby={touched && error ? id + '-error' : undefined}
        onChange={(event) => {
          const value = event.target.value;
          setText(value);
          onEdited();
          const parsed = parseClockTime(value);
          if (parsed !== null) {
            onChange(parsed);
          }
        }}
        onBlur={() => {
          setTouched(true);
          if (parsed !== null) {
            setText(displayTime(parsed));
          }
        }}
        onInvalid={(event) => {
          setTouched(true);
          let details = event.currentTarget.closest('details');
          while (details) {
            details.open = true;
            details = details.parentElement?.closest('details') ?? null;
          }
        }}
      />
      {touched && error && (
        <small className="field-error" id={id + '-error'} role="alert">
          {error}
        </small>
      )}
    </div>
  );
}

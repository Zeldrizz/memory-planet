// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render } from '@testing-library/react';
import { DateInput, parseCalendarDate } from './DateInput';
import { setLocale } from '../i18n/locale';

afterEach(() => {
  cleanup();
  setLocale('ru');
});
describe('local calendar dates', () => {
  it('accepts day-first input and numeric mobile input without timezone conversion', () => {
    expect(parseCalendarDate('29.02.2024')).toBe('2024-02-29');
    expect(parseCalendarDate('22092026')).toBe('2026-09-22');
    expect(parseCalendarDate('22/09/2026')).toBe('2026-09-22');
    expect(parseCalendarDate('01.01.0099')).toBe('0099-01-01');
    expect(parseCalendarDate('')).toBe('');
  });
  it('rejects nonexistent or ambiguous dates instead of silently rolling them over', () => {
    for (const value of [
      '29.02.2023',
      '31.04.2026',
      '00.12.2026',
      '22.13.2026',
      '01.01.0000',
      '09/22/2026',
      '22.09.26',
    ]) {
      expect(parseCalendarDate(value)).toBeNull();
    }
  });
  it('blocks submitting an invalid edit without overwriting the stored ISO value', () => {
    const change = vi.fn();
    const view = render(
      <form>
        <DateInput label="День воспоминания" value="2026-09-22" onChange={change} />
      </form>,
    );
    const field = view.getByLabelText('День воспоминания') as HTMLInputElement;
    expect(field.value).toBe('22.09.2026');
    fireEvent.change(field, { target: { value: '31.02.2026' } });
    fireEvent.blur(field);
    expect(change).not.toHaveBeenCalled();
    expect(field.checkValidity()).toBe(false);
    expect(view.getByRole('alert').textContent).toContain('существующую дату');
    expect(view.getByRole('textbox', { name: 'День воспоминания' })).toBe(field);
    fireEvent.change(field, { target: { value: '28022026' } });
    fireEvent.blur(field);
    expect(change).toHaveBeenCalledWith('2026-02-28');
    expect(field.checkValidity()).toBe(true);
    expect(field.value).toBe('28.02.2026');
  });
  it('applies range constraints and propagates clearing an optional date', () => {
    const change = vi.fn();
    const view = render(
      <DateInput label="Дата" value="" min="2026-09-01" max="2026-09-30" onChange={change} />,
    );
    const field = view.getByLabelText('Дата') as HTMLInputElement;
    fireEvent.change(field, { target: { value: '01.10.2026' } });
    fireEvent.blur(field);
    expect(field.checkValidity()).toBe(false);
    expect(change).not.toHaveBeenCalled();
    fireEvent.change(field, { target: { value: '22.09.2026' } });
    expect(change).toHaveBeenLastCalledWith('2026-09-22');
    fireEvent.change(field, { target: { value: '' } });
    expect(change).toHaveBeenLastCalledWith('');
  });
  it('clears a partial entry when the user resets a filter with an already empty saved value', () => {
    const view = render(<DateInput label="Дата" value="" resetKey={0} onChange={() => {}} />);
    const field = view.getByLabelText('Дата') as HTMLInputElement;
    fireEvent.change(field, { target: { value: '31.02' } });
    fireEvent.blur(field);
    expect(field.checkValidity()).toBe(false);
    view.rerender(<DateInput label="Дата" value="" resetKey={1} onChange={() => {}} />);
    expect(field.value).toBe('');
    expect(field.checkValidity()).toBe(true);
  });
});

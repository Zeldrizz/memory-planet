// @vitest-environment jsdom
import { afterEach, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render } from '@testing-library/react';
import { parseClockTime, TimeInput } from './TimeInput';

afterEach(cleanup);
it('accepts 24-hour time and numeric mobile input without converting timezones', () => {
  expect(parseClockTime('23:59')).toBe('23:59:00');
  expect(parseClockTime('091205')).toBe('09:12:05');
  expect(parseClockTime('0000')).toBe('00:00:00');
  expect(parseClockTime('24:00')).toBeNull();
  expect(parseClockTime('09:12:60')).toBeNull();
  expect(parseClockTime('9 PM')).toBeNull();
});
it('blocks a partial time edit and reveals its disclosure instead of silently keeping the old time', () => {
  const change = vi.fn();
  const edited = vi.fn();
  const view = render(
    <details>
      <summary>Время</summary>
      <TimeInput label="Местное время" value="18:12:05" onChange={change} onEdited={edited} />
    </details>,
  );
  const field = view.getByLabelText('Местное время') as HTMLInputElement;
  fireEvent.change(field, { target: { value: '18:7' } });
  expect(change).not.toHaveBeenCalled();
  expect(edited).toHaveBeenCalledOnce();
  expect(field.checkValidity()).toBe(false);
  expect(view.container.querySelector('details')?.open).toBe(true);
  fireEvent.change(field, { target: { value: '1902' } });
  expect(change).toHaveBeenCalledWith('19:02:00');
  expect(field.checkValidity()).toBe(true);
});

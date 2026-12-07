import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { requestPosition } from './geolocation';

beforeEach(() => vi.useFakeTimers());
afterEach(() => vi.useRealTimers());
const position = {
  coords: { longitude: 69.24, latitude: 41.3, accuracy: 18 },
} as GeolocationPosition;
function harness() {
  let resolve!: PositionCallback;
  let reject!: PositionErrorCallback;
  const success = vi.fn();
  const failure = vi.fn();
  const cancel = requestPosition(
    {
      getCurrentPosition: (ok, error) => {
        resolve = ok;
        reject = error!;
      },
    },
    success,
    failure,
  );
  return { resolve, reject, success, failure, cancel };
}
test('delivers valid position once and clears its deadline', () => {
  const h = harness();
  h.resolve(position);
  h.resolve(position);
  vi.advanceTimersByTime(30000);
  expect(h.success).toHaveBeenCalledExactlyOnceWith(position);
  expect(h.failure).not.toHaveBeenCalled();
});
test.each([
  [1, 'permission_denied'],
  [2, 'position_unavailable'],
  [3, 'timeout'],
] as const)('explains browser error %s', (code, reason) => {
  const h = harness();
  h.reject({ code } as GeolocationPositionError);
  expect(h.failure).toHaveBeenCalledExactlyOnceWith(reason);
});
test('a granted permission without any provider callback has a bounded wait', () => {
  const h = harness();
  vi.advanceTimersByTime(20000);
  h.resolve(position);
  expect(h.failure).toHaveBeenCalledExactlyOnceWith('timeout');
  expect(h.success).not.toHaveBeenCalled();
});
test('cancellation fences late GPS results and the deadline', () => {
  const h = harness();
  h.cancel();
  h.resolve(position);
  h.reject({ code: 2 } as GeolocationPositionError);
  vi.advanceTimersByTime(30000);
  expect(h.success).not.toHaveBeenCalled();
  expect(h.failure).not.toHaveBeenCalled();
});
test('invalid coordinates cannot move the camera', () => {
  const h = harness();
  h.resolve({ coords: { ...position.coords, latitude: NaN } } as GeolocationPosition);
  expect(h.failure).toHaveBeenCalledExactlyOnceWith('position_unavailable');
  expect(h.success).not.toHaveBeenCalled();
});

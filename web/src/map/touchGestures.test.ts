// @vitest-environment jsdom
import { expect, test, vi } from 'vitest';
import type { Map as MapInstance } from 'maplibre-gl';
import { bindTouchGestures } from './touchGestures';

function setup(enabled = true) {
  const canvas = document.createElement('canvas');
  const handler = { isEnabled: () => enabled, disable: vi.fn(), enable: vi.fn() };
  const dispose = bindTouchGestures({
    getCanvas: () => canvas,
    touchZoomRotate: handler as unknown as MapInstance['touchZoomRotate'],
  });
  const touch = (type: string, count: number) => {
    const event = new Event(type, { bubbles: true, cancelable: true });
    Object.defineProperty(event, 'touches', { value: Array.from({ length: count }) });
    canvas.dispatchEvent(event);
    return event;
  };
  return { canvas, handler, touch, dispose };
}

test('a second finger clears the one-finger candidate before native handling', () => {
  const { canvas, handler, touch, dispose } = setup();
  canvas.addEventListener('touchstart', () => {
    if (handler.disable.mock.calls.length) {
      expect(handler.enable).toHaveBeenCalledOnce();
    }
  });
  touch('touchstart', 1);
  touch('touchend', 0);
  touch('touchstart', 1);
  expect(handler.disable).not.toHaveBeenCalled();
  const event = touch('touchstart', 2);
  expect(handler.disable).toHaveBeenCalledOnce();
  expect(handler.enable).toHaveBeenCalledOnce();
  expect(event.defaultPrevented).toBe(false);
  touch('touchmove', 2);
  touch('touchstart', 3);
  expect(handler.disable).toHaveBeenCalledOnce();
  dispose();
});

test('staggered releases and cancellation allow a fresh pinch', () => {
  const { handler, touch, dispose } = setup();
  touch('touchstart', 2);
  touch('touchend', 1);
  touch('touchstart', 2);
  touch('touchcancel', 0);
  touch('touchstart', 2);
  expect(handler.disable).toHaveBeenCalledTimes(3);
  dispose();
});

test('does not enable disabled controls or retain listeners after disposal', () => {
  const disabled = setup(false);
  disabled.touch('touchstart', 2);
  expect(disabled.handler.enable).not.toHaveBeenCalled();
  disabled.dispose();
  const active = setup();
  active.dispose();
  active.touch('touchstart', 2);
  expect(active.handler.disable).not.toHaveBeenCalled();
});

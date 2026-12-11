import { expect, test } from 'vitest';
import type { Pin } from './Globe';
import { planPinTransition, transitionFrames } from './pinTransitions';

const child = (id: string, lon: number): Pin => ({
  owner_id: 'owner',
  id,
  title: id,
  lon,
  lat: 20,
  count: 1,
});
const left = child('left', 10);
const right = child('right', 10.002);
const group: Pin = {
  id: '',
  title: '',
  type: 'cluster',
  count: 2,
  lon: 10.001,
  lat: 20,
  bounds: { west: 10, east: 10.002, south: 20, north: 20 },
};

test('children emerge from their parent while the old cluster fades without remaining clickable', () => {
  const changes = planPinTransition([group], [left, right]);
  const start = transitionFrames(changes, 0);
  expect(start[0].position).toEqual([group.lon, group.lat]);
  expect(start[1].position).toEqual([group.lon, group.lat]);
  expect(start[0].opacity).toBe(0);
  expect(start[2].interactive).toBe(false);
  const middle = transitionFrames(changes, 0.5);
  expect(middle[0].position[0]).toBeCloseTo(10.0005);
  expect(middle[1].position[0]).toBeCloseTo(10.0015);
  expect(middle.map((frame) => frame.opacity)).toEqual([0.5, 0.5, 0.5]);
  const end = transitionFrames(changes, 1);
  expect(end[0].position).toEqual([left.lon, left.lat]);
  expect(end[1].position).toEqual([right.lon, right.lat]);
  expect(end[2].opacity).toBe(0);
});

test('merging children converge on the new parent', () => {
  const changes = planPinTransition([left, right], [group]);
  const end = transitionFrames(changes, 1);
  expect(end.map((frame) => frame.position)).toEqual(Array(3).fill([group.lon, group.lat]));
  expect(end.map((frame) => frame.opacity)).toEqual([1, 0, 0]);
});

test('unchanged records stay opaque and unrelated incoming records do not fly across the map', () => {
  const other = child('unrelated', 80);
  const changes = planPinTransition([left], [left, other]);
  const start = transitionFrames(changes, 0);
  expect(start[0]).toMatchObject({ opacity: 1, position: [10, 20] });
  expect(start[1]).toMatchObject({ opacity: 0, position: [80, 20] });
});

test('an interrupted transition continues from the actual rendered position and opacity', () => {
  const partial = transitionFrames(planPinTransition([group], [left, right]), 0.4);
  const changes = planPinTransition(
    partial.map((frame) => frame.pin),
    [group],
    partial,
  );
  const resumed = transitionFrames(changes, 0);
  for (const previous of partial) {
    const frame = resumed.find((frame) => frame.pin === previous.pin)!;
    expect(frame.position).toEqual(previous.position);
    expect(frame.opacity).toBeCloseTo(previous.opacity);
  }
  const end = transitionFrames(changes, 1);
  expect(end.filter((frame) => frame.opacity === 1).map((frame) => frame.pin)).toEqual([group]);
});

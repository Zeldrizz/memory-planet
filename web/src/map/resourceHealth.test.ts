import { describe, expect, it } from 'vitest';
import { classifyMapResourceError, MapResourceHealth } from './resourceHealth';

describe('map resource health', () => {
  it('ignores a real abort but does not hide generic network or policy failures', () => {
    expect(classifyMapResourceError({ error: { name: 'AbortError' } })).toBeNull();
    expect(classifyMapResourceError({ error: { message: 'Failed to fetch' } })?.kind).toBe(
      'unknown',
    );
    expect(
      classifyMapResourceError({ error: { message: 'Blocked by Content Security Policy' } })?.kind,
    ).toBe('unknown');
  });
  it('distinguishes glyphs, sprites, tile data and renderer failures', () => {
    expect(
      classifyMapResourceError({
        error: new Error('Could not load glyph range. range: 0, 0-255'),
        tile: {},
      })?.kind,
    ).toBe('labels');
    expect(
      classifyMapResourceError({
        error: { url: 'https://map.test/sprites/basic.png', message: '500' },
      })?.kind,
    ).toBe('icons');
    expect(
      classifyMapResourceError({ error: new Error('Failed to compile fragment shader'), tile: {} })
        ?.kind,
    ).toBe('renderer');
    expect(
      classifyMapResourceError({ error: new Error('503'), sourceId: 'openmaptiles' })?.kind,
    ).toBe('tiles');
    expect(
      classifyMapResourceError({ error: new Error('Layer "missing" does not exist.') })?.kind,
    ).toBe('unknown');
  });
  it('does not claim recovery just because failed requests settled', () => {
    const health = new MapResourceHealth();
    const tile = { tileID: { key: '7' }, state: 'errored' };
    health.fail({ sourceId: 'base', tile, error: new Error('503') });
    expect(health.settle()?.kind).toBe('tiles');
    expect(health.recover({ sourceId: 'base', sourceDataType: 'idle' })?.kind).toBe('tiles');
    expect(health.recover({ sourceId: 'other', tile: { ...tile, state: 'loaded' } })?.kind).toBe(
      'tiles',
    );
    expect(
      health.recover({ sourceId: 'base', tile: { tileID: { key: '8' }, state: 'loaded' } })?.kind,
    ).toBe('tiles');
    expect(health.recover({ sourceId: 'base', tile: { ...tile, state: 'loaded' } })).toBeNull();
  });
  it('preserves another failure when one tile recovers', () => {
    const health = new MapResourceHealth();
    health.fail({
      sourceId: 'base',
      tile: { tileID: { key: '7' }, state: 'errored' },
      error: new Error('503'),
    });
    health.fail({
      sourceId: 'base',
      tile: { tileID: { key: '8' }, state: 'errored' },
      error: new Error('Could not load glyph range'),
    });
    expect(
      health.recover({ sourceId: 'base', tile: { tileID: { key: '8' }, state: 'loaded' } })?.kind,
    ).toBe('tiles');
  });
  it('forgets failed tiles only when recovered or actually unloaded from the view', () => {
    const health = new MapResourceHealth();
    const tile = { tileID: { key: '7' }, state: 'errored' };
    health.fail({ sourceId: 'base', tile, error: new Error('503') });
    tile.state = 'reloading';
    expect(health.settle()).not.toBeNull();
    tile.state = 'unloaded';
    expect(health.settle()).toBeNull();
  });
  it('does not let successful style events hide a sprite failure', () => {
    const health = new MapResourceHealth();
    health.fail({ error: { url: 'https://map.test/sprites/basic.png', message: '503' } });
    expect(health.recover({ sourceDataType: 'content' })?.kind).toBe('icons');
    expect(health.settle()?.kind).toBe('icons');
    health.clear();
    expect(health.current()).toBeNull();
  });
  it('only treats source metadata success as recovery of a source manifest', () => {
    const health = new MapResourceHealth();
    health.fail({ sourceId: 'base', error: new Error('503') });
    expect(health.recover({ sourceId: 'base', sourceDataType: 'idle' })).not.toBeNull();
    expect(health.recover({ sourceId: 'base', sourceDataType: 'metadata' })).toBeNull();
  });
});

import { describe, expect, it } from 'vitest';
import { memoryCover, previewURL } from './preview';
import type { MediaAsset } from '../../api/client';

const asset = (id: string, kind: string, roles: string[], state = 'READY') =>
  ({
    id,
    kind,
    state,
    variants: roles.map((role) => ({ id: id + '-' + role, role })),
  }) as MediaAsset;
describe('memory covers', () => {
  it('prefers the first photo to an earlier video, and uses its thumbnail', () => {
    const media = [
      asset('video', 'VIDEO', ['POSTER']),
      asset('photo', 'IMAGE', ['DISPLAY', 'THUMBNAIL']),
      asset('later', 'IMAGE', ['THUMBNAIL']),
    ];
    expect(memoryCover(media)).toEqual({ asset_id: 'photo', variant_id: 'photo-THUMBNAIL' });
  });
  it('uses a poster for video-only memories and skips unfinished or unavailable previews', () => {
    expect(
      memoryCover([
        asset('pending', 'IMAGE', ['THUMBNAIL'], 'PROCESSING'),
        asset('video', 'VIDEO', ['POSTER']),
      ]),
    ).toEqual({ asset_id: 'video', variant_id: 'video-POSTER' });
    expect(
      memoryCover([asset('audio', 'AUDIO', ['AUDIO']), asset('video', 'VIDEO', ['PLAYBACK'])]),
    ).toBeUndefined();
  });
  it('keeps preview content on the authenticated API path', () => {
    expect(previewURL({ asset_id: 'photo', variant_id: 'small' })).toBe(
      '/api/v1/media/photo/variants/small/content',
    );
    expect(previewURL({ asset_id: '../photo', variant_id: 'small?x' })).toContain(
      '..%2Fphoto/variants/small%3Fx/content',
    );
  });
});

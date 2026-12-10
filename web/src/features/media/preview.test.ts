import { describe, expect, it } from 'vitest';
import { previewURL } from './preview';

const owner = '00000000-0000-4000-8000-000000000001';

describe('authenticated cover URLs', () => {
  it('routes by the storage owner supplied with the cover', () => {
    expect(previewURL({ owner_id: owner, asset_id: 'photo', variant_id: 'small' })).toBe(
      '/api/v1/media/photo/variants/small/content?owner_id=' + owner,
    );
    const otherOwner = '00000000-0000-4000-8000-000000000002';
    expect(previewURL({ owner_id: otherOwner, asset_id: 'photo', variant_id: 'small' })).toBe(
      '/api/v1/media/photo/variants/small/content?owner_id=' + otherOwner,
    );
  });

  it('encodes resource identifiers without changing the owner query', () => {
    expect(previewURL({ owner_id: owner, asset_id: '../photo', variant_id: 'small?x' })).toBe(
      '/api/v1/media/..%2Fphoto/variants/small%3Fx/content?owner_id=' + owner,
    );
  });

  it('rejects a missing owner rather than requesting the current account shard', () => {
    expect(() => previewURL({ owner_id: '', asset_id: 'photo', variant_id: 'small' })).toThrow();
  });
});

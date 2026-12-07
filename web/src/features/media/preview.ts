import type { MediaAsset } from '../../api/client';

export interface Preview {
  asset_id: string;
  variant_id: string;
}

export function previewURL(preview: Preview): string {
  return (
    '/api/v1/media/' +
    encodeURIComponent(preview.asset_id) +
    '/variants/' +
    encodeURIComponent(preview.variant_id) +
    '/content'
  );
}

export function memoryCover(assets: MediaAsset[]): Preview | undefined {
  for (const kind of ['IMAGE', 'VIDEO']) {
    for (const asset of assets) {
      if (asset.state !== 'READY' || asset.kind !== kind) {
        continue;
      }
      const roles = kind === 'IMAGE' ? ['THUMBNAIL', 'DISPLAY'] : ['POSTER'];
      for (const role of roles) {
        const variant = asset.variants.find((item) => item.role === role);
        if (variant) {
          return { asset_id: asset.id, variant_id: variant.id };
        }
      }
    }
  }
  return undefined;
}

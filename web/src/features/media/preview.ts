import type { MapPreview } from '../../api/client';
import { ownedPath } from '../../api/owner';

export type Preview = MapPreview;

export function previewURL(preview: Preview): string {
  return ownedPath(
    '/api/v1/media/' +
      encodeURIComponent(preview.asset_id) +
      '/variants/' +
      encodeURIComponent(preview.variant_id) +
      '/content',
    preview.owner_id,
  );
}

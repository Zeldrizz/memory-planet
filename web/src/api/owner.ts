export interface ResourceRef {
  readonly id: string;
  readonly owner_id: string;
}

export function resourceKey(resource: ResourceRef): string {
  if (!resource.id || !resource.owner_id) {
    throw new TypeError('Resource ID and storage owner required');
  }
  return encodeURIComponent(resource.owner_id) + '/' + encodeURIComponent(resource.id);
}

// The owner selects the authoritative shard; the server still checks access.
// Never omit it for an existing resource and silently use the reader's shard.
export function ownedPath(path: string, ownerID: string): string {
  if (!ownerID) {
    throw new TypeError('Storage owner required for resource URL');
  }
  const split = path.indexOf('?');
  const pathname = split < 0 ? path : path.slice(0, split);
  const query = new URLSearchParams(split < 0 ? '' : path.slice(split + 1));
  query.set('owner_id', ownerID);
  return pathname + '?' + query;
}

import { api, type Memory, type Operation } from '../../api/client';
import { ownedPath } from '../../api/owner';

export function removeMemoryFromAlbum(memory: Memory, albumID: string) {
  return api<Memory | Operation>(ownedPath('/memories/' + memory.id, memory.owner_id), {
    method: 'PATCH',
    version: { kind: 'memory', id: memory.id, value: memory.version },
    body: { collection_ids: memory.collection_ids.filter((id) => id !== albumID) },
  });
}

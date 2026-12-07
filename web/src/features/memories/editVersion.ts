import { APIError, type Memory } from '../../api/client';

function editableContent(memory: Memory) {
  const location = memory.location;
  const capture = memory.capture_time;
  return JSON.stringify([
    memory.state,
    memory.title,
    memory.body_markdown,
    memory.category_id,
    [...memory.tag_ids].sort(),
    [...memory.collection_ids].sort(),
    location
      ? [location.lon, location.lat, location.source, location.place_label, location.accuracy_m]
      : null,
    capture
      ? [
          capture.local,
          capture.utc,
          capture.timezone,
          capture.offset_minutes,
          capture.timezone_status,
          capture.precision,
          capture.source,
        ]
      : null,
  ]);
}

// Completing a background attachment changes the memory version. An edit may
// use that newer version only if none of the editable content changed elsewhere.
export function memoryEditVersion(original: Memory, current: Memory): number {
  if (
    original.id !== current.id ||
    original.owner_id !== current.owner_id ||
    editableContent(original) !== editableContent(current)
  ) {
    throw new APIError(409, 'version_conflict');
  }
  return current.version;
}

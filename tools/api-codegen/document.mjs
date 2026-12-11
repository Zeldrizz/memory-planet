import { JSON_SCHEMA, load } from 'js-yaml';

const methods = new Set(['get', 'put', 'post', 'delete', 'patch', 'head', 'options', 'trace']);
const object = (value) => value !== null && typeof value === 'object' && !Array.isArray(value);

function checkReferences(document) {
  const visit = (value) => {
    if (Array.isArray(value)) {
      value.forEach(visit);
      return;
    }
    if (!object(value)) return;
    if ('$ref' in value) {
      const reference = value.$ref;
      if (typeof reference !== 'string' || !reference.startsWith('#/')) {
        throw new Error('Public API references must be local JSON pointers');
      }
      let target = document;
      for (const segment of reference.slice(2).split('/')) {
        const key = segment.replaceAll('~1', '/').replaceAll('~0', '~');
        if (!object(target) || !Object.hasOwn(target, key)) {
          throw new Error(`Unknown public API reference: ${reference}`);
        }
        target = target[key];
      }
    }
    Object.values(value).forEach(visit);
  };
  visit(document);
}

// The public document is self-contained. Private service contracts remain
// separate and are not accidentally published by resolving arbitrary files.
export function parsePublicDocument(source) {
  const document = load(source, { schema: JSON_SCHEMA });
  if (
    !object(document) ||
    document.openapi !== '3.1.1' ||
    !object(document.paths) ||
    !object(document.components?.schemas)
  ) {
    throw new Error('Expected a complete OpenAPI 3.1.1 public document');
  }
  const identifiers = new Set();
  for (const [path, item] of Object.entries(document.paths)) {
    if (!path.startsWith('/api/v1/') || !object(item)) {
      throw new Error('Only public /api/v1 paths belong in the client contract');
    }
    for (const [method, operation] of Object.entries(item)) {
      if (!methods.has(method)) continue;
      if (
        !object(operation) ||
        typeof operation.operationId !== 'string' ||
        !operation.operationId ||
        identifiers.has(operation.operationId)
      ) {
        throw new Error(`Missing or duplicate operationId: ${method.toUpperCase()} ${path}`);
      }
      identifiers.add(operation.operationId);
      for (const key of ['x-idempotency', 'x-retry-policy']) {
        if (typeof operation[key] !== 'string' || !operation[key].trim()) {
          throw new Error(`Missing ${key}: ${operation.operationId}`);
        }
      }
      if (!Array.isArray(operation['x-scenarios']) || !operation['x-scenarios'].length) {
        throw new Error(`Missing x-scenarios: ${operation.operationId}`);
      }
    }
  }
  checkReferences(document);
  return document;
}

export function renderPublicDocument(source) {
  return JSON.stringify(parsePublicDocument(source), null, 2) + '\n';
}

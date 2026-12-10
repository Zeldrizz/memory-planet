import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { parsePublicDocument, renderPublicDocument } from './document.mjs';

const source = readFileSync(new URL('../../api/web-bff.openapi.yaml', import.meta.url), 'utf8');
const document = parsePublicDocument(source);
const methods = new Set(['get', 'put', 'post', 'delete', 'patch', 'head', 'options', 'trace']);

test('generated public JSON matches YAML byte for byte', () => {
  assert.equal(
    readFileSync(new URL('../../api/openapi.json', import.meta.url), 'utf8'),
    renderPublicDocument(source),
  );
});

test('every actual public BFF route has exactly one documented operation', () => {
  const routes = JSON.parse(
    readFileSync(new URL('../../services/web-bff/internal/transport/routes.json', import.meta.url)),
  );
  const actual = routes.map((route) => `${route.method} ${route.path}`).sort();
  const specified = Object.entries(document.paths)
    .flatMap(([path, item]) =>
      Object.keys(item)
        .filter((method) => methods.has(method))
        .map((method) => `${method.toUpperCase()} ${path}`),
    )
    .sort();
  assert.deepEqual(specified, actual);
});

test('archive and album features survive conversion to the canonical contract', () => {
  for (const path of [
    '/api/v1/archives/exports',
    '/api/v1/archives/exports/{id}',
    '/api/v1/archives/exports/{id}/content',
    '/api/v1/archives/imports',
    '/api/v1/archives/imports/{id}',
    '/api/v1/archives/imports/{id}/items',
    '/api/v1/archives/imports/{id}/apply',
    '/api/v1/archives/imports/{id}/cancel',
  ])
    assert.ok(document.paths[path], path);
  for (const name of [
    'AlbumMember',
    'Export',
    'Import',
    'ImportInput',
    'ImportItem',
    'ImportPage',
    'TrashMemory',
  ]) {
    assert.ok(document.components.schemas[name], name);
  }
  assert.ok(document.components.schemas.Memory.properties.created_by);
  assert.ok(document.components.schemas.LibraryInput.properties.members);
  assert.ok(document.components.schemas.StorageUsage.required.includes('temporary_archive_bytes'));
});

test('owner routing, privacy receipts and upload integrity remain explicit', () => {
  for (const path of [
    '/api/v1/memories/{id}',
    '/api/v1/memories/{id}/activity',
    '/api/v1/media/{id}/original',
    '/api/v1/media/{id}/variants/{variant_id}/content',
  ]) {
    const owner = document.paths[path].get.parameters.find((value) => value.name === 'owner_id');
    assert.equal(owner?.required, true, path);
    assert.equal(owner.schema.format, 'uuid');
  }
  assert.equal(
    document.paths['/api/v1/memories/{id}'].patch.responses['202'].headers.Location.required,
    true,
  );
  assert.equal(
    document.paths['/api/v1/collections/{id}'].patch.responses['202'].headers.Location.required,
    true,
  );
  assert.ok(document.components.schemas.UploadInput.required.includes('expected_sha256'));
  assert.ok(document.components.schemas.ImportInput.required.includes('expected_sha256'));
  assert.equal(
    document.components.schemas.Completion.properties.parts.items.$ref,
    '#/components/schemas/CompletedPart',
  );
  assert.equal(
    document.paths['/api/v1/media/{id}/original'].head.responses.default.$ref,
    '#/components/responses/HeadError',
  );
  assert.equal(document.paths['/api/v1/media/{id}/original'].head.responses['206'], undefined);
  assert.ok(document.paths['/api/v1/media/{id}/original'].get.responses['416']);
});

test('source mistakes fail before generated files are written', () => {
  assert.throws(
    () => parsePublicDocument('openapi: 3.1.1\nopenapi: 3.1.1'),
    /duplicated mapping key/,
  );
  assert.throws(() => parsePublicDocument('openapi: 3.1.1'), /complete OpenAPI/);
  const invalid = structuredClone(document);
  invalid.components.schemas.Broken = { $ref: '#/components/schemas/Missing' };
  assert.throws(() => parsePublicDocument(JSON.stringify(invalid)), /Unknown public API reference/);
  invalid.components.schemas.Broken.$ref = 'private.yaml#/components/schemas/Hidden';
  assert.throws(() => parsePublicDocument(JSON.stringify(invalid)), /local JSON pointers/);
  delete invalid.components.schemas.Broken;
  invalid.paths['/api/v1/memories'].get.operationId =
    invalid.paths['/api/v1/map/config'].get.operationId;
  assert.throws(() => parsePublicDocument(JSON.stringify(invalid)), /duplicate operationId/);
});

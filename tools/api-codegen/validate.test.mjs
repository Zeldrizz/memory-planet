import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { test } from 'node:test';
import { observeAPI, validateRequest, validateResponse } from './validate.mjs';

test('bodyless API responses validate the status without requesting a nonexistent body', async () => {
  const page = new EventEmitter(),
    finish = observeAPI(page);
  page.emit('response', {
    url: () => 'http://localhost/api/v1/tags/00000000-0000-4000-8000-000000000001',
    status: () => 204,
    headers: () => ({ 'content-type': 'application/json' }),
    request: () => ({ method: () => 'DELETE' }),
    json: async () => {
      throw new Error('body must not be read');
    },
  });
  const result = await finish();
  assert.equal(result.bodyless_responses, 1);
  assert.equal(result.unavailable_bodies, 0);
  assert.deepEqual(result.operations, ['deleteTagsId']);
});

test('a missing document body is recorded as an evidence gap, not success', async () => {
  const page = new EventEmitter(),
    finish = observeAPI(page);
  page.emit('response', {
    url: () => 'http://localhost/api/v1/tags',
    status: () => 200,
    headers: () => ({ 'content-type': 'application/json' }),
    request: () => ({ method: () => 'GET' }),
    json: async () => {
      throw new Error('No data found for resource with given identifier');
    },
  });
  const result = await finish();
  assert.equal(result.unavailable_bodies, 1);
  assert.equal(result.responses, 0);
  assert.deepEqual(result.operations, []);
});

test('memory lists accept summaries and reject full record payloads', () => {
  const item = {
    id: '00000000-0000-4000-8000-000000000001',
    owner_id: '00000000-0000-4000-8000-000000000002',
    created_by: null,
    creator_name: '',
    title: 'На реке',
    body_excerpt: 'Краткое описание',
    version: 1,
    state: 'PUBLISHED',
    location: null,
    created_at: '2026-01-02T03:04:05Z',
  };
  const validate = (row) =>
    validateResponse('GET', '/api/v1/memories', 200, 'application/json', { items: [row] });
  assert.doesNotThrow(() => validate(item));
  assert.throws(
    () => validate({ ...item, body_markdown: 'Full private body', media: [] }),
    /additional properties/,
  );
  assert.throws(() => validate({ ...item, body_excerpt: 'Я'.repeat(281) }), /280/);
});

test('cluster cover pages reject full summaries and more than one initial map cover', () => {
  const cover = {
    owner_id: '00000000-0000-4000-8000-000000000003',
    asset_id: '00000000-0000-4000-8000-000000000001',
    variant_id: '00000000-0000-4000-8000-000000000002',
  };
  const validate = (items) =>
    validateResponse('POST', '/api/v1/map/clusters/previews', 200, 'application/json', { items });
  assert.doesNotThrow(() => validate([cover]));
  const { owner_id, ...unroutable } = cover;
  assert.throws(() => validate([unroutable]), /owner_id/);
  assert.throws(() => validate([{ ...cover, owner_id: 'not-a-uuid' }]), /uuid/);
  assert.throws(
    () => validate([{ ...cover, body_excerpt: 'Not a cover field' }]),
    /additional properties/,
  );
  assert.throws(() => validate(Array.from({ length: 101 }, () => cover)), /100/);
  const map = (previews) =>
    validateResponse('GET', '/api/v1/map/memories', 200, 'application/json', {
      items: [
        {
          type: 'cluster',
          lon: 1,
          lat: 2,
          count: 2,
          bounds: { west: 1, south: 2, east: 1, north: 2 },
          cluster_token: 'signed-cell',
          previews,
        },
      ],
      viewport_id: 'test',
      clustering_version: 'grid-v1',
      truncated: false,
    });
  assert.doesNotThrow(() => map([cover]));
  assert.throws(() => map([cover, cover]), /1/);
});

test('administrative audit uses immutable UUIDs and opaque continuation', () => {
  const actor = '00000000-0000-4000-8000-000000000001';
  const item = {
    id: actor,
    actor_id: actor,
    target_id: '',
    action: 'quota.default',
    reason: 'Лимит',
    previous_limit_bytes: 0,
    limit_bytes: 1024,
    created_at: '2026-01-02T03:04:05Z',
  };
  const validate = (body) =>
    validateResponse('GET', '/api/v1/admin/audit', 200, 'application/json', body);
  assert.doesNotThrow(() => validate({ items: [item], next_cursor: 'signed.cursor.value' }));
  assert.throws(() => validate({ items: [{ ...item, id: 1 }] }), /string/);
  assert.throws(() => validate({ items: [item], next_cursor: 1 }), /string/);
  assert.throws(() => validate({ items: [{ ...item, LocalID: 1 }] }), /additional properties/);
});

test('map points require an owner-qualified reference and clusters require their expansion token', () => {
  const point = {
    type: 'pin',
    id: '00000000-0000-4000-8000-000000000001',
    owner_id: '00000000-0000-4000-8000-000000000002',
    lon: 69.25,
    lat: 41.31,
    count: 1,
    bounds: { west: 69.25, east: 69.25, south: 41.31, north: 41.31 },
  };
  const validate = (item) =>
    validateResponse('GET', '/api/v1/map/memories', 200, 'application/json', {
      items: [item],
      viewport_id: 'map',
      clustering_version: 'grid-v1',
      truncated: false,
    });
  assert.doesNotThrow(() => validate(point));
  const { owner_id, ...withoutOwner } = point;
  assert.throws(() => validate(withoutOwner), /owner_id/);
  const cluster = {
    type: 'cluster',
    lon: point.lon,
    lat: point.lat,
    count: 2,
    bounds: point.bounds,
    cluster_token: 'signed-expansion-scope',
  };
  assert.doesNotThrow(() => validate(cluster));
  const { cluster_token, ...withoutToken } = cluster;
  assert.throws(() => validate(withoutToken), /cluster_token/);
});

test('new media and archive requests require the full initial SHA-256', () => {
  for (const path of [
    '/api/v1/memories/00000000-0000-4000-8000-000000000001/uploads',
    '/api/v1/archives/imports',
  ]) {
    const body = { filename: 'source.bin', expected_bytes: 128, expected_sha256: 'a'.repeat(64) };
    const validate = (value) =>
      validateRequest('POST', path, 'application/json; charset=utf-8', value);
    assert.doesNotThrow(() => validate(body));
    const { expected_sha256, ...missing } = body;
    assert.equal(expected_sha256.length, 64);
    assert.throws(() => validate(missing), /expected_sha256/);
    assert.throws(() => validate({ ...body, expected_sha256: '' }), /pattern/);
    assert.throws(() => validate({ ...body, expected_sha256: 'A'.repeat(64) }), /pattern/);
    assert.throws(() => validate(undefined), /Missing request body/);
  }
});

test('the observer validates the request actually accepted by the server', async () => {
  const page = new EventEmitter(),
    finish = observeAPI(page);
  const path = '/api/v1/memories/00000000-0000-4000-8000-000000000001/uploads';
  page.emit('response', {
    url: () => 'http://localhost' + path,
    status: () => 201,
    headers: () => ({ 'content-type': 'application/json' }),
    request: () => ({
      method: () => 'POST',
      headers: () => ({ 'content-type': 'application/json' }),
      postData: () => '{}',
      postDataJSON: () => ({ filename: 'source.bin', expected_bytes: 128 }),
    }),
    json: async () => {
      throw new Error('must fail request validation first');
    },
  });
  await assert.rejects(finish(), /request.*expected_sha256/);
});

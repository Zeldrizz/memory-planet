import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { test } from 'node:test'
import { observeAPI } from './validate.mjs'

test('bodyless API responses validate the status without requesting a nonexistent body', async () => {
  const page = new EventEmitter(), finish = observeAPI(page)
  page.emit('response', {
    url: () => 'http://localhost/api/v1/tags/00000000-0000-4000-8000-000000000001',
    status: () => 204, headers: () => ({ 'content-type': 'application/json' }),
    request: () => ({ method: () => 'DELETE' }),
    json: async () => { throw new Error('body must not be read') },
  })
  const result = await finish()
  assert.equal(result.bodyless_responses, 1)
  assert.equal(result.unavailable_bodies, 0)
  assert.deepEqual(result.operations, ['deleteTagsId'])
})

test('a missing document body is recorded as an evidence gap, not success', async () => {
  const page = new EventEmitter(), finish = observeAPI(page)
  page.emit('response', {
    url: () => 'http://localhost/api/v1/tags', status: () => 200,
    headers: () => ({ 'content-type': 'application/json' }), request: () => ({ method: () => 'GET' }),
    json: async () => { throw new Error('No data found for resource with given identifier') },
  })
  const result = await finish()
  assert.equal(result.unavailable_bodies, 1)
  assert.equal(result.responses, 0)
  assert.deepEqual(result.operations, [])
})

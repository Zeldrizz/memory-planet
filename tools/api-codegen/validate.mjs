// Validate real API responses without recording private bodies or credentials.
import { readFileSync } from 'node:fs'
import Ajv2020 from 'ajv/dist/2020.js'
import addFormats from 'ajv-formats'

const document = JSON.parse(readFileSync(new URL('../../api/openapi.json', import.meta.url)))
const ajv = new Ajv2020({ strict: false, allErrors: true })
addFormats(ajv)
ajv.addFormat('binary', true)
ajv.addSchema({ $id: 'memoryplanet-api', components: document.components })
const routes = Object.entries(document.paths).map(([path, methods]) => ({
  path, methods, pattern: new RegExp('^' + path.replace(/[.*+?^$()|[\]\\]/g, '\\$&').replace(/\{\w+\}/g, '[^/]+') + '$'),
})).sort((a, b) => Number(a.path.includes('{')) - Number(b.path.includes('{')))
const compiled = new Map()
function dereference(value) {
  return value?.$ref ? value.$ref.slice(2).split('/').reduce((out, key) => out[key], document) : value
}

export function validateResponse(method, path, status, contentType, body) {
  const route = routes.find(route => route.pattern.test(path))
  const operation = route?.methods[method.toLowerCase()]
  if (!operation) throw new Error(`Undocumented API operation: ${method} ${route?.path ?? '[unmatched path]'}`)
  const response = dereference(operation.responses[String(status)] ?? operation.responses.default)
  if (!response) throw new Error(`Undocumented status ${status} for ${operation.operationId}`)
  if (status === 204 || status === 304 || method === 'HEAD') return operation.operationId
  const schema = response.content?.[contentType.split(';')[0]]?.schema
  if (!schema) throw new Error(`Unexpected media type ${contentType} for ${operation.operationId} ${status}`)
  const key = `${operation.operationId}:${status}:${contentType}`
  if (!compiled.has(key)) {
    // Reference local components from the separately registered canonical schema.
    const encoded = JSON.stringify(schema).replaceAll('"#/components/', '"memoryplanet-api#/components/')
    compiled.set(key, ajv.compile(JSON.parse(encoded)))
  }
  const validate = compiled.get(key)
  if (!validate(body)) {
    const fields = validate.errors.map(error => `${error.instancePath || '/'} ${error.message}`).join('; ')
    throw new Error(`${operation.operationId} ${status}: ${fields}`)
  }
  return operation.operationId
}

export function observeAPI(page) {
  const pending = new Set(), failures = [], checked = new Set()
  let responses = 0, bodylessResponses = 0, unavailableBodies = 0
  page.on('response', response => {
    const url = new URL(response.url())
    const bodyless = response.status() === 204 || response.status() === 304 || response.request().method() === 'HEAD'
    if (!url.pathname.startsWith('/api/v1/') || (!bodyless && !response.headers()['content-type']?.includes('json'))) return
    const work = (async () => {
      try {
        if (bodyless) {
          checked.add(validateResponse(response.request().method(), url.pathname, response.status(), response.headers()['content-type'] ?? '', undefined))
          bodylessResponses++
          return
        }
        const body = await response.json()
        checked.add(validateResponse(response.request().method(), url.pathname, response.status(), response.headers()['content-type'], body))
        responses++
      } catch (error) {
        // Chromium discards bodies when a document navigates away. Report that
        // evidence gap separately; it is not a response-schema violation.
        if (error.message.includes('No data found for resource with given identifier') || error.message.includes('No resource with given identifier')) unavailableBodies++
        else failures.push(error.message)
      }
    })()
    pending.add(work)
    void work.finally(() => pending.delete(work))
  })
  return async () => {
    await Promise.all(pending)
    if (failures.length) throw new Error('API contract failures: ' + [...new Set(failures)].join(' | '))
    return { responses, bodyless_responses: bodylessResponses, unavailable_bodies: unavailableBodies, operations: [...checked].sort() }
  }
}

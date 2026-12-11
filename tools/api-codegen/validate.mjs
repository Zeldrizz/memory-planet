// Validate real API exchanges without recording private bodies or credentials.
import { readFileSync } from 'node:fs';
import Ajv2020 from 'ajv/dist/2020.js';
import addFormats from 'ajv-formats';

const document = JSON.parse(readFileSync(new URL('../../api/openapi.json', import.meta.url)));
const ajv = new Ajv2020({ strict: false, allErrors: true });
addFormats(ajv);
ajv.addFormat('binary', true);
ajv.addSchema({ $id: 'memoryplanet-api', components: document.components });
const routes = Object.entries(document.paths)
  .map(([path, methods]) => ({
    path,
    methods,
    pattern: new RegExp(
      '^' + path.replace(/[.*+?^$()|[\]\\]/g, '\\$&').replace(/\{\w+\}/g, '[^/]+') + '$',
    ),
  }))
  .sort((a, b) => Number(a.path.includes('{')) - Number(b.path.includes('{')));
const compiled = new Map();
function dereference(value) {
  return value?.$ref
    ? value.$ref
        .slice(2)
        .split('/')
        .reduce((out, key) => out[key], document)
    : value;
}

function operationFor(method, path) {
  const route = routes.find((route) => route.pattern.test(path));
  const operation = route?.methods[method.toLowerCase()];
  if (!operation)
    throw new Error(`Undocumented API operation: ${method} ${route?.path ?? '[unmatched path]'}`);
  return operation;
}

function validateBody(key, label, schema, body) {
  if (!compiled.has(key)) {
    const encoded = JSON.stringify(schema).replaceAll(
      '"#/components/',
      '"memoryplanet-api#/components/',
    );
    compiled.set(key, ajv.compile(JSON.parse(encoded)));
  }
  const validate = compiled.get(key);
  if (!validate(body)) {
    const fields = validate.errors
      .map((error) => `${error.instancePath || '/'} ${error.message}`)
      .join('; ');
    throw new Error(`${label}: ${fields}`);
  }
}

export function validateRequest(method, path, contentType, body) {
  const operation = operationFor(method, path);
  const request = dereference(operation.requestBody);
  if (body === undefined) {
    if (request?.required) throw new Error(`Missing request body for ${operation.operationId}`);
    return operation.operationId;
  }
  const mediaType = contentType.split(';')[0];
  const schema = request?.content?.[mediaType]?.schema;
  if (!schema)
    throw new Error(`Unexpected request media type ${contentType} for ${operation.operationId}`);
  validateBody(
    `${operation.operationId}:request:${mediaType}`,
    `${operation.operationId} request`,
    schema,
    body,
  );
  return operation.operationId;
}

export function validateResponse(method, path, status, contentType, body) {
  const operation = operationFor(method, path);
  const response = dereference(operation.responses[String(status)] ?? operation.responses.default);
  if (!response) throw new Error(`Undocumented status ${status} for ${operation.operationId}`);
  if (status === 204 || status === 304 || method === 'HEAD') return operation.operationId;
  const schema = response.content?.[contentType.split(';')[0]]?.schema;
  if (!schema)
    throw new Error(`Unexpected media type ${contentType} for ${operation.operationId} ${status}`);
  validateBody(
    `${operation.operationId}:${status}:${contentType}`,
    `${operation.operationId} ${status}`,
    schema,
    body,
  );
  return operation.operationId;
}

export function observeAPI(page) {
  const pending = new Set();
  const failures = [];
  const checked = new Set();
  let requests = 0;
  let responses = 0;
  let bodylessResponses = 0;
  let unavailableBodies = 0;
  page.on('response', (response) => {
    const url = new URL(response.url());
    const bodyless =
      response.status() === 204 ||
      response.status() === 304 ||
      response.request().method() === 'HEAD';
    if (
      !url.pathname.startsWith('/api/v1/') ||
      (!bodyless && !response.headers()['content-type']?.includes('json'))
    )
      return;
    const work = (async () => {
      try {
        // Negative tests may intentionally submit invalid input. Check bodies
        // that the server accepted, without saving their content or credentials.
        const request = response.request();
        if (response.status() < 400 && request.postDataJSON) {
          const payload = request.postData() === null ? undefined : request.postDataJSON();
          validateRequest(
            request.method(),
            url.pathname,
            request.headers()['content-type'] ?? '',
            payload,
          );
          requests++;
        }
        if (bodyless) {
          checked.add(
            validateResponse(
              response.request().method(),
              url.pathname,
              response.status(),
              response.headers()['content-type'] ?? '',
              undefined,
            ),
          );
          bodylessResponses++;
          return;
        }
        const body = await response.json();
        checked.add(
          validateResponse(
            response.request().method(),
            url.pathname,
            response.status(),
            response.headers()['content-type'],
            body,
          ),
        );
        responses++;
      } catch (error) {
        // Chromium discards bodies when a document navigates away. Report that
        // evidence gap separately; it is not a response-schema violation.
        if (
          error.message.includes('No data found for resource with given identifier') ||
          error.message.includes('No resource with given identifier')
        )
          unavailableBodies++;
        else failures.push(error.message);
      }
    })();
    pending.add(work);
    void work.finally(() => pending.delete(work));
  });
  return async () => {
    await Promise.all(pending);
    if (failures.length)
      throw new Error('API contract failures: ' + [...new Set(failures)].join(' | '));
    return {
      requests,
      responses,
      bodyless_responses: bodylessResponses,
      unavailable_bodies: unavailableBodies,
      operations: [...checked].sort(),
    };
  };
}

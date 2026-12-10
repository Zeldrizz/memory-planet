import { readFile, writeFile } from 'node:fs/promises';
import { renderPublicDocument } from './document.mjs';

const arguments_ = process.argv.slice(2);
if (arguments_.length > 1 || (arguments_.length === 1 && arguments_[0] !== '--check')) {
  throw new Error('Usage: node generate.mjs [--check]');
}
const source = new URL('../../api/web-bff.openapi.yaml', import.meta.url);
const target = new URL('../../api/openapi.json', import.meta.url);
const rendered = renderPublicDocument(await readFile(source, 'utf8'));
if (arguments_[0] === '--check') {
  const current = await readFile(target, 'utf8');
  if (current !== rendered) {
    throw new Error('api/openapi.json is stale; run npm --prefix tools/api-codegen run generate');
  }
  console.log('Public OpenAPI JSON matches its YAML source');
} else {
  await writeFile(target, rendered);
  console.log('Generated api/openapi.json from api/web-bff.openapi.yaml');
}

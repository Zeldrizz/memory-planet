// Exercise the actual built SPA and signed S3 upload with real issued session cookies.
// The parent fixture provides loopback addresses and ephemeral credentials on stdin.
import assert from 'node:assert/strict';
import { chromium } from 'playwright';
import { createHash } from 'node:crypto';
import { observeAPI } from '../../tools/api-codegen/validate.mjs';
let input = '';
for await (const chunk of process.stdin) input += chunk;
const fixture = JSON.parse(input);
const origin = new URL(fixture.origin);
assert.equal(origin.protocol, 'http:');
assert.ok(['127.0.0.1', 'localhost'].includes(origin.hostname));
const browser = await chromium.launch({
  executablePath: process.env.CHROME_PATH ?? '/usr/bin/google-chrome',
  headless: true,
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
try {
  const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
  await context.addCookies(fixture.cookies);
  const page = await context.newPage();
  const finishContract = observeAPI(page);
  const uploadDigests = [];
  page.setDefaultTimeout(20000);
  const failures = [];
  const ownerRequests = [];
  const httpFailures = [];
  const failedResponses = [];
  await page.addInitScript(() => {
    window.__csp = [];
    document.addEventListener('securitypolicyviolation', (event) => {
      let origin;
      try {
        origin = new URL(event.blockedURI).origin;
      } catch {
        origin = event.blockedURI;
      }
      window.__csp.push({ directive: event.effectiveDirective, origin });
    });
  });
  page.on('pageerror', (error) => failures.push(error.message));
  page.on('request', (request) => {
    const url = new URL(request.url());
    if (
      url.pathname === '/api/v1/memories/' + fixture.memory_id ||
      url.pathname.startsWith('/api/v1/memories/' + fixture.memory_id + '/')
    ) {
      if (request.method() === 'POST' && url.pathname.endsWith('/uploads')) {
        uploadDigests.push(request.postDataJSON().expected_sha256);
      }
      ownerRequests.push({
        path: url.pathname,
        owner: url.searchParams.get('owner_id'),
        method: request.method(),
      });
    }
  });
  page.on('response', (response) => {
    const url = new URL(response.url());
    if (
      url.origin === fixture.origin &&
      url.pathname.startsWith('/api/v1/') &&
      response.status() >= 400
    ) {
      failedResponses.push(response.request());
      httpFailures.push({
        path: url.pathname,
        status: response.status(),
        request_id: response.headers()['x-request-id'],
      });
    }
  });
  await page.goto(fixture.origin, { waitUntil: 'domcontentloaded' });
  await page.locator('.memory-list-open').filter({ hasText: fixture.title }).click();
  const panel = page.getByRole('region', { name: 'Воспоминание', exact: true });
  await panel.getByRole('heading', { name: fixture.title, exact: true }).waitFor();
  await panel.getByRole('button', { name: 'Редактировать', exact: true }).click();
  await panel.getByLabel('Название', { exact: true }).fill('Edited in actual shared browser');
  const patch = page.waitForResponse(
    (response) =>
      response.request().method() === 'PATCH' &&
      new URL(response.url()).pathname === '/api/v1/memories/' + fixture.memory_id,
  );
  await panel.getByRole('button', { name: 'Сохранить изменения', exact: true }).click();
  const edited = await patch;
  assert.ok([200, 202].includes(edited.status()));
  const editResult = await edited.json();
  assert.equal(editResult.id, fixture.memory_id);
  if (edited.status() === 202) {
    assert.equal(editResult.owner, 'memories');
    assert.equal(editResult.effective, true);
    assert.ok(['APPLIED_PENDING_JOURNAL', 'DURABLE'].includes(editResult.privacy_state));
    const operation = await page.request.get(
      fixture.origin + '/api/v1/operations/' + editResult.operation_id + '?owner=memories',
    );
    assert.equal(operation.status(), 200);
    assert.equal((await operation.json()).operation_id, editResult.operation_id);
  } else {
    assert.equal(editResult.owner_id, fixture.owner_id);
  }
  await panel
    .getByRole('heading', { name: 'Edited in actual shared browser', exact: true })
    .waitFor();
  await panel.locator('.memory-details > summary').click();
  await panel.getByRole('heading', { name: 'История изменений', exact: true }).waitFor();
  await panel.locator('.memory-history li').first().waitFor();
  assert.ok(await panel.locator('.media-image img').count());
  await page.waitForFunction(() =>
    [...document.querySelectorAll('.memory-panel .media-image img')].some(
      (image) => image.complete && image.naturalWidth > 0,
    ),
  );
  await panel.getByRole('button', { name: 'Изменить материалы', exact: true }).click();
  await panel.getByLabel('Файлы воспоминания', { exact: true }).setInputFiles({
    name: 'actual-browser.png',
    mimeType: 'image/png',
    buffer: Buffer.from(fixture.image, 'base64'),
  });
  try {
    await page.waitForFunction(
      () => document.querySelectorAll('.memory-panel .media-image').length === 2,
      null,
      { timeout: 75000 },
    );
  } catch (error) {
    console.log(
      JSON.stringify({
        stage: 'actual_browser_upload_diagnostic',
        httpFailures,
        state: await page.evaluate(() => ({
          csp: window.__csp,
          images: document.querySelectorAll('.memory-panel .media-image').length,
          alerts: [...document.querySelectorAll('[role=alert]')].map((element) =>
            element.textContent.slice(0, 400),
          ),
        })),
      }),
    );
    throw error;
  }
  // Newly added photos are lazy-loaded inside the scrollable memory drawer.
  await panel.locator('.media-image').nth(1).scrollIntoViewIfNeeded();
  try {
    await page.waitForFunction(
      () =>
        [...document.querySelectorAll('.memory-panel .media-image img')].filter(
          (image) => image.complete && image.naturalWidth > 0,
        ).length === 2,
      null,
      { timeout: 75000 },
    );
  } catch (error) {
    const response = await page.request.get(
      fixture.origin + '/api/v1/memories/' + fixture.memory_id + '?owner_id=' + fixture.owner_id,
    );
    const record = response.ok() ? await response.json() : {};
    console.log(
      JSON.stringify({
        stage: 'actual_browser_decode_diagnostic',
        httpFailures,
        status: response.status(),
        media: record.media?.map((asset) => ({
          kind: asset.kind,
          state: asset.state,
          failure_code: asset.failure_code,
        })),
        images: await panel.locator('.media-image img').evaluateAll((images) =>
          images.map((image) => ({
            complete: image.complete,
            width: image.naturalWidth,
            loading: image.loading,
          })),
        ),
      }),
    );
    throw error;
  }
  const imageURLs = await panel
    .locator('.media-image img')
    .evaluateAll((images) => images.map((image) => image.currentSrc || image.src));
  assert.equal(imageURLs.length, 2);
  for (const raw of imageURLs)
    assert.equal(new URL(raw).searchParams.get('owner_id'), fixture.owner_id);
  assert.ok(ownerRequests.length >= 5);
  assert.ok(ownerRequests.some((request) => request.path.endsWith('/activity')));
  assert.ok(
    ownerRequests.some((request) => request.path.endsWith('/uploads') && request.method === 'POST'),
  );
  assert.ok(ownerRequests.every((request) => request.owner === fixture.owner_id));
  const expectedDigest = createHash('sha256')
    .update(Buffer.from(fixture.image, 'base64'))
    .digest('hex');
  assert.ok(uploadDigests.length > 0);
  assert.ok(uploadDigests.every((digest) => digest === expectedDigest));
  const contract = await finishContract();
  assert.ok(contract.requests > 0);
  assert.ok(contract.operations.includes('postMemoriesIdUploads'));
  assert.deepEqual(failures, []);
  if (httpFailures.length) {
    console.log(
      JSON.stringify({
        stage: 'browser_http_failures',
        failures: httpFailures.map((failure, index) => ({
          ...failure,
          network_failure: failedResponses[index].failure()?.errorText ?? null,
        })),
      }),
    );
  }
  assert.deepEqual(httpFailures, []);
  console.log(
    JSON.stringify({
      stage: 'actual_browser_shared_owner',
      rendered: true,
      edited: true,
      history: true,
      signed_s3_uploaded: true,
      images_decoded: 2,
      qualified_requests: ownerRequests.length,
      initial_upload_digest: true,
      api_contract: contract,
    }),
  );
} finally {
  await browser.close();
}

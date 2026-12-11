// Real API/S3/codec, one disposable owner. Never selects existing user files.
import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { chromium, expect } from '@playwright/test';
import AxeBuilder from '@axe-core/playwright';
import { observeAPI } from '../../tools/api-codegen/validate.mjs';

const origin = 'http://localhost:8088',
  folder = 'reports/media-economy';
const handle = 'economy_ui_' + Date.now(),
  email = handle + '@example.test',
  password = 'Synthetic-economy-2026!';
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const context = await browser.newContext({
  viewport: { width: 390, height: 844 },
  isMobile: true,
  hasTouch: true,
});
context.setDefaultTimeout(15000);
const page = await context.newPage(),
  finishContract = observeAPI(page);
const report = { at: new Date().toISOString(), scenes: [], errors: [], cleanup: false };
page.on('pageerror', (error) => report.errors.push(error.message));
let session;
async function command(path, data, headers = {}, method = 'POST') {
  const response = await context.request.fetch(origin + '/api/v1' + path, {
    method,
    data,
    headers: {
      Origin: origin,
      'Idempotency-Key': crypto.randomUUID(),
      ...(session ? { 'X-CSRF-Token': session.csrf_token } : {}),
      ...headers,
    },
  });
  assert.ok(response.ok(), path + ': HTTP ' + response.status() + ' ' + (await response.text()));
  return response.status() === 204 ? null : response.json();
}
async function get(path) {
  const response = await context.request.get(origin + '/api/v1' + path);
  assert.ok(response.ok(), path + ': HTTP ' + response.status());
  return response.json();
}
async function openCard(title) {
  await page.reload();
  const nav = page.getByRole('navigation', { name: 'Основная навигация' });
  if (await nav.isVisible()) await nav.getByRole('button', { name: 'Список', exact: true }).click();
  await page.locator('.memory-list-open').filter({ hasText: title }).click();
}
async function scene(name) {
  const block = page.locator('.media-storage');
  await block.scrollIntoViewIfNeeded();
  const geometry = await block.evaluate((element) => {
    const rect = element.getBoundingClientRect();
    return {
      x: rect.x,
      width: rect.width,
      viewport: innerWidth,
      overflow: element.scrollWidth > element.clientWidth + 1,
    };
  });
  assert.equal(geometry.overflow, false);
  assert.ok(geometry.x >= -1 && geometry.x + geometry.width <= geometry.viewport + 1);
  const axe = await new AxeBuilder({ page }).include('.media-storage').analyze();
  assert.deepEqual(axe.violations, []);
  await page.screenshot({ path: folder + '/' + name + '.png' });
  report.scenes.push({ name, geometry });
}
await mkdir(folder, { recursive: true });
try {
  await page.goto(origin);
  await command('/auth/register', {
    handle,
    email,
    password,
    display_name: 'Проверка хранения',
    locale: 'ru',
  });
  let token;
  await expect
    .poll(
      async () => {
        const inbox = await (await fetch('http://localhost:8025/api/v1/messages')).json();
        const message = inbox.messages.find((item) => item.To.some((to) => to.Address === email));
        if (message) {
          const detail = await (
            await fetch('http://localhost:8025/api/v1/message/' + message.ID)
          ).json();
          token = detail.Text.match(/verify#token=([^\s]+)/)?.[1];
        }
        return !!token;
      },
      { timeout: 30000 },
    )
    .toBe(true);
  await command('/auth/verify-email', { token, password });
  session = await command('/auth/login', { email, password });
  const title = 'Проверка экономии места';
  const memory = await command('/memories', {
    title,
    location: { lat: 37.5665, lon: 126.978, source: 'MANUAL' },
  });
  await command('/memories/' + memory.id + '/publish', undefined, {
    'If-Match': `"memory:${memory.id}:${memory.version}"`,
  });
  await openCard(title);
  await page
    .getByLabel('Файлы воспоминания', { exact: true })
    .setInputFiles('web/tests/fixtures/economy-noise.png');
  await expect(page.locator('.media-image .photo-open')).toBeVisible({ timeout: 90000 });
  const asset = (await get('/memories/' + memory.id)).media[0];
  let plan = await get('/media/' + asset.id + '/economy');
  report.bytes = {
    original: plan.original_bytes,
    retained: plan.retained_bytes,
    reclaimable: plan.reclaimable_bytes,
  };
  assert.equal(plan.eligible, true);
  for (const [width, height] of [
    [320, 568],
    [390, 844],
    [844, 390],
    [768, 1024],
    [1440, 900],
  ]) {
    await page.setViewportSize({ width, height });
    const details = page.locator('.media-storage');
    if (!(await details.getAttribute('open'))) await details.locator('summary').click();
    // getAttribute returns an empty string for an open boolean attribute.
    if (!(await details.evaluate((element) => element.open)))
      await details.locator('summary').click();
    await expect(
      details.getByRole('button', { name: 'Освободить место', exact: true }),
    ).toBeDisabled();
    await scene('preview-' + width + '-' + height);
  }
  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByRole('checkbox', { name: 'Согласен удалить оригинал через 24 часа' }).check();
  await page.getByRole('button', { name: 'Освободить место', exact: true }).click();
  await expect(page.getByRole('button', { name: 'Оставить оригинал' })).toBeVisible();
  await scene('pending');
  await page.getByRole('button', { name: 'Оставить оригинал' }).click();
  await expect(
    page.getByRole('checkbox', { name: 'Согласен удалить оригинал через 24 часа' }),
  ).not.toBeChecked();
  assert.ok((await context.request.get(origin + '/api/v1/media/' + asset.id + '/original')).ok());
  await scene('cancelled');
  await page.getByRole('checkbox', { name: 'Согласен удалить оригинал через 24 часа' }).check();
  await page.getByRole('button', { name: 'Освободить место', exact: true }).click();
  await expect(page.getByRole('button', { name: 'Оставить оригинал' })).toBeVisible();
  // Shorten the grace period ONLY for this synthetic owner, after UI consent.
  assert.match(session.user.id, /^[0-9a-f-]{36}$/);
  assert.match(handle, /^economy_ui_\d+$/);
  const sql = `UPDATE app.media_economy_requests SET apply_after=now()-interval '1 second' WHERE owner_id IN(SELECT id FROM app.users WHERE id='${session.user.id}' AND handle='${handle}'); UPDATE app.jobs SET available_at=now() WHERE kind='MEDIA_ECONOMY' AND owner_id IN(SELECT id FROM app.users WHERE id='${session.user.id}' AND handle='${handle}');`;
  execFileSync(
    'docker',
    [
      'compose',
      'exec',
      '-T',
      'postgres',
      'psql',
      '-X',
      '-v',
      'ON_ERROR_STOP=1',
      '-U',
      'memoryplanet',
      '-d',
      'memoryplanet',
    ],
    { input: sql, stdio: ['pipe', 'pipe', 'pipe'] },
  );
  await expect
    .poll(async () => (await get('/media/' + asset.id + '/economy')).state, { timeout: 90000 })
    .toBe('APPLIED');
  assert.equal(
    (await context.request.get(origin + '/api/v1/media/' + asset.id + '/original')).status(),
    404,
  );
  await openCard(title);
  await page.locator('.media-storage summary').click();
  await expect(page.getByRole('link', { name: 'Скачать сжатую версию' })).toBeVisible();
  const copy = await context.request.get(
    origin + (await page.getByRole('link', { name: 'Скачать сжатую версию' }).getAttribute('href')),
  );
  assert.equal(copy.status(), 200);
  assert.match(copy.headers()['content-type'], /image\/webp/);
  assert.match(copy.headers()['content-disposition'], /webp/);
  await scene('applied');
  await expect
    .poll(async () => (await get('/me/storage')).pending_cleanup_bytes, { timeout: 90000 })
    .toBe(0);
  const usage = await get('/me/storage');
  report.usage = usage;
  assert.equal(usage.committed_bytes, report.bytes.retained);
  assert.equal(usage.original_bytes, 0);

  // Actual ZIP roundtrip must preserve the retained bytes and their quality label.
  const retainedHash = createHash('sha256')
    .update(await copy.body())
    .digest('hex');
  await page.locator('.profile-button').click();
  const storageSection = page.locator('[data-settings-section="storage"]');
  if (!(await storageSection.isVisible())) await page.locator('[data-settings-back]').click();
  await storageSection.click();
  await page.getByRole('button', { name: 'Создать экспорт', exact: true }).click();
  const downloadLink = page.getByRole('link', { name: 'Скачать ZIP', exact: true });
  await expect(downloadLink).toBeVisible({ timeout: 60000 });
  const downloaded = page.waitForEvent('download');
  await downloadLink.click();
  const archivePath = folder + '/roundtrip.zip';
  await (await downloaded).saveAs(archivePath);
  const exported = (await get('/archives/exports')).items[0];
  assert.equal(exported.counts.files, 1);
  assert.equal(
    createHash('sha256')
      .update(await readFile(archivePath))
      .digest('hex'),
    exported.sha256,
  );
  await page.getByLabel('Архив Memory Planet', { exact: true }).setInputFiles(archivePath);
  await expect(
    page.getByRole('button', { name: 'Добавить воспоминания', exact: true }),
  ).toBeVisible({ timeout: 60000 });
  await page.getByRole('button', { name: 'Добавить воспоминания', exact: true }).click();
  await expect(page.getByText('Воспоминания добавлены', { exact: true })).toBeVisible({
    timeout: 60000,
  });
  const imported = (await get('/archives/imports')).items[0];
  const importedItem = (await get('/archives/imports/' + imported.id + '/items')).items[0];
  assert.equal(importedItem.status, 'APPLIED');
  let importedMemory;
  await expect
    .poll(
      async () => {
        importedMemory = await get('/memories/' + importedItem.memory_id);
        return importedMemory.media?.[0]?.state;
      },
      { timeout: 90000 },
    )
    .toBe('READY');
  assert.equal(importedMemory.state, 'DRAFT');
  assert.equal(importedMemory.media[0].source_quality, 'OPTIMIZED');
  const importedFile = await context.request.get(
    origin + '/api/v1/media/' + importedMemory.media[0].id + '/original',
  );
  assert.equal(importedFile.status(), 200);
  assert.equal(
    createHash('sha256')
      .update(await importedFile.body())
      .digest('hex'),
    retainedHash,
  );
  report.archiveRoundtrip = {
    passed: true,
    source_quality: 'OPTIMIZED',
    private: true,
    sameBytes: true,
  };
  await page.screenshot({ path: folder + '/archive-roundtrip.png' });
  assert.deepEqual(report.errors, []);
  report.contract = await finishContract();
  report.passed = true;
} catch (error) {
  report.failure = error.stack;
  process.exitCode = 1;
  await page.screenshot({ path: folder + '/failure.png' });
} finally {
  if (session) {
    try {
      const current = await get('/auth/session');
      await command(
        '/me/deletion',
        { current_password: password, confirmation: 'DELETE_ACCOUNT' },
        { 'If-Match': `"user:${current.user.id}:${current.user.version}"` },
      );
      report.cleanup = true;
    } catch (error) {
      report.cleanupError = error.message;
    }
  }
  await writeFile(folder + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
  await browser.close();
}
console.log(JSON.stringify(report, null, 2));

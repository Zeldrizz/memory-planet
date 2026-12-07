// Executable browser acceptance against the local API, PostGIS, journal and Mailpit.
// All accounts and messages are synthetic; no external SMTP delivery is involved.
import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { createHash } from 'node:crypto';
import { chromium } from 'playwright';
import { auditAccessibility } from './accessibility.mjs';
import { observeAPI } from '../../tools/api-codegen/validate.mjs';

// Settings are an app screen; the global map/library/profile navigation stays available.
async function settingsSection(page, section) {
  const entry = page.locator('.settings-section-nav [data-settings-section="' + section + '"]');
  if (!(await entry.isVisible())) await page.locator('[data-settings-back]').click();
  await entry.click();
  await page.locator('.settings-content').waitFor({ state: 'visible' });
}
async function closeSettings(page) {
  if (await page.locator('.settings-detail-open').count())
    await page.locator('[data-settings-back]').click();
  await page.locator('[data-settings-back]').click();
  await page.locator('.settings-dialog').waitFor({ state: 'hidden' });
}
const origin = process.env.E2E_ORIGIN ?? 'http://localhost:5173';
const mailpit = process.env.E2E_MAILPIT ?? 'http://127.0.0.1:8025';
const storageOrigin = process.env.E2E_STORAGE_ORIGIN ?? 'http://localhost:3900';
const handle = 'journey_' + Date.now();
const email = handle + '@example.test';
const password = 'Synthetic-test-password-2026!';
const browser = await chromium.launch({
  executablePath: process.env.CHROME_PATH ?? '/usr/bin/google-chrome',
  headless: true,
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
const page = await context.newPage();
const accessibility = [];
const checkContract = observeAPI(page);
const failures = [];
page.on('pageerror', (error) => failures.push(error.message));
await mkdir('reports/browser', { recursive: true });
try {
  await page.goto(origin);
  await page.locator('.top-login').click();
  await page.getByRole('button', { name: 'Впервые здесь? Создать аккаунт' }).click();
  await page.getByLabel('Ваше имя', { exact: true }).fill('Исследователь планеты');
  await page.getByLabel('Имя пользователя').fill(handle);
  await page.getByLabel('Email', { exact: true }).fill(email);
  await page.getByLabel('Пароль', { exact: true }).fill(password);
  await page.getByRole('button', { name: 'Создать аккаунт', exact: true }).click();
  await page.getByText('Проверьте почту:', { exact: false }).waitFor();
  let verificationURL;
  const deadline = Date.now() + 15000;
  while (!verificationURL && Date.now() < deadline) {
    const inbox = await (await fetch(mailpit + '/api/v1/messages')).json();
    const message = inbox.messages.find((item) => item.To.some((to) => to.Address === email));
    if (message) {
      const detail = await (await fetch(mailpit + '/api/v1/message/' + message.ID)).json();
      verificationURL = detail.Text.match(/https?:\/\/[^\s]+\/verify#token=[^\s]+/)?.[0];
    }
    if (!verificationURL) await new Promise((resolve) => setTimeout(resolve, 250));
  }
  assert.ok(verificationURL, 'encrypted outbox did not deliver the verification mail');
  await page.goto(verificationURL);
  await page.getByLabel('Пароль, выбранный при регистрации').fill(password);
  await page.getByRole('button', { name: 'Подтвердить', exact: true }).click();
  await page.getByText('Адрес подтверждён.', { exact: false }).waitFor();
  await page.getByLabel('Email', { exact: true }).fill(email);
  await page.getByLabel('Пароль', { exact: true }).fill(password);
  await page.getByRole('dialog').getByRole('button', { name: 'Войти', exact: true }).click();
  await page.locator('.profile-button').click();
  await settingsSection(page, 'profile');
  await page.waitForFunction(() => !document.querySelector('.map-loading'), null, {
    timeout: 45000,
  });
  await page.evaluate(() => {
    window.__testMapCanvas = document.querySelector('.maplibregl-canvas');
  });
  await page.getByLabel('Язык', { exact: true }).selectOption('en');
  await page.getByLabel('Символ', { exact: true }).selectOption('moon');
  await page.getByLabel('Цвет', { exact: true }).selectOption('ocean');
  await page.getByLabel('Упрощённый вид без объёмных зданий').check();
  await page.getByLabel('Названия на карте', { exact: true }).selectOption('en');
  await page.getByRole('button', { name: 'Сохранить профиль', exact: true }).click();
  await page.getByRole('button', { name: 'Save profile', exact: true }).waitFor();
  assert.equal(await page.locator('html').getAttribute('lang'), 'en');
  assert.ok(
    await page.evaluate(
      () => window.__testMapCanvas === document.querySelector('.maplibregl-canvas'),
    ),
    'profile settings remounted globe',
  );
  assert.equal(
    await page.locator('.profile-button .avatar-ocean').count(),
    1,
    'avatar preferences not applied',
  );
  await page.screenshot({ path: 'reports/browser/profile-english.png', fullPage: true });
  accessibility.push(await auditAccessibility(page, 'profile-english'));
  await page.getByLabel('Language', { exact: true }).selectOption('ru');
  await page.getByLabel('Simplified view without 3D buildings').uncheck();
  await page.getByLabel('Map labels', { exact: true }).selectOption('local');
  await page.getByRole('button', { name: 'Save profile', exact: true }).click();
  await page.getByRole('button', { name: 'Сохранить профиль', exact: true }).waitFor();
  for (const [section, title] of [
    ['friends', 'Друзья'],
    ['audience-groups', 'Группы друзей'],
    ['access-categories', 'Кто видит воспоминания'],
    ['storage', 'Хранилище'],
    ['audit', 'История действий'],
  ]) {
    await settingsSection(page, section);
    await page.getByRole('heading', { name: title, exact: true }).waitFor();
    accessibility.push(await auditAccessibility(page, 'settings-' + section));
  }
  // Exercise real HTTP continuations and the settings selector beyond one page.
  // These rows belong only to this synthetic account and are removed by ID.
  const directoryFixtures = await page.evaluate(async () => {
    const session = await (await fetch('/api/v1/auth/session')).json();
    const rows = [];
    for (let i = 0; i < 101; i++) {
      const response = await fetch('/api/v1/tags', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-CSRF-Token': session.csrf_token,
          'Idempotency-Key': crypto.randomUUID(),
        },
        body: JSON.stringify({ name: 'Directory fixture ' + i }),
      });
      if (!response.ok) throw new Error('Synthetic directory creation failed: ' + response.status);
      rows.push(await response.json());
    }
    return rows.sort((a, b) => a.id.localeCompare(b.id));
  });
  await settingsSection(page, 'tags');
  await page.getByRole('button', { name: directoryFixtures.at(-1).name, exact: true }).click();
  assert.equal(
    await page.getByLabel('Название', { exact: true }).inputValue(),
    directoryFixtures.at(-1).name,
    'last-page tag is absent from settings',
  );
  await page.evaluate(async (rows) => {
    const session = await (await fetch('/api/v1/auth/session')).json();
    for (const row of rows) {
      const response = await fetch('/api/v1/tags/' + row.id, {
        method: 'DELETE',
        headers: {
          'X-CSRF-Token': session.csrf_token,
          'Idempotency-Key': crypto.randomUUID(),
          'If-Match': '"tag:' + row.id + ':' + row.version + '"',
        },
      });
      if (!response.ok) throw new Error('Synthetic directory cleanup failed: ' + response.status);
    }
  }, directoryFixtures);
  await settingsSection(page, 'collections');
  await settingsSection(page, 'tags');
  await page.getByLabel('Название', { exact: true }).fill('Прогулка');
  await page.getByRole('button', { name: 'Создать', exact: true }).click();
  await page.getByRole('button', { name: 'Сохранить изменения', exact: true }).waitFor();
  await settingsSection(page, 'collections');
  await page.getByLabel('Название', { exact: true }).fill('Корея 2026');
  await page.getByRole('button', { name: 'Создать', exact: true }).click();
  await page.getByRole('button', { name: 'Сохранить изменения', exact: true }).waitFor();
  await closeSettings(page);
  await page.getByRole('button', { name: 'Новое воспоминание' }).click();
  await page.locator('.maplibregl-canvas').click({ position: { x: 380, y: 300 } });
  await page.getByRole('button', { name: 'Да, здесь', exact: true }).click();
  await page.getByLabel('Название', { exact: true }).fill('Вечер в Сеуле');
  page.once('dialog', (dialog) => dialog.dismiss());
  await page
    .getByRole('navigation', { name: 'Основная навигация' })
    .getByRole('button', { name: 'Профиль', exact: true })
    .click();
  assert.equal(
    await page.getByLabel('Название', { exact: true }).inputValue(),
    'Вечер в Сеуле',
    'cancelled navigation lost draft',
  );
  await page.evaluate(() =>
    document
      .querySelector('.maplibregl-canvas')
      .getContext('webgl2')
      .getExtension('WEBGL_lose_context')
      .loseContext(),
  );
  await page.getByRole('button', { name: 'Восстановить карту', exact: true }).click();
  await page.waitForFunction(() => !document.querySelector('.map-loading'), null, {
    timeout: 45000,
  });
  assert.equal(
    await page.getByLabel('Название', { exact: true }).inputValue(),
    'Вечер в Сеуле',
    'WebGL recovery lost draft',
  );

  await page
    .getByLabel('Описание · необязательно', { exact: true })
    .fill('Первый вечер у **Чхонгечхона**.\n\nЗдесь хочется остаться подольше.');
  const memoryDate = page.getByLabel('День воспоминания', { exact: true });
  assert.equal(await memoryDate.getAttribute('placeholder'), 'ДД.ММ.ГГГГ');
  await memoryDate.fill('22.09.2026');
  await page.getByText('Уточнить время и часовой пояс', { exact: true }).click();
  const memoryTime = page.getByLabel('Местное время', { exact: true });
  assert.equal(await memoryTime.getAttribute('placeholder'), 'ЧЧ:ММ');
  await memoryTime.fill('21:05');
  await page
    .locator('.memory-form')
    .getByLabel(/^Часовой пояс/)
    .selectOption('KNOWN_ZONE');
  await page.getByLabel('Часовой пояс места', { exact: true }).fill('Asia/Seoul');
  await page.getByText('Координаты вручную', { exact: true }).click();
  await page.getByLabel('Широта воспоминания').fill('37.5695');
  await page.getByLabel('Долгота воспоминания').fill('126.9788');
  await page
    .locator('.memory-form summary')
    .filter({ hasText: /^Теги$/ })
    .click();
  for (const field of await page.locator('.existing-classification summary').all())
    await field.click();
  await page.getByRole('button', { name: 'Прогулка', exact: false }).click();
  await page
    .getByRole('combobox', { name: 'Добавить в альбом', exact: true })
    .selectOption({ label: 'Корея 2026' });
  accessibility.push(await auditAccessibility(page, 'memory-editor'));
  await page.getByRole('button', { name: 'Сохранить на карте' }).click();
  // Hold part 2 of a three-part attachment, pause from the actual UI, then
  // resume against Garage. Already confirmed part 1 must not be retransmitted.
  const putCounts = new Map();
  const confirmedParts = new Set();
  page.on('response', (response) => {
    if (response.request().method() !== 'PUT' || !response.ok()) return;
    const url = new URL(response.url());
    const part = url.searchParams.get('partNumber');
    if (part) confirmedParts.add(url.pathname + ':' + part);
  });
  let blocked = false,
    sawSecondPart,
    releaseSecondPart;
  const secondPart = new Promise((resolve) => {
    sawSecondPart = resolve;
  });
  const release = new Promise((resolve) => {
    releaseSecondPart = resolve;
  });
  await page.route(storageOrigin + '/**', async (route) => {
    const request = route.request(),
      url = new URL(request.url());
    const part = url.searchParams.get('partNumber');
    if (request.method() !== 'PUT' || !part) return route.continue();
    const key = url.pathname + ':' + part;
    putCounts.set(key, (putCounts.get(key) ?? 0) + 1);
    if (part === '2' && !blocked) {
      blocked = true;
      sawSecondPart(url.pathname);
      await release;
      return route.abort('aborted').catch(() => {});
    }
    return route.continue();
  });
  const files = await Promise.all(
    [
      ['seoul-synthetic.jpg', 'image/jpeg'],
      ['tone.wav', 'audio/wav'],
      ['clip.mp4', 'video/mp4'],
    ].map(async ([name, mimeType]) => ({
      name,
      mimeType,
      buffer: await readFile('web/tests/fixtures/' + name),
    })),
  );
  files.push({
    name: 'notes.txt',
    mimeType: 'text/plain',
    buffer: Buffer.alloc(17 * 1024 * 1024, 0x61),
  });
  await page.getByLabel('Файлы воспоминания', { exact: true }).setInputFiles(files);
  const attachmentKey = await Promise.race([
    secondPart,
    new Promise((_, reject) =>
      setTimeout(() => reject(new Error('multipart part 2 was not reached')), 45000).unref(),
    ),
  ]);
  // Concurrent transfers can complete in any order. Confirm parts 1 and 3 before
  // pausing the held part 2, so the resume assertions concern persisted receipts.
  await Promise.all(
    [1, 3].map(async (part) => {
      if (confirmedParts.has(attachmentKey + ':' + part)) return;
      await page.waitForResponse(
        (response) => {
          const url = new URL(response.url());
          return (
            response.request().method() === 'PUT' &&
            response.ok() &&
            url.pathname === attachmentKey &&
            url.searchParams.get('partNumber') === String(part)
          );
        },
        { timeout: 20000 },
      );
    }),
  );
  await page.getByRole('button', { name: 'Приостановить загрузку', exact: true }).click();
  await page.getByText('Загрузка приостановлена', { exact: false }).waitFor();
  releaseSecondPart();
  await page.screenshot({ path: 'reports/browser/upload-paused.png', fullPage: true });
  await page.getByRole('button', { name: 'Продолжить загрузку', exact: true }).click();
  await page.locator('.upload-progress').waitFor({ state: 'detached', timeout: 60000 });
  assert.equal(
    putCounts.get(attachmentKey + ':1'),
    1,
    'confirmed part was retransmitted after pause',
  );
  assert.equal(
    putCounts.get(attachmentKey + ':2'),
    2,
    'interrupted part was not retried exactly once',
  );
  assert.equal(putCounts.get(attachmentKey + ':3'), 1, 'last part missing or duplicated');
  await page.locator('.photo-open img').waitFor({ timeout: 60000 });
  await page.locator('video[src]').waitFor({ timeout: 60000 });
  await page.locator('audio[src]').waitFor({ timeout: 60000 });
  await page.locator('.attachment-download').waitFor({ timeout: 60000 });
  const priorPreview = await page.locator('.photo-open img').getAttribute('src');
  const rebuiltAssetID = priorPreview.split('/')[4];
  page.once('dialog', (dialog) => dialog.accept());
  const photoTile = page.locator('.media-image');
  await photoTile.getByText('Дополнительные действия', { exact: true }).click();
  await photoTile
    .getByRole('button', { name: 'Обновить версии для просмотра', exact: true })
    .click();
  await page.waitForFunction(
    (old) => {
      const src = document.querySelector('.photo-open img')?.getAttribute('src');
      return !!src && src !== old;
    },
    priorPreview,
    { timeout: 60000 },
  );
  const rebuiltOriginal = await page.request.get(
    origin + '/api/v1/media/' + rebuiltAssetID + '/original',
  );
  assert.equal(rebuiltOriginal.status(), 200);
  assert.deepEqual(
    await rebuiltOriginal.body(),
    files[0].buffer,
    'rebuilding previews changed the original',
  );
  await page
    .getByRole('button', { name: 'Изменить подпись seoul-synthetic.jpg', exact: true })
    .click();
  await page.getByLabel('Подпись', { exact: true }).fill('Свет над Чхонгечхоном');
  await page.getByRole('button', { name: 'Сохранить подпись', exact: true }).click();
  await page.getByText('Свет над Чхонгечхоном', { exact: true }).waitFor();
  await page.getByRole('button', { name: 'Поднять файл notes.txt', exact: true }).click();
  await page.waitForFunction(() =>
    document.querySelectorAll('.media-tile')[2]?.classList.contains('media-attachment'),
  );
  accessibility.push(await auditAccessibility(page, 'gallery'));
  await page.locator('.photo-open').click();
  assert.equal(
    await page.locator('body > .lightbox').count(),
    1,
    'photo viewer escaped drawer stacking context',
  );
  await page.keyboard.press('Escape');
  assert.equal(await page.locator('.lightbox').count(), 0, 'photo viewer Escape');
  // Check the same real media corpus at phone width, including native players.
  await page.setViewportSize({ width: 390, height: 844 });
  await page.locator('.media-grid').scrollIntoViewIfNeeded();
  accessibility.push(await auditAccessibility(page, 'gallery-mobile'));
  assert.ok(
    await page.locator('.memory-panel').evaluate((node) => node.scrollWidth <= node.clientWidth),
    'mobile media overflow',
  );
  await page.screenshot({ path: 'reports/browser/gallery-mobile.png', fullPage: true });
  await page.locator('.photo-open').click();
  accessibility.push(await auditAccessibility(page, 'photo-viewer-mobile'));
  await page.screenshot({ path: 'reports/browser/photo-mobile.png', fullPage: true });
  const closePhoto = page.getByRole('button', { name: 'Закрыть фотографию' });
  const closeBox = await closePhoto.boundingBox();
  assert.ok(closeBox.width >= 44 && closeBox.height >= 44, 'photo close target below 44px');
  await closePhoto.click();
  await page.setViewportSize({ width: 1440, height: 1000 });
  assert.equal(await page.locator('.classification-summary').innerText(), '#Прогулка\nКорея 2026');
  const mediaURL = await page.locator('.photo-open img').getAttribute('src');
  const range = await page.request.get(origin + mediaURL, { headers: { Range: 'bytes=0-15' } });
  assert.equal(range.status(), 206, 'authenticated range');
  assert.equal((await range.body()).length, 16, 'range byte count');
  assert.equal(range.headers()['cache-control'], 'private, no-store');
  const anonymous = await fetch(origin + mediaURL);
  assert.equal(anonymous.status, 401, 'anonymous media request was allowed');
  await page.getByRole('button', { name: 'Снять с публикации', exact: true }).click();
  await page.getByRole('button', { name: 'В черновики', exact: true }).click();
  await page.getByRole('button', { name: 'Добавить на карту', exact: true }).click();
  await page.getByRole('button', { name: 'Снять с публикации', exact: true }).waitFor();
  await page.getByRole('button', { name: 'Показать на карте' }).click();
  await page.waitForFunction(() => !document.querySelector('.map-loading'), null, {
    timeout: 45000,
  });
  await page.waitForFunction(
    () => /37\.(56|57)/.test(document.querySelector('.map-coordinate')?.textContent ?? ''),
    null,
    { timeout: 15000 },
  );
  // Style load at world zoom is not readiness of street tiles after a flight.
  await page.locator('.map-canvas[aria-busy="false"]').waitFor({ timeout: 45000 });
  const before = await page.locator('.map-coordinate').innerText();
  await page.getByRole('button', { name: 'Редактировать', exact: true }).click();
  await page.getByLabel('Название', { exact: true }).fill('Вечер в Сеуле · сохранён');
  await page.getByRole('button', { name: 'Сохранить изменения' }).click();
  await page.getByRole('button', { name: 'Редактировать', exact: true }).waitFor();
  assert.equal(
    await page.locator('.map-coordinate').innerText(),
    before,
    'saving moved the camera',
  );
  await page.screenshot({ path: 'reports/browser/memory-seoul.png', fullPage: true });
  await page.getByRole('button', { name: 'Переместить в корзину' }).click();
  await page.getByRole('button', { name: 'В корзину', exact: true }).click();
  await page.getByRole('button', { name: 'Корзина', exact: true }).click();
  await page.getByRole('button', { name: 'Восстановить', exact: true }).click();
  await page.getByText('Воспоминание восстановлено', { exact: false }).waitFor();
  await page.locator('.profile-button').click();
  await settingsSection(page, 'storage');
  await page.getByRole('button', { name: 'Создать экспорт', exact: true }).click();
  const downloadLink = page.getByRole('link', { name: 'Скачать ZIP' });
  await downloadLink.waitFor({ timeout: 60000 });
  const exportURL = await downloadLink.getAttribute('href');
  assert.equal((await fetch(origin + exportURL)).status, 401, 'anonymous export was allowed');
  const saved = page.waitForEvent('download');
  await downloadLink.click();
  const download = await saved;
  const archivePath = 'reports/fixtures/roundtrip-' + handle + '.zip';
  await download.saveAs(archivePath);
  const archiveBytes = await readFile(archivePath);
  const listExports = await (await page.request.get(origin + '/api/v1/archives/exports')).json();
  assert.equal(
    createHash('sha256').update(archiveBytes).digest('hex'),
    listExports.items[0].sha256,
    'export checksum',
  );
  assert.equal(listExports.items[0].counts.files, 4, 'all original media exported');
  await page.getByLabel('Архив Memory Planet', { exact: true }).setInputFiles(archivePath);
  await page.getByRole('button', { name: 'Добавить воспоминания' }).waitFor({ timeout: 60000 });
  await page.getByRole('button', { name: 'Добавить воспоминания' }).click();
  await page.getByText('Воспоминания добавлены', { exact: true }).waitFor({ timeout: 60000 });
  const listImports = await (await page.request.get(origin + '/api/v1/archives/imports')).json();
  const importedItems = await (
    await page.request.get(
      origin + '/api/v1/archives/imports/' + listImports.items[0].id + '/items',
    )
  ).json();
  const importedID = importedItems.items[0].memory_id;
  assert.equal(importedItems.items[0].status, 'APPLIED');
  let imported;
  const importedDeadline = Date.now() + 60000;
  do {
    imported = await (await page.request.get(origin + '/api/v1/memories/' + importedID)).json();
    if (imported.media?.length === 4 && imported.media.every((item) => item.state === 'READY'))
      break;
    await page.waitForTimeout(500);
  } while (Date.now() < importedDeadline);
  assert.equal(imported.media.length, 4);
  assert.ok(
    imported.media.every((item) => item.state === 'READY'),
    'imported derivatives not ready',
  );
  assert.equal(imported.state, 'DRAFT', 'import should remain a private draft');
  const categories = await (await page.request.get(origin + '/api/v1/access-categories')).json();
  assert.equal(
    imported.category_id,
    categories.items.find((item) => item.is_private_system).id,
    'import is not Private',
  );
  await page.screenshot({ path: 'reports/browser/archive-roundtrip.png', fullPage: true });
  accessibility.push(await auditAccessibility(page, 'archive-preview'));
  await settingsSection(page, 'profile');
  await page.locator('.danger-zone summary').click();
  await page.locator('.danger-zone').getByLabel('Текущий пароль', { exact: true }).fill(password);
  await page
    .getByLabel('Введите имя пользователя для подтверждения:', { exact: false })
    .fill(handle);
  await page
    .getByRole('button', { name: 'Удалить аккаунт без возможности восстановления' })
    .click();
  await page.locator('.top-login').waitFor();
  assert.equal(
    (await page.request.get(origin + exportURL)).status(),
    401,
    'export survived account deletion',
  );
  await page.locator('.top-login').click();
  await page.getByLabel('Email', { exact: true }).fill(email);
  await page.getByLabel('Пароль', { exact: true }).fill(password);
  await page.getByRole('dialog').getByRole('button', { name: 'Войти', exact: true }).click();
  await page.getByText('Неверный адрес или пароль.', { exact: true }).waitFor();
  assert.deepEqual(failures, [], 'browser JavaScript errors');
  const contract = await checkContract();
  console.log(
    JSON.stringify({
      result: 'passed',
      contract,
      scenarios: [
        'register-mail-verify-login',
        'multipart-photo-audio-video-attachment',
        'pause-resume-skips-confirmed-parts',
        'authorized-range',
        'anonymous-media-denied',
        'draft-publish-edit',
        'Russian-calendar-24-hour-time',
        'stable-camera',
        'directory-multiple-pages',
        'trash-restore-private',
        'export-import-originals-private',
        'account-delete-revokes-access',
      ],
      synthetic_account: email,
    }),
  );
} catch (error) {
  await page.screenshot({ path: 'reports/browser/journey-failure.png', fullPage: true });
  console.error('Browser journey failed:', error.message);
  console.error('Visible errors:', await page.locator('.form-error,.toast').allTextContents());
  process.exitCode = 1;
} finally {
  await writeFile(
    'reports/browser/accessibility-journey.json',
    JSON.stringify(accessibility, null, 2) + '\n',
  );
  await browser.close();
}

assert.deepEqual(
  accessibility.flatMap((scene) =>
    scene.violations.map((v) => ({
      scene: scene.scene,
      id: v.id,
      targets: v.nodes.map((n) => n.target),
    })),
  ),
  [],
  'Authenticated accessibility violations; see report',
);

// Acceptance against a disposable local stack. It never targets a public site.
import assert from 'node:assert/strict';
import { mkdir, writeFile, readFile } from 'node:fs/promises';
import { randomUUID } from 'node:crypto';
import { chromium, expect } from '@playwright/test';
import { auditAccessibility } from './accessibility.mjs';
import { observeAPI } from '../../tools/api-codegen/validate.mjs';

const origin = process.env.E2E_ORIGIN || 'http://localhost:18089';
const mailpit = process.env.E2E_MAILPIT || 'http://localhost:18026';
for (const address of [origin, mailpit]) {
  assert.ok(
    ['localhost', '127.0.0.1', '[::1]'].includes(new URL(address).hostname),
    'Only a disposable localhost stack is allowed',
  );
}
const folder = process.env.E2E_REPORT_DIR || 'reports/albums';
await mkdir(folder, { recursive: true });
const browser = await chromium.launch({
  executablePath: process.env.CHROME_PATH || '/usr/bin/google-chrome',
  headless: true,
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const people = [];
const retained =
  process.env.E2E_REUSE_ACCOUNTS === '1'
    ? JSON.parse(await readFile(folder + '/accounts.json', 'utf8'))
    : [];
const report = { checks: [], screenshots: [], passed: false };
const errors = [];
async function call(person, path, method = 'GET', data, version) {
  const response = await person.context.request.fetch(origin + '/api/v1' + path, {
    method,
    data,
    headers: {
      Origin: origin,
      'X-CSRF-Token': person.session?.csrf_token || '',
      'Idempotency-Key': randomUUID(),
      ...(version ? { 'If-Match': `"${version.kind}:${version.id}:${version.version}"` } : {}),
    },
  });
  if (!response.ok()) {
    throw new Error(method + ' ' + path + ': HTTP ' + response.status());
  }
  return response.status() === 204 ? undefined : response.json();
}
async function register(label) {
  const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
  const person = {
    context,
    handle: 'album_' + Date.now() + '_' + label,
    password: 'Synthetic-album-password-2026!',
  };
  person.email = person.handle + '@example.test';
  Object.assign(person, retained.find((item) => item.handle.endsWith('_' + label)) || {});
  people.push(person);
  if (!retained.length) {
    await call(person, '/auth/register', 'POST', {
      handle: person.handle,
      email: person.email,
      password: person.password,
      display_name: 'Album ' + label,
      locale: 'ru',
    });
    let token;
    await expect
      .poll(
        async () => {
          const messages = await (await fetch(mailpit + '/api/v1/messages')).json();
          const message = messages.messages.find((item) =>
            item.To.some((to) => to.Address === person.email),
          );
          if (message) {
            const detail = await (await fetch(mailpit + '/api/v1/message/' + message.ID)).json();
            token = detail.Text.match(/verify#token=([^\s]+)/)?.[1];
          }
          return !!token;
        },
        { timeout: 30000 },
      )
      .toBe(true);
    await call(person, '/auth/verify-email', 'POST', { token, password: person.password });
  }
  person.session = await call(person, '/auth/login', 'POST', {
    email: person.email,
    password: person.password,
  });
  person.page = await context.newPage();
  person.page.on('pageerror', (e) => errors.push(e.message));
  person.contract = observeAPI(person.page);
  await person.page.goto(origin);
  return person;
}
async function section(page, name) {
  const target = page.locator(`[data-settings-section="${name}"]`);
  if (!(await target.isVisible())) {
    await page.locator('[data-settings-back]').click();
  }
  await target.click();
}
async function closeSettings(page) {
  if (await page.locator('.settings-detail-open').count()) {
    await page.locator('[data-settings-back]').click();
  }
  await page.locator('[data-settings-back]').click();
  await expect(page.locator('.settings-dialog')).toBeHidden();
}
async function snapshot(page, name) {
  assert.equal(
    await page.evaluate(() => document.documentElement.scrollWidth > innerWidth + 1),
    false,
    name + ': horizontal overflow',
  );
  await page.screenshot({ path: folder + '/' + name + '.png' });
  report.screenshots.push(name);
}
try {
  const owner = await register('owner'),
    friend = await register('friend'),
    stranger = await register('stranger');
  if (
    !(await call(owner, '/friends')).items.some(
      (person) => person.user_id === friend.session.user.id,
    )
  ) {
    const invitation = await call(owner, '/friend-requests', 'POST', {
      target_handle: friend.handle,
    });
    await call(friend, '/friend-requests/' + invitation.id + '/accept', 'POST', undefined, {
      kind: 'friendship',
      id: invitation.id,
      version: invitation.version,
    });
  }
  const page = owner.page;
  const albumTitle = 'Май 2026 · ' + randomUUID().slice(0, 4);
  await page.locator('.profile-button').click();
  await section(page, 'collections');
  await page.getByLabel('Название', { exact: true }).fill(albumTitle);
  await page.getByRole('radio', { name: 'Выбранные друзья', exact: true }).check();
  await page.getByLabel('Доступ для ' + friend.session.user.display_name, { exact: true }).check();
  await page.getByRole('button', { name: 'Создать', exact: true }).click();
  await expect(
    page.getByRole('button', { name: 'Сохранить изменения', exact: true }),
  ).toBeVisible();
  const album = (await call(owner, '/collections')).items.find((item) => item.name === albumTitle);
  assert.deepEqual(album?.members, [{ user_id: friend.session.user.id, role: 'viewer' }]);
  await snapshot(page, 'album-sharing-desktop');
  await closeSettings(page);
  const records = [];
  for (let i = 0; i < 3; i++) {
    let record = await call(owner, '/memories', 'POST', {
      title: ['Фото из поездки', 'Еще одно место', 'Личный черновик'][i],
      collection_ids: [album.id],
      location: {
        lon: 10 + i * 0.05,
        lat: 20 + i * 0.05,
        source: 'MANUAL',
        place_label: 'Тестовая точка',
      },
    });
    if (i < 2) {
      await call(owner, '/memories/' + record.id + '/publish', 'POST', undefined, {
        kind: 'memory',
        id: record.id,
        version: record.version,
      });
      record = await call(owner, '/memories/' + record.id);
    }
    records.push(record);
  }
  report.checks.push(
    'Album created in settings; published memories inherit its audience; draft stays private.',
  );
  assert.equal(
    (await stranger.context.request.get(origin + '/api/v1/memories/' + records[0].id)).status(),
    404,
  );
  assert.equal(
    (await friend.context.request.get(origin + '/api/v1/memories/' + records[2].id)).status(),
    404,
  );
  // Load the freshly created album and record through normal navigation.
  await page.reload();
  await page
    .getByRole('navigation', { name: 'Основная навигация' })
    .getByRole('button', { name: 'Список', exact: true })
    .click();
  await page.locator('.library-panel').getByRole('button', { name: 'Мои', exact: true }).click();
  await page
    .locator('.library-panel')
    .getByRole('combobox', { name: 'Альбом', exact: true })
    .selectOption(album.id);
  await expect(page.locator('.memory-list-open')).toHaveCount(3);
  await snapshot(page, 'album-list-desktop');
  await page
    .locator('.library-panel')
    .getByRole('button', { name: 'Добавить в альбом', exact: true })
    .click();
  const canvas = page.locator('.maplibregl-canvas');
  const bounds = await canvas.boundingBox();
  await canvas.click({ position: { x: bounds.width / 2, y: bounds.height / 2 } });
  await page.getByRole('button', { name: 'Да, здесь', exact: true }).click();
  await expect(
    page
      .locator('.classification-fields')
      .filter({ has: page.locator('legend', { hasText: 'Альбомы' }) })
      .locator('.selected-chips'),
  ).toContainText(albumTitle);
  await snapshot(page, 'memory-editor-desktop');
  const close = page.getByRole('button', { name: 'Закрыть воспоминание', exact: true });
  if (await close.isVisible()) {
    page.once('dialog', (d) => d.accept());
    await close.click();
  }
  await page
    .getByRole('navigation', { name: 'Основная навигация' })
    .getByRole('button', { name: 'Список', exact: true })
    .click();
  await page.locator('.memory-list-open').filter({ hasText: 'Фото из поездки' }).click();
  const jpeg = await page.evaluate(() => {
    const c = document.createElement('canvas');
    c.width = 300;
    c.height = 200;
    const ctx = c.getContext('2d');
    ctx.fillStyle = '#408f80';
    ctx.fillRect(0, 0, 300, 200);
    ctx.fillStyle = '#edc789';
    ctx.fillRect(80, 60, 120, 80);
    return c.toDataURL('image/jpeg').split(',')[1];
  });
  await page.getByLabel('Файлы воспоминания', { exact: true }).setInputFiles({
    name: 'album-test.jpg',
    mimeType: 'image/jpeg',
    buffer: Buffer.from(jpeg, 'base64'),
  });
  await expect(page.locator('.photo-open img')).toBeVisible({ timeout: 60000 });
  await page.locator('.memory-panel .location-card').click();
  await page.getByRole('button', { name: 'Закрыть воспоминание', exact: true }).click();
  await expect(page.locator('.memory-map-preview img')).toHaveCount(1, { timeout: 30000 });
  await expect
    .poll(() =>
      page
        .locator('.memory-map-preview img')
        .first()
        .evaluate((img) => img.complete && img.naturalWidth > 0),
    )
    .toBe(true);
  await snapshot(page, 'photo-preview-map-desktop');
  report.checks.push(
    'Processed image renders on the map through the authenticated content endpoint.',
  );
  if (process.env.E2E_VIDEO_FILE) {
    await page
      .getByRole('navigation', { name: 'Основная навигация' })
      .getByRole('button', { name: 'Список', exact: true })
      .click();
    await page.locator('.memory-list-open').filter({ hasText: 'Еще одно место' }).click();
    await page
      .getByLabel('Файлы воспоминания', { exact: true })
      .setInputFiles(process.env.E2E_VIDEO_FILE);
    await expect(page.locator('video[poster]')).toBeVisible({ timeout: 60000 });
    const poster = await page.locator('video[poster]').getAttribute('poster');
    await page.locator('.memory-panel .location-card').click();
    await page.getByRole('button', { name: 'Закрыть воспоминание', exact: true }).click();
    await expect(page.locator('.memory-map-preview img')).toHaveCount(1, { timeout: 30000 });
    await expect(page.locator('.memory-map-preview img')).toHaveAttribute('src', poster);
    await expect(page.locator('.memory-map-preview video')).toHaveCount(0);
    await expect
      .poll(() =>
        page
          .locator('.memory-map-preview img')
          .evaluate((img) => img.complete && img.naturalWidth > 0),
      )
      .toBe(true);
    await snapshot(page, 'video-poster-map-desktop');
    report.checks.push(
      'A video-only memory uses a generated poster on the map without playing the video.',
    );
  }
  const fp = friend.page;
  await fp.reload();
  await fp
    .getByRole('navigation', { name: 'Основная навигация' })
    .getByRole('button', { name: 'Список', exact: true })
    .click();
  await fp.locator('.library-panel').getByRole('button', { name: 'Друзья', exact: true }).click();
  await fp.getByRole('button', { name: 'Выбрать друга', exact: true }).click();
  await fp.locator('.friend-choice').filter({ hasText: 'Album owner' }).click();
  await fp
    .locator('.library-panel')
    .getByRole('combobox', { name: 'Альбом', exact: true })
    .selectOption(album.id);
  await expect(fp.locator('.memory-list-open')).toHaveCount(2);
  await snapshot(fp, 'friend-album-desktop');
  await fp.setViewportSize({ width: 390, height: 844 });
  await fp
    .getByRole('navigation', { name: 'Основная навигация' })
    .getByRole('button', { name: 'Карта', exact: true })
    .click();
  await expect(fp.locator('.map-audience select')).toHaveValue(album.id);
  await snapshot(fp, 'friend-album-map-mobile');
  const mapLayout = await fp.evaluate(() => ({
    bottom: document.querySelector('.map-audience').getBoundingClientRect().bottom,
    top: document.querySelector('.globe-stage').getBoundingClientRect().top,
  }));
  assert.ok(mapLayout.bottom <= mapLayout.top + 1, 'album controls overlap globe');
  await fp
    .getByRole('navigation', { name: 'Основная навигация' })
    .getByRole('button', { name: 'Список', exact: true })
    .click();
  await snapshot(fp, 'friend-album-list-mobile');
  const audit = await auditAccessibility(fp, 'friend-album-list-mobile');
  assert.deepEqual(
    audit.violations.map((item) => item.id),
    [],
  );
  await fp
    .locator('.library-panel')
    .getByRole('button', { name: 'Все друзья', exact: true })
    .click();
  await expect(fp.locator('.library-panel select[aria-label="Альбом"]')).toHaveValue('');
  await fp
    .getByRole('navigation', { name: 'Основная навигация' })
    .getByRole('button', { name: 'Карта', exact: true })
    .click();
  await fp.setViewportSize({ width: 844, height: 390 });
  await snapshot(fp, 'friends-map-landscape');
  const landscape = await fp.evaluate(() => ({
    bottom: document.querySelector('.map-audience').getBoundingClientRect().bottom,
    top: document.querySelector('.globe-stage').getBoundingClientRect().top,
  }));
  assert.ok(landscape.bottom <= landscape.top + 1, 'landscape controls overlap globe');
  report.checks.push(
    'Desktop and mobile support all friends, a specific friend and album filtering without opening settings.',
  );
  await page
    .getByRole('navigation', { name: 'Основная навигация' })
    .getByRole('button', { name: 'Список', exact: true })
    .click();
  await page
    .locator('.memory-list-item')
    .filter({ hasText: 'Фото из поездки' })
    .getByRole('button', { name: 'Убрать из альбома', exact: true })
    .click();
  await expect
    .poll(async () =>
      (await friend.context.request.get(origin + '/api/v1/memories/' + records[0].id)).status(),
    )
    .toBe(404);
  assert.equal((await call(owner, '/memories/' + records[0].id)).collection_ids.length, 0);
  report.checks.push(
    'Removing an item takes one action and revokes album access while preserving the memory.',
  );
  await page.locator('.profile-button').click();
  await section(page, 'collections');
  await page
    .locator('.organization-list')
    .getByRole('button', { name: albumTitle, exact: true })
    .click();
  await page.getByRole('radio', { name: 'Только мне', exact: true }).check();
  await page.getByRole('button', { name: 'Сохранить изменения', exact: true }).click();
  await expect
    .poll(async () =>
      (await friend.context.request.get(origin + '/api/v1/memories/' + records[1].id)).status(),
    )
    .toBe(404);
  report.checks.push(
    'Changing the album to private revokes access to its remaining published memories.',
  );
  for (const person of people) {
    await person.contract();
  }
  assert.deepEqual(errors, []);
  report.passed = true;
} finally {
  report.errors = errors;
  if (!report.passed) {
    for (let i = 0; i < people.length; i++) {
      if (people[i].page) {
        await people[i].page
          .screenshot({ path: folder + '/failure-' + i + '.png' })
          .catch(() => {});
      }
    }
  }
  await writeFile(folder + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
  if (process.env.E2E_KEEP_ACCOUNTS === '1') {
    await writeFile(
      folder + '/accounts.json',
      JSON.stringify(
        people.map((p) => ({ handle: p.handle, email: p.email, password: p.password })),
        null,
        2,
      ),
      { mode: 0o600 },
    );
  } else {
    for (const person of people) {
      if (person.session) {
        await call(person, '/me/deletion', 'POST', { password: person.password }).catch(() => {});
      }
    }
  }
  await browser.close();
}
console.log(JSON.stringify(report, null, 2));

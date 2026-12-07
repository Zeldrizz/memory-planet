// Real local HTTP/data and a synthetic camera. No personal/demo data are modified.
import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';
import { auditAccessibility } from './accessibility.mjs';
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
const origin = 'http://localhost:8088',
  folder = 'reports/ux-revision';
const handle = 'ux_' + Date.now(),
  email = handle + '@example.test',
  password = 'Synthetic-UX-review-2026!';
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  args: [
    '--no-sandbox',
    '--enable-unsafe-swiftshader',
    '--use-fake-device-for-media-stream',
    '--use-fake-ui-for-media-stream',
  ],
});
const context = await browser.newContext({
  viewport: { width: 390, height: 844 },
  hasTouch: true,
  isMobile: true,
  permissions: ['camera', 'microphone'],
  reducedMotion: 'reduce',
});
context.setDefaultTimeout(20000);
// Instrument only fake streams, to assert hardware lifetime without real camera access.
await context.addInitScript(() => {
  window.__streams = [];
  const original = navigator.mediaDevices?.getUserMedia.bind(navigator.mediaDevices);
  if (original)
    navigator.mediaDevices.getUserMedia = async (options) => {
      const stream = await original(options);
      window.__streams.push(stream);
      return stream;
    };
});
const page = await context.newPage(),
  report = {
    started: new Date().toISOString(),
    scenes: [],
    checks: [],
    errors: [],
    console: [],
    cleanup: false,
  };
page.on('pageerror', (error) => report.errors.push(error.message));
page.on('console', (msg) => {
  if (['warning', 'error'].includes(msg.type())) report.console.push(msg.text());
});
const nav = () => page.getByRole('navigation', { name: 'Основная навигация' });
let session;
const request = async (path, body, extra = {}) => {
  const response = await context.request.post(origin + '/api/v1' + path, {
    data: body,
    headers: {
      Origin: origin,
      'Idempotency-Key': crypto.randomUUID(),
      ...(session ? { 'X-CSRF-Token': session.csrf_token } : {}),
      ...extra,
    },
  });
  assert.ok(response.ok(), path + ': ' + response.status() + ' ' + (await response.text()));
  return response.status() === 204 ? null : response.json();
};
async function screenshot(name, audit = true) {
  await page.screenshot({ path: folder + '/' + name + '.png' });
  if (audit) report.scenes.push(await auditAccessibility(page, name));
  assert.ok(
    await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth),
    name + ': document overflow',
  );
}
async function ready() {
  await expect(page.getByRole('button', { name: 'Перейти к моему местоположению' })).toBeEnabled({
    timeout: 60000,
  });
}
async function selectPoint(x = 180, y = 180) {
  await page.locator('.maplibregl-canvas').tap({ position: { x, y } });
  await expect(page.getByRole('button', { name: 'Да, здесь', exact: true })).toBeVisible();
}
async function noTracks() {
  await expect
    .poll(() =>
      page.evaluate(
        () =>
          window.__streams
            .flatMap((stream) => stream.getTracks())
            .filter((track) => track.readyState === 'live').length,
      ),
    )
    .toBe(0);
}
await mkdir(folder, { recursive: true });
try {
  await page.goto(origin);
  await ready();
  await screenshot('01-world-390');
  await request('/auth/register', {
    handle,
    email,
    password,
    display_name: 'Летние истории',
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
  await request('/auth/verify-email', { token, password });
  session = await request('/auth/login', { email, password });
  await page.reload();
  await ready();
  await page.evaluate(() => {
    window.__canvas = document.querySelector('.maplibregl-canvas');
  });
  await nav().getByRole('button', { name: 'Добавить', exact: true }).click();
  await expect(page.locator('.memory-form')).toHaveCount(0);
  await screenshot('02-choose-place');
  await selectPoint();
  const first = await page.locator('.point-confirmation small').innerText();
  await screenshot('03-confirm-place');
  await selectPoint(230, 225);
  assert.notEqual(await page.locator('.point-confirmation small').innerText(), first);
  await page.getByRole('button', { name: 'Да, здесь', exact: true }).click();
  await expect(page.getByLabel('Название', { exact: true })).toBeVisible();
  await page.getByLabel('Название', { exact: true }).fill('Вечер у реки');
  await screenshot('04-short-editor');
  const text = 'Обычный текст **без форматирования**\n<script>не исполнять</script> #вечер';
  await page.getByLabel('Описание · необязательно', { exact: true }).fill(text);
  await page
    .locator('.memory-form summary')
    .filter({ hasText: /^Теги$/ })
    .click();
  await page.getByLabel('Новый тег', { exact: true }).fill('#вечер');
  await page.getByRole('button', { name: 'Добавить тег', exact: true }).click();
  await expect(page.getByRole('button', { name: 'Убрать #вечер', exact: true })).toBeVisible();
  await page.getByRole('button', { name: 'Убрать #вечер', exact: true }).click();
  await page.getByLabel('Новый тег', { exact: true }).fill('#вечер');
  await page.getByLabel('Новый тег', { exact: true }).press('Enter');
  await page.getByLabel('Название альбома', { exact: true }).fill('Лето в Сеуле');
  await page.getByRole('button', { name: 'Создать альбом', exact: true }).click();
  await expect(
    page.getByRole('button', { name: 'Убрать Лето в Сеуле', exact: true }),
  ).toBeVisible();
  await screenshot('05-inline-album-and-tag');
  await page.getByRole('button', { name: 'Выбрать на карте', exact: true }).click();
  await selectPoint(190, 210);
  await page.getByRole('button', { name: 'Отменить выбор места', exact: true }).click();
  await expect(page.getByLabel('Название', { exact: true })).toHaveValue('Вечер у реки');
  await expect(page.getByLabel('Описание · необязательно', { exact: true })).toHaveValue(text);
  await page.getByRole('button', { name: 'Выбрать на карте', exact: true }).click();
  await selectPoint(210, 190);
  await page.getByRole('button', { name: 'Да, здесь', exact: true }).click();
  await expect(
    page.getByRole('button', { name: 'Убрать Лето в Сеуле', exact: true }),
  ).toBeVisible();
  assert.ok(
    await page.evaluate(() => window.__canvas === document.querySelector('.maplibregl-canvas')),
    'map remounted during authoring',
  );
  await page.setViewportSize({ width: 390, height: 470 });
  await page.getByLabel('Описание · необязательно', { exact: true }).focus();
  await expect
    .poll(() =>
      page.getByLabel('Описание · необязательно', { exact: true }).evaluate((field) => {
        const panel = field.closest('.memory-panel'),
          box = field.getBoundingClientRect();
        return (
          box.top >= panel.querySelector('.drawer-header').getBoundingClientRect().bottom &&
          box.bottom <= panel.querySelector('.panel-actions').getBoundingClientRect().top
        );
      }),
    )
    .toBe(true);
  await screenshot('06-keyboard-height');
  await page.setViewportSize({ width: 390, height: 844 });
  // Inject one publication failure, while all other requests use the real service.
  await page.route(
    '**/api/v1/memories/*/publish',
    (route) =>
      route.fulfill({
        status: 503,
        contentType: 'application/json',
        body: '{"code":"dependency_unavailable"}',
      }),
    { times: 1 },
  );
  await page.getByRole('button', { name: 'Сохранить на карте', exact: true }).click();
  await expect(page.getByRole('alert')).toContainText('Черновик сохранён');
  await screenshot('07-publish-retry');
  await page.getByRole('button', { name: 'Сохранить на карте', exact: true }).click();
  await expect(page.locator('.memory-text')).toHaveText(text);
  await expect(page.locator('.memory-text script, .memory-text strong')).toHaveCount(0);
  const list = await (await context.request.get(origin + '/api/v1/memories')).json();
  assert.equal(list.items.length, 1);
  assert.equal(list.items[0].state, 'PUBLISHED');
  assert.equal(list.items[0].tag_ids.length, 1);
  assert.equal(list.items[0].collection_ids.length, 1);
  const categories = await (await context.request.get(origin + '/api/v1/access-categories')).json();
  assert.equal(
    list.items[0].category_id,
    categories.items.find((item) => item.is_private_system).id,
  );
  report.checks.push(
    'map-first, repeat and cancelled point selection, stable canvas/draft, inline tags/albums, literal text, failed publish retry without duplicate, Private audience',
  );
  await screenshot('08-saved-memory');
  await page.getByRole('button', { name: 'Снять фото', exact: true }).click();
  await expect(page.getByRole('button', { name: 'Сделать снимок', exact: true })).toBeEnabled();
  await screenshot('09-camera-live');
  await page.getByRole('button', { name: 'Переключить камеру', exact: true }).click();
  await expect(page.getByRole('button', { name: 'Сделать снимок', exact: true })).toBeEnabled();
  await page.getByRole('button', { name: 'Сделать снимок', exact: true }).click();
  await expect(page.getByAltText('Предпросмотр снимка')).toBeVisible();
  await noTracks();
  await screenshot('10-camera-preview');
  await page.getByRole('button', { name: 'Переснять', exact: true }).click();
  await expect(page.getByRole('button', { name: 'Сделать снимок', exact: true })).toBeEnabled();
  await page.getByRole('button', { name: 'Сделать снимок', exact: true }).click();
  await page.getByRole('button', { name: 'Добавить в воспоминание', exact: true }).click();
  await expect(page.locator('.photo-open img')).toBeVisible({ timeout: 90000 });
  await noTracks();
  await page.getByRole('button', { name: 'Записать видео', exact: true }).click();
  await expect(page.getByRole('button', { name: 'Начать запись', exact: true })).toBeEnabled();
  await page.getByRole('button', { name: 'Начать запись', exact: true }).click();
  await expect(page.locator('.camera-duration')).toContainText('2 /', { timeout: 6000 });
  await screenshot('11-video-recording');
  await page.getByRole('button', { name: 'Остановить запись', exact: true }).click();
  await expect(
    page.getByRole('button', { name: 'Добавить в воспоминание', exact: true }),
  ).toBeVisible();
  await noTracks();
  await page.getByRole('button', { name: 'Добавить в воспоминание', exact: true }).click();
  await expect
    .poll(
      async () => {
        const saved = await (
          await context.request.get(origin + '/api/v1/memories/' + list.items[0].id)
        ).json();
        return saved.media.find((asset) => asset.kind === 'VIDEO')?.state;
      },
      { timeout: 90000 },
    )
    .toMatch(/READY|FAILED/);
  await expect(page.locator('.media-video video')).toBeVisible();
  await page.getByRole('button', { name: 'Снять фото', exact: true }).click();
  await expect(page.getByRole('button', { name: 'Сделать снимок', exact: true })).toBeEnabled();
  await page.keyboard.press('Escape');
  await noTracks();
  await screenshot('12-media-ready');
  report.checks.push(
    'fake camera photo/video -> real multipart storage -> real Go processing, retake/switch/close stops tracks',
  );
  await page.getByRole('button', { name: 'Закрыть воспоминание', exact: true }).click();
  for (const size of [
    { width: 360, height: 800 },
    { width: 430, height: 932 },
    { width: 768, height: 1024 },
    { width: 844, height: 390 },
    { width: 1440, height: 1000 },
  ]) {
    await page.setViewportSize(size);
    await screenshot('world-' + size.width);
    if (size.width <= 800 || (size.width <= 950 && size.height <= 500))
      await nav().getByRole('button', { name: 'Список', exact: true }).click();
    await screenshot('library-' + size.width);
    await page.locator('.memory-list-open').filter({ hasText: 'Вечер у реки' }).click();
    await screenshot('memory-' + size.width);
    await page.getByRole('button', { name: 'Редактировать', exact: true }).click();
    await screenshot('editor-' + size.width);
    await page.getByRole('button', { name: 'Закрыть воспоминание', exact: true }).click();
    if (size.width <= 800 || (size.width <= 950 && size.height <= 500))
      await nav().getByRole('button', { name: 'Профиль', exact: true }).click();
    else await page.locator('.profile-button').click();
    for (const section of [
      'profile',
      'friends',
      'audience-groups',
      'access-categories',
      'tags',
      'collections',
      'storage',
      'audit',
    ]) {
      await settingsSection(page, section);
      await expect(nav()).toBeVisible();
      await screenshot('settings-' + section + '-' + size.width);
      assert.ok(
        await page.locator('.settings-content').evaluate((n) => n.scrollWidth <= n.clientWidth + 1),
        section + ': overflow',
      );
    }
    await closeSettings(page);
  }
  assert.deepEqual(report.errors, []);
} catch (failure) {
  report.failure = failure.message;
  await page.screenshot({ path: folder + '/failure.png' });
  console.error(failure.message, await page.locator('.form-error,.toast').allTextContents());
  process.exitCode = 1;
} finally {
  if (session) {
    try {
      const current = await (await context.request.get(origin + '/api/v1/auth/session')).json();
      await request(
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
const violations = report.scenes.flatMap((scene) =>
  scene.violations.map((rule) => ({
    scene: scene.scene,
    id: rule.id,
    nodes: rule.nodes.map((n) => n.target),
  })),
);
console.log(
  JSON.stringify({
    scenes: report.scenes.length,
    checks: report.checks,
    violations,
    cleanup: report.cleanup,
  }),
);
assert.deepEqual(
  violations,
  [],
  'Accessibility violations; inspect reports/ux-revision/acceptance.json',
);

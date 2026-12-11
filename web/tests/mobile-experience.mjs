// Isolated Chrome contexts. GPS and keyboard-sized viewports are simulated;
// physical iOS/Android remain a release gate. Local Mailpit receives all email.
import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { randomBytes } from 'node:crypto';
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
  mailpit = 'http://localhost:8025';
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const report = {
  started: new Date().toISOString(),
  scenes: [],
  checks: [],
  console: [],
  pageErrors: [],
  externalFailures: [],
};
await mkdir('reports/mobile', { recursive: true });
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const nav = (page) => page.getByRole('navigation', { name: 'Основная навигация' });
async function fresh(viewport = { width: 390, height: 844 }, extra = {}) {
  const context = await browser.newContext({ viewport, isMobile: true, hasTouch: true, ...extra });
  context.setDefaultTimeout(20000);
  const page = await context.newPage();
  page.on('console', (message) => {
    if (['warning', 'error'].includes(message.type()))
      report.console.push({
        type: message.type(),
        text: message.text(),
        url: message.location().url,
      });
  });
  page.on('pageerror', (error) => report.pageErrors.push(error.message));
  page.on('response', (response) => {
    if (response.status() >= 400 && !response.url().startsWith(origin))
      report.externalFailures.push({ url: response.url(), status: response.status() });
  });
  await page.goto(origin);
  await expect(page.getByRole('button', { name: 'Перейти к моему местоположению' })).toBeEnabled({
    timeout: 60000,
  });
  await expect(page.locator('.map-canvas')).toHaveAttribute('aria-busy', 'false', {
    timeout: 60000,
  });
  return { context, page };
}
async function audit(page, name) {
  report.scenes.push(await auditAccessibility(page, name));
  assert.ok(
    await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth),
    name + ': document overflow',
  );
}
async function geometry(page) {
  await expect
    .poll(async () =>
      page.evaluate(() => {
        const stage = document.querySelector('.globe-stage').getBoundingClientRect(),
          canvas = document.querySelector('canvas.maplibregl-canvas').getBoundingClientRect(),
          search = document.querySelector('.place-search').getBoundingClientRect(),
          navigation = document.querySelector('.mobile-navigation').getBoundingClientRect();
        return (
          Math.abs(stage.height - canvas.height) < 1 &&
          Math.abs(stage.width - canvas.width) < 1 &&
          stage.top >= search.bottom &&
          stage.bottom <= navigation.top + 1 &&
          navigation.bottom <= visualViewport.height + 1
        );
      }),
    )
    .toBe(true);
  const small = await page
    .locator(
      '.mobile-navigation button, .map-tools>button, .place-search>button, .locale-select, .maplibregl-ctrl-attrib-button',
    )
    .evaluateAll((nodes) =>
      nodes
        .filter((n) => n.getClientRects().length)
        .map((n) => ({
          name: n.getAttribute('aria-label') || n.textContent,
          width: n.getBoundingClientRect().width,
          height: n.getBoundingClientRect().height,
        }))
        .filter((n) => n.width < 44 || n.height < 44),
    );
  assert.deepEqual(small, [], 'primary touch targets below 44px');
}
async function snapshot(page, name) {
  await page.screenshot({ path: 'reports/mobile/' + name + '.png' });
}
async function camera(page) {
  return page.evaluate(() =>
    Object.entries(localStorage)
      .filter(([k]) => k.startsWith('memoryplanet:camera:'))
      .map(([k, v]) => [k, JSON.parse(v)]),
  );
}
async function mailURL(email, path) {
  for (let i = 0; i < 90; i++) {
    const inbox = await (await fetch(mailpit + '/api/v1/messages')).json();
    for (const item of inbox.messages.filter((m) => m.To.some((to) => to.Address === email))) {
      const detail = await (await fetch(mailpit + '/api/v1/message/' + item.ID)).json();
      const url = detail.Text.match(
        new RegExp('http://localhost:8088/' + path + '#token=[^\\s]+'),
      )?.[0];
      if (url) return url;
    }
    await wait(300);
  }
  throw new Error('No ' + path + ' mail for synthetic account');
}
async function login(page, email, password) {
  await nav(page).getByRole('button', { name: 'Войти', exact: true }).click();
  await page.getByLabel('Email', { exact: true }).fill(email);
  await page.getByLabel('Пароль', { exact: true }).fill(password);
  await page.getByRole('dialog').getByRole('button', { name: 'Войти', exact: true }).click();
  await expect(page.getByRole('dialog')).toBeHidden();
  await expect(nav(page).getByRole('button', { name: 'Профиль', exact: true })).toBeVisible();
  await expect(page.getByRole('button', { name: 'Перейти к моему местоположению' })).toBeEnabled({
    timeout: 60000,
  });
}
try {
  for (const viewport of [
    { width: 360, height: 800 },
    { width: 390, height: 844 },
    { width: 430, height: 932 },
    { width: 844, height: 390 },
  ]) {
    const { context, page } = await fresh(viewport);
    const name = 'landing-' + viewport.width + 'x' + viewport.height;
    await geometry(page);
    await audit(page, name);
    await snapshot(page, name);
    await page.evaluate(() => {
      window.__testCanvas = document.querySelector('.maplibregl-canvas');
    });
    await nav(page).getByRole('button', { name: 'Места', exact: true }).click();
    await expect(page.getByRole('heading', { name: 'Места', exact: true })).toBeVisible();
    await audit(page, name + '-places');
    await snapshot(page, name + '-places');
    await page.locator('.destination-list button').filter({ hasText: 'Сеул' }).click();
    await expect(page.locator('.explore-panel')).toBeHidden();
    await expect(page.locator('.map-coordinate')).toContainText('37.56', { timeout: 15000 });
    assert.ok(
      await page.evaluate(
        () => window.__testCanvas === document.querySelector('.maplibregl-canvas'),
      ),
      'sheet remounted map',
    );
    await page.getByRole('button', { name: 'Настроить карту', exact: true }).click();
    await expect(page.getByRole('button', { name: 'Отдалить карту' })).toBeVisible();
    await page.getByRole('button', { name: 'Вернуться к предыдущему виду карты' }).click();
    await expect(page.locator('.map-coordinate')).toContainText('Земля', { timeout: 15000 });
    report.checks.push(name + ': geometry, 44px controls, city navigation, history, stable canvas');
    await context.close();
  }

  // Existing persistent demo account is usable and never deleted by this suite.
  const demo = JSON.parse(await readFile('.cache/deploy/demo-account.json', 'utf8'));
  const { context, page } = await fresh();
  await login(page, demo.email, demo.password);
  await nav(page).getByRole('button', { name: 'Список', exact: true }).click();
  await expect(page.locator('.memory-list-open').first()).toBeVisible();
  await audit(page, 'demo-library');
  await snapshot(page, 'demo-library');
  await page.locator('.memory-list-open').filter({ hasText: 'Ташкент' }).click();
  await expect(page.locator('.memory-panel')).toBeVisible();
  await audit(page, 'demo-memory');
  await snapshot(page, 'demo-memory');
  await page.locator('.memory-panel button.location-card').click();
  await expect(page.locator('.memory-panel')).toBeHidden();
  await expect(page.locator('.map-coordinate')).toContainText(/41\.(299|300)/, { timeout: 15000 });
  const before = await camera(page);
  await page.setViewportSize({ width: 844, height: 390 });
  await geometry(page);
  assert.deepEqual(
    (await camera(page)).map(([, v]) => v.center),
    before.map(([, v]) => v.center),
    'rotation changed selected place',
  );
  await snapshot(page, 'city-landscape');
  await page.setViewportSize({ width: 390, height: 844 });
  await geometry(page);
  await nav(page).getByRole('button', { name: 'Профиль', exact: true }).click();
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
    await expect(nav(page)).toBeVisible();
    const mapButton = await nav(page)
      .getByRole('button', { name: 'Карта', exact: true })
      .boundingBox();
    assert.ok(
      mapButton && mapButton.y + mapButton.height <= page.viewportSize().height,
      section + ': navigation left viewport',
    );
    await audit(page, 'mobile-settings-' + section);
    await snapshot(page, 'settings-' + section);
    assert.ok(
      await page.locator('.settings-content').evaluate((n) => n.scrollWidth <= n.clientWidth),
      section + ': content overflow',
    );
  }
  await closeSettings(page);
  await nav(page).getByRole('button', { name: 'Добавить', exact: true }).click();
  await page.locator('.maplibregl-canvas').tap({ position: { x: 170, y: 210 } });
  await page.getByRole('button', { name: 'Да, здесь', exact: true }).click();
  await page.getByLabel('Название', { exact: true }).fill('Мобильный черновик — не сохранять');
  page.once('dialog', (dialog) => dialog.dismiss());
  await nav(page).getByRole('button', { name: 'Карта', exact: true }).click();
  await expect(page.getByLabel('Название', { exact: true })).toHaveValue(
    'Мобильный черновик — не сохранять',
  );
  await page.getByRole('button', { name: 'Выбрать на карте', exact: true }).click();
  await snapshot(page, 'pick-location');
  await expect(page.getByRole('button', { name: 'Отменить выбор места' })).toBeVisible();
  await page.getByRole('button', { name: 'Отменить выбор места' }).click();
  await expect(page.getByLabel('Название', { exact: true })).toHaveValue(
    'Мобильный черновик — не сохранять',
  );
  await page.getByRole('button', { name: 'Выбрать на карте', exact: true }).click();
  await page.locator('.maplibregl-canvas').tap({ position: { x: 170, y: 210 } });
  await page.getByRole('button', { name: 'Да, здесь', exact: true }).click();
  await expect(page.locator('.choosing-point')).toHaveCount(0);
  await audit(page, 'mobile-editor');
  await snapshot(page, 'mobile-editor');
  // Approximation of keyboard-reduced visual viewport; not a physical keyboard test.
  await page.setViewportSize({ width: 390, height: 470 });
  await page.getByRole('button', { name: 'Сохранить на карте' }).scrollIntoViewIfNeeded();
  const saveBox = await page.getByRole('button', { name: 'Сохранить на карте' }).boundingBox();
  assert.ok(saveBox.y >= 0 && saveBox.y + saveBox.height <= 470);
  await snapshot(page, 'editor-reduced-height');
  await page.setViewportSize({ width: 390, height: 844 });
  page.once('dialog', (dialog) => dialog.accept());
  await page.getByRole('button', { name: 'Закрыть воспоминание' }).click();
  await nav(page).getByRole('button', { name: 'Профиль', exact: true }).click();
  await page.getByRole('button', { name: 'Выйти из аккаунта', exact: true }).click();
  await expect(nav(page).getByRole('button', { name: 'Войти', exact: true })).toBeVisible();
  report.checks.push(
    'persistent demo login, existing sample read only, all 8 settings sections and back navigation, rotation, dirty guard, point selection/cancel, reduced height, logout',
  );
  await context.close();

  // Override browser provider callbacks, not the application or map implementation.
  const gps = await fresh(
    { width: 390, height: 844 },
    { permissions: ['geolocation'], geolocation: { longitude: 126.978, latitude: 37.5665 } },
  );
  await gps.page.getByRole('button', { name: 'Перейти к моему местоположению' }).click();
  await expect(gps.page.locator('.map-coordinate')).toContainText('37.56', { timeout: 15000 });
  await gps.page.evaluate(() => {
    Object.defineProperty(navigator, 'geolocation', {
      configurable: true,
      value: {
        getCurrentPosition(success, error) {
          window.__gpsSuccess = success;
          window.__gpsError = error;
        },
      },
    });
  });
  const geoButton = gps.page.getByRole('button', { name: 'Перейти к моему местоположению' });
  for (const [code, text] of [
    [1, 'Доступ к местоположению запрещён'],
    [2, 'Браузер не смог определить координаты'],
    [3, 'Время ожидания местоположения истекло'],
  ]) {
    await geoButton.click();
    await expect(gps.page.locator('.location-progress')).toBeVisible();
    await gps.page.evaluate((code) => window.__gpsError({ code }), code);
    await expect(gps.page.locator('.map-notice')).toContainText(text);
    await expect(geoButton).toBeEnabled();
  }
  await geoButton.click();
  await gps.page.setViewportSize({ width: 430, height: 932 });
  await expect(gps.page.locator('.location-progress')).toBeVisible();
  await gps.page.evaluate(() =>
    window.__gpsSuccess({ coords: { longitude: 69.2401, latitude: 41.2995, accuracy: 18 } }),
  );
  await expect(gps.page.locator('.map-coordinate')).toContainText(/41\.(299|300)/, {
    timeout: 15000,
  });
  await expect(gps.page.getByRole('img', { name: 'Ваше местоположение' })).toBeVisible();
  await snapshot(gps.page, 'gps-success');
  const gpsBefore = await camera(gps.page);
  await geoButton.click();
  await gps.page
    .locator('.location-progress')
    .getByRole('button', { name: 'Отмена', exact: true })
    .click();
  await gps.page.evaluate(() =>
    window.__gpsSuccess({ coords: { longitude: 37, latitude: 55, accuracy: 18 } }),
  );
  await wait(1200);
  assert.deepEqual(await camera(gps.page), gpsBefore, 'cancelled GPS teleported camera');
  await geoButton.click();
  await gps.page.locator('.maplibregl-canvas').tap({ position: { x: 160, y: 180 } });
  await expect(gps.page.locator('.map-notice')).toContainText('вы переместили карту');
  await gps.page.evaluate(() =>
    window.__gpsSuccess({ coords: { longitude: 37, latitude: 55, accuracy: 18 } }),
  );
  await wait(1200);
  assert.deepEqual(
    await camera(gps.page),
    gpsBefore,
    'late GPS after manual interaction teleported camera',
  );
  await geoButton.click();
  await gps.page.evaluate(() =>
    window.__gpsSuccess({ coords: { longitude: 37.6173, latitude: 55.7558, accuracy: 18 } }),
  );
  await wait(150);
  await gps.page.locator('.maplibregl-canvas').tap({ position: { x: 160, y: 180 } });
  const interruptedFlight = await camera(gps.page);
  await wait(1300);
  assert.deepEqual(
    await camera(gps.page),
    interruptedFlight,
    'interrupted flight snapped back to its old destination',
  );
  report.checks.push(
    'Browser geolocation API with granted permission, GPS success across resize, permission denied, no provider coordinates, timeout, explicit cancellation, stale result after interaction',
  );
  await gps.context.close();

  // Full password recovery for a separate synthetic account, not the user's demo.
  const auth = await fresh();
  const handle = 'mobile_' + Date.now(),
    email = handle + '@example.test',
    password = 'Mobile-' + randomBytes(18).toString('base64url'),
    nextPassword = 'Reset-' + randomBytes(18).toString('base64url');
  await nav(auth.page).getByRole('button', { name: 'Войти', exact: true }).click();
  await auth.page.getByRole('button', { name: 'Впервые здесь? Создать аккаунт' }).click();
  await auth.page.getByLabel('Ваше имя', { exact: true }).fill('Мобильная проверка');
  await auth.page.getByLabel('Имя пользователя', { exact: true }).fill(handle);
  await auth.page.getByLabel('Email', { exact: true }).fill(email);
  await auth.page.getByLabel('Пароль', { exact: true }).fill(password);
  await audit(auth.page, 'mobile-registration');
  await auth.page.getByRole('button', { name: 'Создать аккаунт', exact: true }).click();
  await expect(auth.page.locator('.form-message')).toContainText('Проверьте почту');
  await auth.page
    .getByRole('button', { name: 'Не пришло письмо подтверждения', exact: true })
    .click();
  await auth.page.getByLabel('Email', { exact: true }).fill(email);
  await auth.page.getByRole('button', { name: 'Отправить письмо' }).click();
  await expect(auth.page.locator('.form-message')).toContainText('отправили новое письмо');
  await auth.page.goto(await mailURL(email, 'verify'));
  await auth.page.getByLabel('Пароль, выбранный при регистрации').fill(password);
  await auth.page.getByRole('button', { name: 'Подтвердить', exact: true }).click();
  await expect(auth.page.locator('.form-message')).toContainText('Адрес подтверждён');
  await auth.page.getByRole('button', { name: 'Не помню пароль', exact: true }).click();
  await auth.page.getByLabel('Email', { exact: true }).fill(email);
  await auth.page.getByRole('button', { name: 'Отправить письмо' }).click();
  await expect(auth.page.locator('.form-message')).toContainText('Если адрес зарегистрирован');
  await audit(auth.page, 'mobile-recovery');
  await snapshot(auth.page, 'password-recovery');
  const resetURL = await mailURL(email, 'reset');
  await auth.page.goto(resetURL);
  await auth.page.getByLabel('Пароль', { exact: true }).fill(nextPassword);
  await auth.page.getByRole('button', { name: 'Подтвердить', exact: true }).click();
  await expect(auth.page.locator('.form-message')).toContainText('Пароль изменён');
  const oldLogin = await auth.page.request.post(origin + '/api/v1/auth/login', {
    headers: { Origin: origin },
    data: { email, password },
  });
  assert.equal(oldLogin.status(), 401);
  const reuse = await auth.page.request.post(origin + '/api/v1/auth/password-resets', {
    headers: { Origin: origin },
    data: {
      token: new URLSearchParams(new URL(resetURL).hash.slice(1)).get('token'),
      new_password: nextPassword,
    },
  });
  assert.equal(reuse.status(), 400);
  await auth.page.getByLabel('Email', { exact: true }).fill(email);
  await auth.page.getByLabel('Пароль', { exact: true }).fill(nextPassword);
  await auth.page.getByRole('dialog').getByRole('button', { name: 'Войти', exact: true }).click();
  await expect(nav(auth.page).getByRole('button', { name: 'Профиль', exact: true })).toBeVisible();
  await auth.page.evaluate(async (password) => {
    const session = await (await fetch('/api/v1/auth/session')).json();
    const result = await fetch('/api/v1/me/deletion', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-CSRF-Token': session.csrf_token,
        'Idempotency-Key': crypto.randomUUID(),
        'If-Match': '"user:' + session.user.id + ':' + session.user.version + '"',
      },
      body: JSON.stringify({ current_password: password, confirmation: 'DELETE_ACCOUNT' }),
    });
    if (!result.ok) throw new Error('Synthetic mobile account cleanup failed: ' + result.status);
  }, nextPassword);
  report.checks.push(
    'registration, resend confirmation, Mailpit delivery, reset in browser, old password rejected, token replay rejected, new login, synthetic account cleanup',
  );
  await auth.context.close();

  assert.deepEqual(report.pageErrors, []);
  const relevant = report.console.filter((m) =>
    /content.security.policy|violat.*policy|ref_length|Expected value to be of type number|could not be loaded|Style image missing|Refused to load.*font/i.test(
      m.text,
    ),
  );
  assert.deepEqual(relevant, [], 'CSP, numeric style or missing sprite regression');
  assert.deepEqual(
    report.scenes.flatMap((s) =>
      s.violations.map((v) => ({
        scene: s.scene,
        id: v.id,
        targets: v.nodes.map((n) => n.target),
      })),
    ),
    [],
  );
  report.result = 'passed';
} catch (error) {
  report.result = 'failed';
  report.error = error.stack;
  throw error;
} finally {
  report.finished = new Date().toISOString();
  await writeFile('reports/mobile/acceptance.json', JSON.stringify(report, null, 2) + '\n');
  await browser.close();
}
console.log(
  JSON.stringify({
    result: report.result,
    scenes: report.scenes.length,
    checks: report.checks,
    externalFailures: report.externalFailures.length,
  }),
);

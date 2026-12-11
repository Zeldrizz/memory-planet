// Read-only browser diagnostic: records real MapLibre errors and network failures.
// A response-only probe observes map events; application files and runtime
// assets are unchanged. Diagnostic mode is anonymous; verification creates and
// deletes one synthetic account to check that an unsaved editor survives retry.
import { chromium, expect } from '@playwright/test';
import { mkdir, writeFile } from 'node:fs/promises';
const origin = 'http://localhost:8088';
const handle = 'maphealth_' + Date.now(),
  email = handle + '@example.test',
  password = 'Synthetic-map-health-2026!';
let session;
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const context = await browser.newContext({
  viewport: { width: 390, height: 844 },
  isMobile: true,
  hasTouch: true,
});
const page = await context.newPage(),
  folder = 'reports/map-resource-errors';
const report = {
  at: new Date().toISOString(),
  failures: [],
  responses: [],
  scenarios: [],
  pageErrors: [],
  warnings: [],
};
async function command(path, body, headers = {}) {
  const response = await context.request.post(origin + '/api/v1' + path, {
    data: body,
    headers: {
      Origin: origin,
      'Idempotency-Key': crypto.randomUUID(),
      ...(session ? { 'X-CSRF-Token': session.csrf_token } : {}),
      ...headers,
    },
  });
  if (!response.ok())
    throw new Error(path + ': HTTP ' + response.status() + ' ' + (await response.text()));
  return response.status() === 204 ? null : response.json();
}
async function ready() {
  await expect(page.getByRole('button', { name: 'Перейти к моему местоположению' })).toBeEnabled({
    timeout: 60000,
  });
  await expect(page.locator('.map-canvas')).toHaveAttribute('aria-busy', 'false', {
    timeout: 60000,
  });
}
async function camera() {
  return page.evaluate(() => ({
    center: window.__mpMap.getCenter().toArray(),
    zoom: window.__mpMap.getZoom(),
    bearing: window.__mpMap.getBearing(),
    pitch: window.__mpMap.getPitch(),
    epoch: window.__mpMapEpoch,
  }));
}
function sameCamera(before, after) {
  for (const key of ['zoom', 'bearing', 'pitch'])
    expect(Math.abs(after[key] - before[key])).toBeLessThan(0.000001);
  for (let i = 0; i < 2; i++)
    expect(Math.abs(after.center[i] - before.center[i])).toBeLessThan(0.000001);
}
await mkdir(folder, { recursive: true });
page.on('requestfailed', (request) =>
  report.failures.push({ url: request.url(), reason: request.failure()?.errorText }),
);
page.on('response', (response) => {
  if (response.status() >= 400)
    report.responses.push({ url: response.url(), status: response.status() });
});
page.on('pageerror', (error) => report.pageErrors.push(error.message));
page.on('console', (message) => {
  if (message.type() === 'warning') report.warnings.push(message.text());
});
await context.addInitScript(() => {
  window.__mpMapErrors = [];
});
await page.route('**/assets/Globe-*.js', async (route) => {
  const response = await route.fetch(),
    source = await response.text();
  const pattern = /(\w+)\.getCanvas\(\)\.addEventListener\(`webglcontextlost`/;
  if (!pattern.test(source)) throw new Error('Globe canvas setup changed; update diagnostic probe');
  const patched = source.replace(
    pattern,
    '(window.__mpMap=$1,window.__mpMapEpoch=(window.__mpMapEpoch||0)+1,$1.on(`error`,e=>{window.__mpMapErrors.push({name:e.error?.name,message:e.error?.message,url:e.error?.url,status:e.error?.status,sourceId:e.sourceId,tileState:e.tile?.state,tileKey:e.tile?.tileID?.key})}),$1.getCanvas()).addEventListener(`webglcontextlost`',
  );
  await route.fulfill({ response, body: patched });
});
try {
  await page.goto('http://localhost:8088');
  await expect.poll(() => page.evaluate(() => !!window.__mpMap)).toBe(true);
  await expect(page.getByRole('button', { name: 'Перейти к моему местоположению' })).toBeEnabled({
    timeout: 60000,
  });
  for (const [name, center, zoom, pitch] of [
    ['world', [20, 20], 1, 0],
    ['seoul', [126.978, 37.5665], 15.8, 52],
    ['moscow', [37.6173, 55.7558], 15.8, 52],
  ]) {
    await page.evaluate(
      ([center, zoom, pitch]) => window.__mpMap.jumpTo({ center, zoom, pitch }),
      [center, zoom, pitch],
    );
    await page.waitForTimeout(6000);
    report.scenarios.push({
      name,
      errors: await page.evaluate(() => window.__mpMapErrors.splice(0)),
      notice: await page.locator('.map-notice').allTextContents(),
    });
  }
  if (process.env.MP_MAP_VERIFY === '1') {
    // Moving away cancels obsolete real requests; this is not an outage.
    const pattern = '**/planet/*/*/*/*.pbf';
    await page.route(pattern, async (route) => {
      await new Promise((resolve) => setTimeout(resolve, 250));
      await route.continue();
    });
    for (const center of [
      [2.35, 48.85],
      [13.4, 52.52],
      [69.24, 41.3],
      [37.6173, 55.7558],
    ]) {
      await page.evaluate((center) => window.__mpMap.jumpTo({ center, zoom: 15.8 }), center);
      await page.waitForTimeout(40);
    }
    await page.unroute(pattern);
    await ready();
    await expect(page.locator('.map-notice')).toHaveCount(0);
    report.scenarios.push({
      name: 'rapid-pan-cancellations',
      errors: await page.evaluate(() => window.__mpMapErrors.splice(0)),
      notice: [],
    });
  }
  if (process.env.MP_MAP_FAILURES === '1') {
    for (const [name, pattern] of [
      ['tile-503', '**/planet/*/*/*/*.pbf'],
      ['glyph-503', '**/fonts/**/*.pbf'],
      ['sprite-503', '**/sprites/**'],
    ]) {
      await page.route(pattern, (route) =>
        route.fulfill({
          status: 503,
          contentType: 'text/plain',
          body: 'Synthetic resource failure',
        }),
      );
      await page.reload();
      await expect.poll(() => page.evaluate(() => !!window.__mpMap)).toBe(true);
      await page.waitForTimeout(5000);
      report.scenarios.push({
        name,
        errors: await page.evaluate(() => window.__mpMapErrors.splice(0)),
        notice: await page.locator('.map-notice').allTextContents(),
        labels: await page.evaluate(
          () =>
            window.__mpMap
              .queryRenderedFeatures()
              .filter((feature) => feature.layer.type === 'symbol').length,
        ),
      });
      await page.unroute(pattern);
      if (process.env.MP_MAP_VERIFY === '1' && name !== 'glyph-503') {
        await expect(page.locator('.map-notice')).toContainText(
          name === 'sprite-503' ? 'Не загрузились значки мест' : 'Не удалось загрузить часть карты',
        );
        const before = await camera();
        await page.screenshot({ path: folder + '/' + name + '.png' });
        await page.getByRole('button', { name: 'Восстановить карту', exact: true }).click();
        await expect
          .poll(() => page.evaluate(() => window.__mpMapEpoch))
          .toBeGreaterThan(before.epoch);
        await expect(
          page.getByRole('button', { name: 'Перейти к моему местоположению' }),
        ).toBeEnabled({ timeout: 60000 });
        await expect(page.locator('.map-canvas')).toHaveAttribute('aria-busy', 'false', {
          timeout: 60000,
        });
        await expect(page.locator('.map-notice')).toHaveCount(0);
        const after = await camera();
        sameCamera(before, after);
        report.scenarios.push({ name: name + '-retry', before, after, recovered: true });
      }
      if (process.env.MP_MAP_VERIFY === '1' && name === 'glyph-503') {
        await expect(page.locator('.map-canvas')).toHaveAttribute('aria-busy', 'false', {
          timeout: 60000,
        });
        await expect(page.locator('.map-notice')).toHaveCount(0);
        expect(
          report.warnings.some(
            (warning) =>
              warning.includes('Rendering codepoint') && warning.includes('locally instead'),
          ),
        ).toBe(true);
        expect(
          await page.evaluate(
            () =>
              window.__mpMap
                .queryRenderedFeatures()
                .filter((feature) => feature.layer.type === 'symbol').length,
          ),
        ).toBeGreaterThan(0);
        await page.screenshot({ path: folder + '/glyph-local-fallback.png' });
      }
    }
    await page.evaluate(() =>
      window.__mpMap.queryRenderedFeatures({ layers: ['missing-diagnostic-layer'] }),
    );
    report.scenarios.push({
      name: 'missing-layer-programming-error',
      errors: await page.evaluate(() => window.__mpMapErrors.splice(0)),
      notice: await page.locator('.map-notice').allTextContents(),
    });
    if (process.env.MP_MAP_VERIFY === '1')
      await expect(page.locator('.map-notice')).toContainText('На карте возникла ошибка');
  }
  report.styleResources = await page.evaluate(() => {
    const style = window.__mpMap.getStyle();
    return { glyphs: style.glyphs, sprite: style.sprite, sources: style.sources };
  });
  await page.screenshot({ path: folder + '/observed-map.png' });
  if (process.env.MP_MAP_VERIFY === '1') {
    // One isolated synthetic account; the unsaved draft never reaches the API.
    await command('/auth/register', {
      handle,
      email,
      password,
      display_name: 'Проверка карты',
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
    await page.reload();
    await ready();
    await page.evaluate(() =>
      window.__mpMap.jumpTo({ center: [37.6173, 55.7558], zoom: 15.8, pitch: 40 }),
    );
    await ready();
    await page
      .getByRole('navigation', { name: 'Основная навигация' })
      .getByRole('button', { name: 'Добавить', exact: true })
      .click();
    await page.locator('.maplibregl-canvas').click({ position: { x: 140, y: 210 } });
    await page.getByRole('button', { name: 'Да, здесь', exact: true }).click();
    await page.getByLabel('Название', { exact: true }).fill('Несохранённый вечер у реки');
    await page
      .getByLabel('Описание · необязательно', { exact: true })
      .fill('Текст не должен исчезнуть при восстановлении карты.');
    await page.getByRole('button', { name: 'Выбрать на карте', exact: true }).click();
    const pattern = '**/planet/*/*/*/*.pbf';
    await page.route(pattern, (route) =>
      route.fulfill({
        status: 503,
        contentType: 'text/plain',
        body: 'Synthetic draft recovery failure',
      }),
    );
    await page.evaluate(() =>
      window.__mpMap.jumpTo({ center: [69.2401, 41.2995], zoom: 15.8, pitch: 40 }),
    );
    await expect(page.locator('.map-notice')).toContainText('Не удалось загрузить часть карты', {
      timeout: 30000,
    });
    const before = await camera();
    await page.unroute(pattern);
    await page.getByRole('button', { name: 'Восстановить карту', exact: true }).click();
    await expect.poll(() => page.evaluate(() => window.__mpMapEpoch)).toBeGreaterThan(before.epoch);
    await ready();
    await expect(page.locator('.map-notice')).toHaveCount(0);
    const after = await camera();
    sameCamera(before, after);
    await page.getByRole('button', { name: 'Отменить выбор места', exact: true }).click();
    await expect(page.getByLabel('Название', { exact: true })).toHaveValue(
      'Несохранённый вечер у реки',
    );
    await expect(page.getByLabel('Описание · необязательно', { exact: true })).toHaveValue(
      'Текст не должен исчезнуть при восстановлении карты.',
    );
    report.scenarios.push({ name: 'unsaved-draft-retry', before, after, draftPreserved: true });
    await page.screenshot({ path: folder + '/draft-after-retry.png' });
    expect(report.pageErrors).toEqual([]);
  }
} catch (error) {
  report.failure = error.message;
  await page.screenshot({ path: folder + '/failure.png' });
  process.exitCode = 1;
} finally {
  if (session) {
    try {
      const current = await (await context.request.get(origin + '/api/v1/auth/session')).json();
      await command(
        '/me/deletion',
        { current_password: password, confirmation: 'DELETE_ACCOUNT' },
        { 'If-Match': `"user:${current.user.id}:${current.user.version}"` },
      );
      report.cleanup = true;
    } catch (error) {
      report.cleanupError = error.message;
      process.exitCode = 1;
    }
  }
  await writeFile(folder + '/observations.json', JSON.stringify(report, null, 2) + '\n');
  await browser.close();
}
console.log(JSON.stringify(report, null, 2));

// Public guest view, real tile failure and browser geolocation-unavailable state.
import { chromium, expect } from '@playwright/test';
import { mkdir, writeFile } from 'node:fs/promises';
const baseline = process.env.MP_MAP_NOTICE_BASELINE === '1';
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const context = await browser.newContext({
  viewport: { width: 390, height: 844 },
  isMobile: true,
  hasTouch: true,
  permissions: ['geolocation'],
});
await context.setGeolocation(null);
const page = await context.newPage(),
  directory = 'reports/map-resource-errors';
const report = { at: new Date().toISOString(), baseline };
await mkdir(directory, { recursive: true });
await page.route('**/assets/Globe-*.js', async (route) => {
  const response = await route.fetch(),
    source = await response.text();
  const pattern = /(\w+)\.getCanvas\(\)\.addEventListener\(`webglcontextlost`/;
  if (!pattern.test(source)) throw new Error('Globe canvas setup changed; update diagnostic probe');
  await route.fulfill({
    response,
    body: source.replace(
      pattern,
      '(window.__mpMap=$1,$1.getCanvas()).addEventListener(`webglcontextlost`',
    ),
  });
});
try {
  await page.goto('http://localhost:8088');
  await expect(page.getByRole('button', { name: 'Перейти к моему местоположению' })).toBeEnabled({
    timeout: 60000,
  });
  await expect(page.locator('.map-canvas')).toHaveAttribute('aria-busy', 'false', {
    timeout: 60000,
  });
  await page.route('**/planet/*/*/*/*.pbf', (route) =>
    route.fulfill({ status: 503, contentType: 'text/plain', body: 'Synthetic resource failure' }),
  );
  await page.evaluate(() =>
    window.__mpMap.jumpTo({ center: [37.6173, 55.7558], zoom: 15.8, pitch: 40 }),
  );
  await expect(page.locator('.map-notice')).toContainText('Не удалось загрузить часть карты', {
    timeout: 30000,
  });
  await page.waitForTimeout(1000);
  await page.getByRole('button', { name: 'Перейти к моему местоположению' }).click();
  await expect(page.locator('.map-notice')).toContainText(
    /Браузер не смог определить координаты|Время ожидания местоположения истекло/,
    { timeout: 25000 },
  );
  report.gpsNotice = await page.locator('.map-notice').innerText();
  report.unrelatedRetryVisible = await page
    .getByRole('button', { name: 'Восстановить карту', exact: true })
    .isVisible();
  await page.getByRole('button', { name: 'Закрыть уведомление карты' }).click();
  if (baseline) {
    await expect(page.locator('.map-notice')).toHaveCount(0);
    report.resourceFailureIncorrectlyHidden = true;
  } else {
    expect(report.unrelatedRetryVisible).toBe(false);
    await expect(page.locator('.map-notice')).toContainText('Не удалось загрузить часть карты');
    report.resourceNotice = await page.locator('.map-notice').innerText();
    await page.unroute('**/planet/*/*/*/*.pbf');
    await page.getByRole('button', { name: 'Восстановить карту', exact: true }).click();
    await expect(page.getByRole('button', { name: 'Перейти к моему местоположению' })).toBeEnabled({
      timeout: 60000,
    });
    await expect(page.locator('.map-canvas')).toHaveAttribute('aria-busy', 'false', {
      timeout: 60000,
    });
    await expect(page.locator('.map-notice')).toHaveCount(0);
    report.retryRecovered = true;
  }
  await page.screenshot({
    path: directory + '/overlapping-notices-' + (baseline ? 'before' : 'after') + '.png',
  });
} catch (error) {
  report.failure = error.message;
  process.exitCode = 1;
} finally {
  await writeFile(
    directory + '/overlapping-notices-' + (baseline ? 'before' : 'after') + '.json',
    JSON.stringify(report, null, 2) + '\n',
  );
  await browser.close();
}
console.log(JSON.stringify(report, null, 2));

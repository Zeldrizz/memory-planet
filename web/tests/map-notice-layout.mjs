// Anonymous, isolated browser contexts. The server is unchanged: only these
// contexts receive a real HTTP 503 response for their vector-tile requests.
import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';
const directory = 'reports/map-notice-layout';
await mkdir(directory, { recursive: true });
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const report = { started: new Date().toISOString(), scenes: [], errors: [] };
let activePage;
const tilePattern = '**/planet/*/*/*/*.pbf';
try {
  for (const viewport of [
    { width: 320, height: 740 },
    { width: 390, height: 844 },
    { width: 844, height: 390 },
    { width: 1440, height: 1000 },
  ]) {
    const context = await browser.newContext({
      viewport,
      isMobile: viewport.width < 1000,
      hasTouch: viewport.width < 1000,
    });
    let failedRequests = 0,
      recoveredResponses = 0,
      injectFailure = true;
    const page = await context.newPage();
    activePage = page;
    page.on('pageerror', (error) => report.errors.push(error.message));
    page.on('response', (response) => {
      if (!injectFailure && /\/planet\/.*\.pbf/.test(response.url()) && response.ok())
        recoveredResponses++;
    });
    await page.route(tilePattern, async (route) => {
      if (injectFailure) {
        failedRequests++;
        await route.fulfill({
          status: 503,
          contentType: 'text/plain',
          body: 'Synthetic tile outage for notice layout verification',
        });
      } else await route.continue();
    });
    const name = viewport.width + 'x' + viewport.height;
    await page.goto('http://localhost:8088');
    const notice = page.locator('.map-notice'),
      message = notice.locator('.map-notice-message');
    await expect(message).toContainText('Не удалось загрузить часть карты', { timeout: 60000 });
    assert.ok(failedRequests > 0, 'The real tile request must receive HTTP 503');
    const retry = notice.getByRole('button', { name: 'Восстановить карту', exact: true });
    await expect(retry).toBeVisible();
    await page.evaluate(() => document.fonts.ready.then(() => undefined));
    const geometry = await notice.evaluate((element) => {
      const box = (node) => {
        const r = node.getBoundingClientRect();
        return {
          x: r.x,
          y: r.y,
          width: r.width,
          height: r.height,
          right: r.right,
          bottom: r.bottom,
        };
      };
      const message = element.querySelector('.map-notice-message'),
        close = element.querySelector('.map-notice-close'),
        retry = element.querySelector('.text-button');
      const style = getComputedStyle(message);
      return {
        notice: box(element),
        message: box(message),
        close: box(close),
        retry: box(retry),
        navigation: box(document.querySelector('.mobile-navigation')),
        lineHeight: parseFloat(style.lineHeight),
        fontSize: parseFloat(style.fontSize),
        messageScrollWidth: message.scrollWidth,
        messageClientWidth: message.clientWidth,
        noticeScrollWidth: element.scrollWidth,
        noticeClientWidth: element.clientWidth,
        documentWidth: document.documentElement.scrollWidth,
      };
    });
    const overlaps = (a, b) =>
      Math.min(a.right, b.right) > Math.max(a.x, b.x) + 0.5 &&
      Math.min(a.bottom, b.bottom) > Math.max(a.y, b.y) + 0.5;
    const { notice: n, message: m, close: c, retry: r } = geometry;
    assert.ok(
      n.x >= 0 && n.y >= 0 && n.right <= viewport.width + 1 && n.bottom <= viewport.height + 1,
      name + ': notice is outside viewport',
    );
    assert.ok(m.width >= 180, name + ': message squeezed into a narrow column');
    assert.ok(m.height / geometry.lineHeight <= 5.1, name + ': excessive line wrapping');
    assert.ok(
      r.y >= Math.max(m.bottom, c.bottom) + 3,
      name + ': retry must be on the next row with a gap',
    );
    for (const [a, b, label] of [
      [m, c, 'message/close'],
      [m, r, 'message/retry'],
      [c, r, 'close/retry'],
      [n, geometry.navigation, 'notice/navigation'],
    ])
      assert.ok(!overlaps(a, b), name + ': overlap ' + label);
    for (const [button, label] of [
      [c, 'close'],
      [r, 'retry'],
    ])
      assert.ok(
        button.width >= 44 && button.height >= 44,
        name + ': touch target below 44px: ' + label,
      );
    assert.ok(
      geometry.messageScrollWidth <= geometry.messageClientWidth &&
        geometry.noticeScrollWidth <= geometry.noticeClientWidth &&
        geometry.documentWidth <= viewport.width,
      name + ': horizontal overflow',
    );
    await page.screenshot({ path: directory + '/' + name + '-503.png' });
    await page.evaluate(() => {
      window.__noticeCanvasEvents = [];
      const canvas = document.querySelector('canvas.maplibregl-canvas');
      canvas.addEventListener('webglcontextlost', () =>
        window.__noticeCanvasEvents.push({
          event: 'lost',
          oldCanvas: canvas !== document.querySelector('canvas.maplibregl-canvas'),
        }),
      );
      canvas.addEventListener('webglcontextrestored', () =>
        window.__noticeCanvasEvents.push({
          event: 'restored',
          oldCanvas: canvas !== document.querySelector('canvas.maplibregl-canvas'),
        }),
      );
    });
    injectFailure = false;
    await retry.click();
    await expect(page.getByRole('button', { name: 'Перейти к моему местоположению' })).toBeEnabled({
      timeout: 60000,
    });
    await expect(page.locator('.map-canvas')).toHaveAttribute('aria-busy', 'false', {
      timeout: 60000,
    });
    await expect(notice).toHaveCount(0);
    assert.ok(recoveredResponses > 0, name + ': no successful tile response after Retry');
    await page.screenshot({ path: directory + '/' + name + '-recovered.png' });
    await expect
      .poll(() =>
        page.evaluate(() =>
          window.__noticeCanvasEvents.some((event) => event.event === 'lost' && event.oldCanvas),
        ),
      )
      .toBe(true);
    const oldCanvasEvents = await page.evaluate(() => window.__noticeCanvasEvents);
    report.scenes.push({
      name,
      viewport,
      geometry,
      failedRequests,
      recoveredResponses,
      recovered: true,
      oldCanvasEvents,
    });
    console.log(
      JSON.stringify({
        name,
        textWidth: m.width,
        lines: Math.round(m.height / geometry.lineHeight),
        recovered: true,
      }),
    );
    // Browser-provider failure is asynchronous, as on a real device; no timeout
    // delay or application state is injected.
    await page.evaluate(() =>
      Object.defineProperty(navigator, 'geolocation', {
        configurable: true,
        value: {
          getCurrentPosition(_success, error) {
            queueMicrotask(() => error({ code: 2, message: 'Synthetic unavailable provider' }));
          },
        },
      }),
    );
    await page.getByRole('button', { name: 'Перейти к моему местоположению' }).click();
    await expect(message).toContainText('Браузер не смог определить координаты');
    await expect(retry).toHaveCount(0);
    const gps = await notice.evaluate((element) => {
      const box = (node) => {
        const r = node.getBoundingClientRect();
        return {
          x: r.x,
          y: r.y,
          width: r.width,
          height: r.height,
          right: r.right,
          bottom: r.bottom,
        };
      };
      const message = element.querySelector('.map-notice-message');
      return {
        notice: box(element),
        message: box(message),
        close: box(element.querySelector('.map-notice-close')),
        lineHeight: parseFloat(getComputedStyle(message).lineHeight),
        scrollWidth: element.scrollWidth,
        clientWidth: element.clientWidth,
      };
    });
    assert.ok(
      gps.message.width >= 180 && gps.message.height / gps.lineHeight <= 6.1,
      name + ': GPS text too narrow',
    );
    assert.ok(
      gps.notice.x >= 0 &&
        gps.notice.y >= 0 &&
        gps.notice.right <= viewport.width + 1 &&
        gps.notice.bottom <= viewport.height + 1,
      name + ': GPS notice outside viewport',
    );
    assert.ok(
      !overlaps(gps.message, gps.close) && !overlaps(gps.notice, geometry.navigation),
      name + ': GPS message overlap',
    );
    assert.ok(
      gps.close.width >= 44 && gps.close.height >= 44 && gps.scrollWidth <= gps.clientWidth,
      name + ': GPS control geometry',
    );
    await page.screenshot({ path: directory + '/' + name + '-gps.png' });
    await notice.getByRole('button', { name: 'Закрыть уведомление карты' }).click();
    await expect(notice).toHaveCount(0);
    report.scenes.push({
      name: name + '-gps-unavailable',
      viewport,
      geometry: gps,
      dismissed: true,
    });
    await context.close();
  }
  assert.deepEqual(report.errors, [], 'Uncaught browser errors');
  report.passed = true;
} catch (error) {
  report.failure = String(error.stack || error);
  if (activePage && !activePage.isClosed()) {
    await activePage.screenshot({ path: directory + '/failure.png' });
    report.failureState = await activePage.evaluate(() => ({
      notice: document.querySelector('.map-notice')?.textContent,
      canvasEvents: window.__noticeCanvasEvents,
      gpsDisabled: document.querySelector('.map-tools .busy') !== null,
    }));
  }
  process.exitCode = 1;
} finally {
  await browser.close();
  report.finished = new Date().toISOString();
  await writeFile(directory + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
}

// Synthetic API fixtures; real Chromium layout and touch input. No server mutations.
import { chromium } from '@playwright/test';
import { readFile, mkdir } from 'node:fs/promises';
import assert from 'node:assert/strict';
const dir = process.env.E2E_REPORT_DIR ?? '/tmp/memoryplanet-mobile-memory-ui';
const phase = 'after';
const origin = process.env.E2E_ORIGIN || 'http://127.0.0.1:15174';
await mkdir(dir + '/' + phase, { recursive: true });
const browser = await chromium.launch({
  executablePath: process.env.E2E_CHROME ?? '/usr/bin/google-chrome',
  headless: true,
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const configuration = await fetch(process.env.E2E_MAP_CONFIG_URL ?? origin + '/api/v1/map/config');
assert.ok(configuration.ok, 'Map configuration is unavailable');
const config = await configuration.json();
const photo = await readFile(new URL('./fixtures/seoul-synthetic.jpg', import.meta.url));
const memory = {
  id: 'memory-check',
  title: 'Прогулка по Ташкенту',
  body_markdown: 'Вечер в городе',
  state: 'PUBLISHED',
  version: 1,
  owner_id: 'design-check',
  owner_name: 'Путешественник',
  collection_ids: [],
  tag_ids: [],
  location: { lat: 41.31, lon: 69.28, source: 'MANUAL' },
  media: [1, 2].map((i) => ({
    id: 'photo-' + i,
    kind: 'IMAGE',
    state: 'READY',
    variants: [
      { id: 'display-' + i, role: 'DISPLAY' },
      { id: 'thumb-' + i, role: 'THUMBNAIL' },
    ],
  })),
};
try {
  for (const width of [390, 768, 1440]) {
    const context = await browser.newContext({
      viewport: { width, height: width === 768 ? 1024 : 900 },
      hasTouch: width === 390,
      isMobile: width === 390,
      locale: 'ru-RU',
    });
    const page = await context.newPage();
    page.on('dialog', (dialog) => dialog.accept());
    const errors = [];
    page.on('pageerror', (err) => errors.push(err.message));
    await page.route('**/api/v1/**', async (route) => {
      const path = new URL(route.request().url()).pathname;
      if (path.endsWith('/map/config')) return route.fulfill({ json: config });
      if (path.endsWith('/auth/session'))
        return route.fulfill({
          json: {
            csrf_token: 'synthetic',
            user: {
              id: 'design-check',
              display_name: 'Путешественник',
              email: 'design@example.invalid',
              handle: 'traveler',
              locale: 'ru',
              display_timezone: 'UTC',
              state: 'ACTIVE',
              version: 1,
            },
          },
        });
      if (path.endsWith('/memory-filters'))
        return route.fulfill({ json: { authors: [], categories: [], tags: [], collections: [] } });
      if (path.endsWith('/collections'))
        return route.fulfill({
          json: {
            items: [
              {
                id: 'album-1',
                name: 'Лето в Ташкенте',
                title: 'Лето в Ташкенте',
                owner_id: 'design-check',
              },
              {
                id: 'album-2',
                name: 'Семейные прогулки',
                title: 'Семейные прогулки',
                owner_id: 'design-check',
              },
            ],
          },
        });
      if (path.endsWith('/memories')) return route.fulfill({ json: { items: [memory] } });
      if (path.endsWith('/memories/memory-check')) return route.fulfill({ json: memory });
      if (path.startsWith('/api/v1/media/'))
        return route.fulfill({ contentType: 'image/jpeg', body: photo });
      return route.fulfill({
        json: {
          items: [],
          viewport_id: new URL(route.request().url()).searchParams.get('viewport_id'),
        },
      });
    });
    await page.goto(origin);
    const nav = page.getByRole('navigation');
    await nav.getByRole('button', { name: 'Профиль', exact: true }).waitFor();
    await nav.getByRole('button', { name: 'Добавить', exact: true }).click();
    await page.locator('.maplibregl-canvas').click({ position: { x: 180, y: 180 } });
    await page.getByRole('button', { name: 'Да, здесь', exact: true }).click();
    await page.getByRole('heading', { name: 'Новое воспоминание', exact: true }).waitFor();
    await page.screenshot({ path: `${dir}/${phase}/form-${width}.png` });
    await page.locator('.classification-fields').first().scrollIntoViewIfNeeded();
    await page.screenshot({ path: `${dir}/${phase}/albums-${width}.png` });
    await page.getByRole('button', { name: 'Создать альбом', exact: true }).click();
    const albumName = page.getByLabel('Название альбома', { exact: true });
    assert.equal(await albumName.evaluate((element) => getComputedStyle(element).fontSize), '16px');
    await page.screenshot({ path: `${dir}/${phase}/album-create-${width}.png` });
    await page.getByRole('button', { name: 'Отменить создание альбома' }).click();

    if (phase === 'after') {
      assert.equal(
        await page
          .getByLabel('День воспоминания', { exact: true })
          .evaluate((el) => el.closest('details') === null),
        true,
        'Date is hidden in disclosure',
      );
      assert.equal(
        await page.locator('body').evaluate((el) => el.scrollWidth > innerWidth),
        false,
        'Page overflows',
      );
    }
    await page.getByRole('button', { name: 'Закрыть воспоминание', exact: true }).click();
    await nav.getByRole('button', { name: 'Список', exact: true }).click();
    await page.screenshot({ path: `${dir}/${phase}/list-${width}.png` });
    await page.locator('.memory-list-open:visible').filter({ hasText: memory.title }).click();
    await page.locator('.photo-open').first().click();
    await page.locator('.lightbox').waitFor();
    await page.screenshot({ path: `${dir}/${phase}/photo-${width}.png` });
    if (phase === 'after') {
      const image = page.locator('.lightbox-image-stage img');
      if (width === 390) {
        const cdp = await context.newCDPSession(page);
        const stage = await page.locator('.lightbox-image-stage').boundingBox();
        const controls = await page.locator('.lightbox-close').boundingBox();
        const center = { x: stage.x + stage.width / 2, y: stage.y + stage.height / 2 };
        const points = (radius, dx = 0) => [
          { x: center.x - radius + dx, y: center.y, id: 1 },
          { x: center.x + radius + dx, y: center.y, id: 2 },
        ];
        await cdp.send('Input.dispatchTouchEvent', { type: 'touchStart', touchPoints: points(40) });
        for (let radius = 44; radius <= 100; radius += 4) {
          await cdp.send('Input.dispatchTouchEvent', {
            type: 'touchMove',
            touchPoints: points(radius),
          });
          await page.waitForTimeout(16);
        }
        await cdp.send('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] });
        const transform = await image.getAttribute('style');
        assert.match(transform, /scale\(2\.5\)/);
        assert.equal(
          await page.evaluate(() => visualViewport.scale),
          1,
          'The page zoomed instead of the photo',
        );
        assert.deepEqual(
          await page.locator('.lightbox-close').boundingBox(),
          controls,
          'Controls moved with the image',
        );
        assert.match(
          await page.locator('.lightbox > p').innerText(),
          /1 \/ 2/,
          'Pinch unexpectedly selected another photo',
        );
        const finger = (x) => [{ x, y: center.y, id: 1 }];
        await cdp.send('Input.dispatchTouchEvent', {
          type: 'touchStart',
          touchPoints: finger(center.x),
        });
        for (let delta = 10; delta <= 80; delta += 10) {
          await cdp.send('Input.dispatchTouchEvent', {
            type: 'touchMove',
            touchPoints: finger(center.x + delta),
          });
        }
        await cdp.send('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] });
        assert.match(await image.getAttribute('style'), /translate3d\(80px/);
        assert.match(
          await page.locator('.lightbox > p').innerText(),
          /1 \/ 2/,
          'Panning changed the photo',
        );
        await page.screenshot({ path: `${dir}/${phase}/photo-pinched-${width}.png` });
        await image.dblclick();
        await cdp.detach();
      }

      await image.dblclick();
      assert.match(await image.getAttribute('style'), /scale\(2/);
      await page.getByRole('button', { name: 'Следующее фото' }).click();
      assert.match(
        await page.locator('.lightbox-image-stage img').getAttribute('style'),
        /scale\(1\)/,
      );
    }
    assert.deepEqual(errors, []);
    console.log(phase, width, 'OK');
    await context.close();
  }
} finally {
  await browser.close();
}

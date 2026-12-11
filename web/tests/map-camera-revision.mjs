// Isolated anonymous contexts; measures rendered globe pixels, not merely canvas bounds.
import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';
const baseline = process.env.MAP_CAMERA_BASELINE === '1';
const directory = 'reports/map-revision/' + (baseline ? 'before' : 'after');
await mkdir(directory, { recursive: true });
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const report = {
  started: new Date().toISOString(),
  baseline,
  scenes: [],
  failures: [],
  errors: [],
};
const key = 'memoryplanet:camera:visitor';
const nav = (page) => page.getByRole('navigation', { name: 'Основная навигация' });
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
async function ready(page) {
  await expect(page.getByRole('button', { name: 'Перейти к моему местоположению' })).toBeEnabled({
    timeout: 60000,
  });
  await expect(page.locator('.map-canvas')).toHaveAttribute('aria-busy', 'false', {
    timeout: 60000,
  });
  await wait(400);
}
async function stored(page) {
  return page.evaluate((key) => JSON.parse(localStorage.getItem(key)), key);
}
async function fresh(viewport, camera) {
  const context = await browser.newContext({
    viewport,
    isMobile: viewport.width < 768,
    hasTouch: viewport.width < 768,
    permissions: ['geolocation'],
    geolocation: { latitude: 37.5665, longitude: 126.978 },
  });
  const page = await context.newPage();
  page.on('pageerror', (error) => report.errors.push(error.message));
  if (camera)
    await context.addInitScript(
      ({ key, camera }) => localStorage.setItem(key, JSON.stringify(camera)),
      { key, camera },
    );
  await page.goto('http://localhost:8088');
  await ready(page);
  return { context, page };
}
async function measure(page, name, enforceCenter = true) {
  await ready(page);
  const canvas = page.locator('canvas.maplibregl-canvas');
  const png = await canvas.screenshot({
    path: directory + '/' + name + '-canvas.png',
    style:
      '.map-tools, .map-coordinate, .map-hint, .maplibregl-control-container, .maplibregl-control-container *, .maplibregl-marker, .map-notice, .location-progress { visibility: hidden !important; }',
  });
  const pixels = await page.evaluate(async (base64) => {
    const image = new Image();
    image.src = 'data:image/png;base64,' + base64;
    await image.decode();
    const canvas = document.createElement('canvas');
    canvas.width = image.width;
    canvas.height = image.height;
    const context = canvas.getContext('2d');
    context.drawImage(image, 0, 0);
    const { data, width, height } = context.getImageData(0, 0, canvas.width, canvas.height);
    // The disk's land/water are bright; the surrounding navy sky is dark.
    // Largest connected bright component excludes detached map text outside its limb.
    const seen = new Uint8Array(width * height),
      queue = new Int32Array(width * height);
    const raw = new Uint8Array(width * height);
    for (let i = 0; i < raw.length; i++)
      raw[i] = data[i * 4] + data[i * 4 + 1] + data[i * 4 + 2] > 340 ? 1 : 0;
    // Erode by 3px: thin labels/halos at the limb must not shift disk bounds.
    const core = new Uint8Array(raw.length);
    for (let y = 3; y < height - 3; y++)
      for (let x = 3; x < width - 3; x++) {
        let solid = true;
        for (let dy = -3; solid && dy <= 3; dy++)
          for (let dx = -3; dx <= 3; dx++)
            if (!raw[(y + dy) * width + x + dx]) {
              solid = false;
              break;
            }
        core[y * width + x] = solid ? 1 : 0;
      }
    const bright = (i) => core[i] === 1;
    let largest = { area: 0, left: 0, right: 0, top: 0, bottom: 0 };
    for (let index = 0; index < seen.length; index++) {
      if (seen[index] || !bright(index)) continue;
      let head = 0,
        tail = 1;
      queue[0] = index;
      seen[index] = 1;
      let left = width,
        right = 0,
        top = height,
        bottom = 0;
      while (head < tail) {
        const i = queue[head++],
          x = i % width,
          y = Math.floor(i / width);
        left = Math.min(left, x);
        right = Math.max(right, x);
        top = Math.min(top, y);
        bottom = Math.max(bottom, y);
        for (const next of [
          x > 0 ? i - 1 : -1,
          x < width - 1 ? i + 1 : -1,
          y > 0 ? i - width : -1,
          y < height - 1 ? i + width : -1,
        ]) {
          if (next < 0 || seen[next] || !bright(next)) continue;
          seen[next] = 1;
          queue[tail++] = next;
        }
      }
      if (tail > largest.area) largest = { area: tail, left, right, top, bottom };
    }
    return {
      width,
      height,
      ...largest,
      centerX: (largest.left + largest.right) / 2,
      centerY: (largest.top + largest.bottom) / 2,
      dx: (largest.left + largest.right + 1 - width) / 2,
      dy: (largest.top + largest.bottom + 1 - height) / 2,
    };
  }, png.toString('base64'));
  const camera = await stored(page);
  const scene = {
    name,
    viewport: page.viewportSize(),
    camera,
    centerChecked: enforceCenter,
    pixels,
  };
  report.scenes.push(scene);
  await page.screenshot({ path: directory + '/' + name + '.png' });
  console.log(JSON.stringify(scene));
  if (enforceCenter) {
    const failures = [];
    if (pixels.area < 1000) failures.push('No visible globe disk');
    if (Math.abs(pixels.dx) > 4 || Math.abs(pixels.dy) > 4)
      failures.push('Visible globe center displaced >4px');
    if (
      pixels.top <= 3 ||
      pixels.bottom >= pixels.height - 4 ||
      pixels.left <= 3 ||
      pixels.right >= pixels.width - 4
    )
      failures.push('Globe clipped by viewport');
    for (const failure of failures) report.failures.push({ name, failure });
  }
}
try {
  for (const width of [320, 390, 430, 1440]) {
    const { context, page } = await fresh(
      { width, height: 844 },
      { center: [68, 29], zoom: 0.5, bearing: 0, pitch: 55 },
    );
    await measure(page, 'saved-tilted-' + width);
    await page.setViewportSize({ width: 844, height: 390 });
    await measure(page, 'rotated-tilted-' + width);
    await page.setViewportSize({ width, height: 844 });
    await measure(page, 'restored-portrait-' + width);
    await context.close();
  }
  const { context, page } = await fresh({ width: 390, height: 844 });
  await measure(page, 'initial-world');
  await nav(page).getByRole('button', { name: 'Места', exact: true }).click();
  await page.locator('.destination-list button').filter({ hasText: 'Сеул' }).click();
  await expect(page.locator('.map-coordinate')).toContainText('37.56', { timeout: 15000 });
  await ready(page);
  const city = await stored(page);
  assert.ok(city.pitch >= 45 && city.zoom >= 15, 'City 3D pitch must remain available');
  await measure(page, 'seoul-3d', false);
  await page.getByRole('button', { name: 'Настроить карту', exact: true }).click();
  for (let i = 0; i < 16; i++) {
    await page.getByRole('button', { name: 'Отдалить карту' }).click();
    await wait(360);
  }
  await measure(page, 'city-to-world');
  if (baseline) await page.getByRole('button', { name: 'Переключить наклон карты' }).click();
  else await expect(page.getByRole('button', { name: 'Переключить наклон карты' })).toBeDisabled();
  await measure(page, 'world-tilt-control');
  const before = await stored(page);
  await page.reload();
  await ready(page);
  const after = await stored(page);
  if (!baseline) {
    assert.ok(before.zoom < 0, 'Test must cover negative saved zoom');
    assert.deepEqual(after.center, before.center, 'Reload lost saved location');
    assert.equal(after.zoom, before.zoom, 'Reload lost negative zoom');
  }
  await measure(page, 'negative-zoom-reload');
  if (!baseline) {
    await page.evaluate(() => {
      window.__originalCanvas = document.querySelector('canvas.maplibregl-canvas');
    });
    const negativeView = await stored(page);
    await page.getByRole('button', { name: 'Перейти к моему местоположению' }).click();
    await wait(250);
    await page.setViewportSize({ width: 844, height: 390 });
    await expect(page.locator('.map-coordinate')).toContainText('37.56', { timeout: 15000 });
    await ready(page);
    const located = await stored(page);
    assert.ok(
      Math.abs(located.center[0] - 126.978) < 1e-7 && Math.abs(located.center[1] - 37.5665) < 1e-7,
      'Resize during GPS flight changed its target',
    );
    assert.ok(located.pitch >= 45, 'GPS city destination lost 3D pitch');
    await measure(page, 'gps-resized-destination', false);
    await page.setViewportSize({ width: 390, height: 844 });
    await ready(page);
    await page.getByRole('button', { name: 'Настроить карту', exact: true }).click();
    await page.getByRole('button', { name: 'Вернуться к предыдущему виду карты' }).click();
    await expect
      .poll(async () => Math.abs((await stored(page)).zoom - negativeView.zoom))
      .toBeLessThan(1e-7);
    await ready(page);
    const returned = await stored(page);
    for (let i = 0; i < 2; i++)
      assert.ok(
        Math.abs(returned.center[i] - negativeView.center[i]) < 1e-7,
        'History changed geographic location',
      );
    assert.ok(Math.abs(returned.zoom - negativeView.zoom) < 1e-7, 'History lost overview scale');
    await measure(page, 'history-world-after-gps');
    for (let i = 0; i < 4; i++) {
      await page.getByRole('button', { name: 'Отдалить карту' }).click();
      await wait(360);
    }
    await ready(page);
    const floor = await stored(page);
    assert.ok(floor.zoom < -2, 'Globe latitude-adjusted zoom floor below -2 must be tested');
    await measure(page, 'latitude-zoom-floor', false);
    assert.ok(
      await page.evaluate(
        () => window.__originalCanvas === document.querySelector('canvas.maplibregl-canvas'),
      ),
      'Viewport changes remounted map',
    );
    await page.reload();
    await ready(page);
    const reloadedFloor = await stored(page);
    await measure(page, 'latitude-zoom-floor-reload', false);
    assert.ok(
      Math.abs(reloadedFloor.zoom - floor.zoom) < 1e-7,
      'Reload lost latitude-adjusted negative zoom',
    );
    for (let i = 0; i < 2; i++)
      assert.ok(
        Math.abs(reloadedFloor.center[i] - floor.center[i]) < 1e-7,
        'Reload lost location at latitude-adjusted floor',
      );
  }
  await context.close();
  if (!baseline) {
    const transition = await fresh(
      { width: 390, height: 844 },
      { center: [126.978, 37.5665], zoom: 6.5, bearing: 0, pitch: 0 },
    );
    await transition.page.getByRole('button', { name: 'Настроить карту', exact: true }).click();
    await transition.page.getByRole('button', { name: 'Переключить наклон карты' }).click();
    await expect.poll(async () => (await stored(transition.page)).pitch).toBeGreaterThan(0);
    assert.ok(
      (await stored(transition.page)).pitch < 20,
      'Transition must exercise limited tilt below the old toggle threshold',
    );
    await measure(transition.page, 'transition-limited-tilt', false);
    await transition.page.getByRole('button', { name: 'Переключить наклон карты' }).click();
    await expect.poll(async () => (await stored(transition.page)).pitch).toBe(0);
    await measure(transition.page, 'transition-tilt-off', false);
    await transition.context.close();
    assert.deepEqual(report.failures, [], 'Rendered globe geometry regression');
    assert.deepEqual(report.errors, [], 'Uncaught browser errors');
  }
  report.passed = baseline ? undefined : true;
} catch (error) {
  report.failed = String(error.stack || error);
  process.exitCode = 1;
} finally {
  report.finished = new Date().toISOString();
  await browser.close();
  await writeFile(directory + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
}

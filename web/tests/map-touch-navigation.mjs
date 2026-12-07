// Real production Globe/MapLibre/WebGL, native Chrome touch events. The blank
// style removes tile-provider timing from gesture tests; it uses planetStyle.
import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';

const origin = process.env.E2E_ORIGIN ?? 'http://127.0.0.1:15174';
const directory = process.env.E2E_REPORT_DIR ?? '/tmp/memoryplanet-map-touch';
await mkdir(directory, { recursive: true });
const browser = await chromium.launch({
  executablePath: process.env.E2E_CHROME ?? '/usr/bin/google-chrome',
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const report = { scenes: [], errors: [] };
const key = 'map-touch-camera';
try {
  for (const width of [360, 430]) {
    const context = await browser.newContext({
      viewport: { width, height: 780 },
      deviceScaleFactor: 2.4,
      isMobile: true,
      hasTouch: true,
    });
    const page = await context.newPage();
    page.on('pageerror', (error) => report.errors.push(error.message));
    await page.route('**/api/v1/map/config', (route) =>
      route.fulfill({ json: { style_url: origin + '/touch-style.json' } }),
    );
    await page.route('**/touch-style.json', (route) =>
      route.fulfill({
        json: {
          version: 8,
          sources: {},
          layers: [
            { id: 'background', type: 'background', paint: { 'background-color': '#eef1e8' } },
          ],
        },
      }),
    );
    const cdp = await context.newCDPSession(page);
    const stored = () => page.evaluate((name) => JSON.parse(localStorage.getItem(name)), key);
    async function fresh(zoom, pitch = 0) {
      await page.goto(origin + '/tests/map-touch.html');
      await page.evaluate(
        ({ key, zoom, pitch }) =>
          localStorage.setItem(
            key,
            JSON.stringify({ center: [69.311, 41.387], zoom, pitch, bearing: 0 }),
          ),
        { key, zoom, pitch },
      );
      await page.reload();
      await expect(page.locator('.map-loading')).toHaveCount(0, { timeout: 30000 });
      await expect(
        page.getByRole('button', { name: 'Перейти к моему местоположению' }),
      ).toBeEnabled();
      await page.waitForTimeout(250);
      await page.evaluate(() => (window.mapTouch.frames.length = 0));
    }
    const send = (type, touchPoints) => cdp.send('Input.dispatchTouchEvent', { type, touchPoints });
    async function gesture(from, to, { tap = false, stagger = false, release = true } = {}) {
      const before = await stored();
      if (tap) {
        await send('touchStart', [from[0]]);
        await page.waitForTimeout(35);
        await send('touchEnd', []);
        await page.waitForTimeout(80);
        await send('touchStart', [from[0]]);
        await page.waitForTimeout(20);
      }
      await send('touchStart', from);
      for (let step = 1; step <= 32; step++) {
        const p = step / 32;
        await send(
          'touchMove',
          from.map((point, i) => ({
            id: point.id,
            x: point.x + (to[i].x - point.x) * p,
            y: point.y + (to[i].y - point.y) * p,
          })),
        );
        await page.waitForTimeout(20);
      }
      if (release) {
        if (stagger) {
          const last = { id: from[1].id, ...to[1] };
          await send('touchEnd', [last]);
          for (let step = 1; step <= 4; step++) {
            await send('touchMove', [{ ...last, x: last.x + step * 2, y: last.y - step * 2 }]);
            await page.waitForTimeout(20);
          }
        }
        await send('touchEnd', []);
        await page.waitForTimeout(500);
      }
      return { before, after: await stored() };
    }
    async function record(name, result) {
      const frames = await page.evaluate(() => window.mapTouch.frames.splice(0));
      assert.ok(frames.length >= 10, name + ': gesture must actually reach the loaded map');
      let peakPixels = 0,
        peakZoom = 0;
      for (let i = 1; i < frames.length; i++) {
        const a = frames[i - 1],
          b = frames[i];
        const longitude = ((b.lon - a.lon + 540) % 360) - 180;
        const pixels =
          Math.hypot(longitude, (b.lat - a.lat) / Math.cos((a.lat * Math.PI) / 180)) *
          ((512 * 2 ** a.zoom) / 360);
        peakPixels = Math.max(peakPixels, pixels);
        peakZoom = Math.max(peakZoom, Math.abs(b.zoom - a.zoom));
      }
      assert.ok(peakPixels < width / 4, name + ': no screen-sized translation between frames');
      assert.ok(peakZoom < 0.25, name + ': no abrupt scale change between frames');
      const scene = { width, name, ...result, frames: frames.length, peakPixels, peakZoom };
      report.scenes.push(scene);
      console.log(JSON.stringify(scene));
    }
    const x = width / 2,
      y = 420;
    const from = [
      { id: 1, x: x - 85, y: y - 40 },
      { id: 2, x: x + 85, y: y + 40 },
    ];
    const to = [
      { x, y: y - 65 },
      { x: x + 70, y: y - 35 },
    ];
    await fresh(12.15, 60);
    for (let repeat = 0; repeat < 4; repeat++) {
      const result = await gesture(from, to, { stagger: true });
      assert.ok(result.after.zoom < result.before.zoom - 0.8, 'Mixed pinch must zoom out');
      assert.ok(Math.abs(result.after.pitch - 60) < 0.1, 'Zoom must not override the chosen tilt');
      await record('mixed-pinch-across-scales-' + repeat, result);
    }
    await fresh(11, 52);
    const retouch = await gesture(from, to, { tap: true, stagger: true });
    assert.ok(
      retouch.after.zoom < retouch.before.zoom - 0.8,
      'Tap then pinch must use both fingers',
    );
    await record('tap-then-pinch', retouch);

    for (const zoom of [16, 1.7]) {
      await fresh(zoom);
      const rotate = await gesture(
        [
          { id: 1, x: x - 65, y },
          { id: 2, x: x + 65, y },
        ],
        [
          { x: x - 46, y: y - 46 },
          { x: x + 46, y: y + 46 },
        ],
      );
      assert.ok(Math.abs(rotate.after.bearing) > 15, 'Two fingers must rotate both city and globe');
      await record('rotate-' + zoom, rotate);
      const pan = await gesture([{ id: 1, x, y }], [{ x: x + 65, y: y + 30 }]);
      assert.ok(Math.abs(pan.after.center[0] - pan.before.center[0]) > 1e-5, 'One finger must pan');
      await record('pan-' + zoom, pan);
    }
    // Approximate thumb positions from the supplied phone recording: one thumb
    // stays put while the other changes distance, angle and midpoint together.
    await fresh(11.8, 52);
    const beforeTrace = await stored();
    const thumb = [
      [173, 570],
      [173, 564],
      [169, 543],
      [168, 541],
      [161, 519],
      [154, 493],
      [146, 468],
      [138, 440],
      [136, 431],
      [151, 459],
    ];
    const tracePoints = ([leftX, leftY]) => [
      { id: 1, x: (leftX * width) / 432, y: ((leftY - 112) * 360) / 432 },
      { id: 2, x: (332 * width) / 432, y: (480 * 360) / 432 },
    ];
    await send('touchStart', tracePoints(thumb[0]));
    for (let index = 1; index < thumb.length; index++) {
      for (let step = 1; step <= 6; step++) {
        const p = step / 6;
        const previous = thumb[index - 1],
          next = thumb[index];
        await send(
          'touchMove',
          tracePoints([
            previous[0] + (next[0] - previous[0]) * p,
            previous[1] + (next[1] - previous[1]) * p,
          ]),
        );
        await page.waitForTimeout(20);
      }
    }
    await send('touchEnd', []);
    await page.waitForTimeout(500);
    const afterTrace = await stored();
    assert.ok(afterTrace.zoom > beforeTrace.zoom + 0.3, 'Thumb distance must control zoom');
    await record('recording-asymmetric-pinch', { before: beforeTrace, after: afterTrace });

    await fresh(16);
    const pitch = await gesture(
      [
        { id: 1, x: x - 50, y },
        { id: 2, x: x + 50, y },
      ],
      [
        { x: x - 50, y: y - 100 },
        { x: x + 50, y: y - 100 },
      ],
    );
    assert.ok(pitch.after.pitch > 10, 'Parallel fingers must tilt the city');
    await record('pitch', pitch);
    const zoomIn = await gesture(
      [
        { id: 1, x: x - 40, y },
        { id: 2, x: x + 40, y },
      ],
      [
        { x: x - 90, y },
        { x: x + 90, y },
      ],
    );
    assert.ok(zoomIn.after.zoom > zoomIn.before.zoom + 0.8, 'Spreading fingers must zoom in');
    await record('pinch-in', zoomIn);
    await fresh(16);
    const tapDrag = await gesture([{ id: 1, x, y }], [{ x, y: y + 100 }], { tap: true });
    assert.ok(
      tapDrag.after.zoom > tapDrag.before.zoom + 0.5,
      'One-finger tap-and-drag stays available',
    );
    await record('one-finger-tap-drag', tapDrag);
    await page.screenshot({ path: directory + '/touch-' + width + '.png' });
    await context.close();
  }
  assert.deepEqual(report.errors, []);
  console.log(JSON.stringify(report, null, 2));
} finally {
  await writeFile(directory + '/result.json', JSON.stringify(report, null, 2));
  await browser.close();
}

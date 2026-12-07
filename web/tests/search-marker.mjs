import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';

const origin = process.env.E2E_ORIGIN ?? 'http://127.0.0.1:15173';
const local = ['127.0.0.1', 'localhost'].includes(new URL(origin).hostname);
const publicOrigin = 'http://127.0.0.1:8080';
assert.ok(local || origin === publicOrigin);
const directory = process.env.E2E_REPORT_DIR ?? '/tmp/memoryplanet-search-marker';
await mkdir(directory, { recursive: true });
const report = { passed: false, scenarios: [], errors: [] };
const places = new Map([
  ['Marker test cafe', { coordinates: [69.285, 41.3055], id: 1, key: 'amenity', value: 'cafe' }],
  [
    'Marker test park with a reasonably long name',
    { coordinates: [69.2484, 41.3165], id: 2, key: 'leisure', value: 'park' },
  ],
]);
const cafe = [...places.keys()][0];
const park = [...places.keys()][1];
const browser = await chromium.launch({
  executablePath: process.env.E2E_CHROME ?? '/usr/bin/google-chrome',
  headless: true,
  args: ['--no-sandbox', '--enable-unsafe-swiftshader', '--disable-quic'],
});
const context = await browser.newContext({
  viewport: { width: 1440, height: 900 },
  locale: 'ru-RU',
});
await context.addInitScript(() => {
  localStorage.setItem(
    'memoryplanet:camera:visitor',
    JSON.stringify({ center: [69.28, 41.31], zoom: 12, pitch: 0, bearing: 0 }),
  );
});
const page = await context.newPage();
page.on('pageerror', (error) => report.errors.push(error.message));
// Deterministic public-place fixtures isolate marker behavior from changes in
// Photon search rankings. The map and the rest of the application are real.
// All application requests are read-only; no account or memory is created.
await page.route('**/api/v1/**', async (route) => {
  assert.equal(route.request().method(), 'GET');
  const url = new URL(route.request().url());
  if (url.pathname === '/api/v1/map/cities') {
    await route.fulfill({ json: { items: [] } });
  } else if (local) {
    const response = await route.fetch({ url: publicOrigin + url.pathname + url.search });
    await route.fulfill({ response });
  } else {
    await route.continue();
  }
});
await page.route('https://photon.komoot.io/api/**', async (route) => {
  const name = new URL(route.request().url()).searchParams.get('q');
  const place = places.get(name);
  await route.fulfill({
    json: {
      features: place
        ? [
            {
              geometry: { type: 'Point', coordinates: place.coordinates },
              properties: {
                name,
                osm_type: 'N',
                osm_id: place.id,
                osm_key: place.key,
                osm_value: place.value,
                type: 'house',
                city: 'Tashkent',
              },
            },
          ]
        : [],
    },
  });
});
const input = page.getByLabel('Поиск города, улицы или места', { exact: true });
const marker = page.locator('.search-place-marker');
const canvas = page.locator('.maplibregl-canvas');
async function begin(name = cafe) {
  await input.fill(name);
  await input.press('Enter');
  await expect(page.locator('.place-results button').first().locator('strong')).toHaveText(name);
  await page.locator('.place-results button').first().click();
  await expect(marker).toHaveCount(1);
  await expect(marker).toHaveAttribute('aria-label', 'Найденное место: ' + name);
}
async function select(name = cafe) {
  await begin(name);
  const coordinates = places.get(name).coordinates;
  await expect
    .poll(
      () =>
        page.evaluate(([lon, lat]) => {
          const camera = JSON.parse(localStorage.getItem('memoryplanet:camera:visitor') ?? 'null');
          return (
            !!camera &&
            Math.abs(camera.center[0] - lon) < 0.00001 &&
            Math.abs(camera.center[1] - lat) < 0.00001 &&
            Math.abs(camera.zoom - 16) < 0.01
          );
        }, coordinates),
      { timeout: 10000 },
    )
    .toBe(true);
  await expect(marker).toBeVisible();
  await expect(marker.locator('.search-place-marker-label')).toHaveText(name);
}
async function center() {
  const box = await canvas.boundingBox();
  assert.ok(box);
  return { x: box.x + box.width * 0.65, y: box.y + box.height * 0.55 };
}
async function drag(button = 'left') {
  const point = await center();
  await page.mouse.move(point.x, point.y);
  await page.mouse.down({ button });
  await page.mouse.move(point.x + 85, point.y + 45, { steps: 10 });
  await page.mouse.up({ button });
}
async function control(name) {
  const button = page.getByRole('button', { name, exact: true });
  if (!(await button.isVisible())) {
    await page.getByRole('button', { name: 'Настроить карту', exact: true }).click();
  }
  await button.click();
}
async function fits() {
  const caption = await marker.locator('.search-place-marker-label').boundingBox();
  const viewport = page.viewportSize();
  assert.ok(
    caption &&
      caption.x >= 0 &&
      caption.x + caption.width <= viewport.width + 1 &&
      caption.y >= 0 &&
      caption.y + caption.height <= viewport.height + 1,
  );
  const pin = await marker.boundingBox();
  const map = await canvas.boundingBox();
  assert.ok(
    pin &&
      map &&
      Math.abs(pin.x + pin.width / 2 - (map.x + map.width / 2)) < 40 &&
      Math.abs(pin.y + pin.height / 2 - (map.y + map.height / 2)) < 50,
  );
}
try {
  await page.goto(origin, { waitUntil: 'domcontentloaded' });
  await expect(page.locator('.map-canvas')).toHaveAttribute('aria-busy', 'false', {
    timeout: 60000,
  });
  await select();
  await fits();
  await page.screenshot({ path: directory + '/01-search-marker-desktop.png' });
  // Returning to the same coordinates must still show one marker, even if
  // MapLibre optimizes away most of the flight.
  await select();
  await select(park);
  await expect(marker).toHaveCount(1);
  report.scenarios.push(
    'Search flight preserves the named pin at the chosen point; repeated selections replace it without duplicates',
  );

  const movements = [
    ['zoom button', () => control('Приблизить карту')],
    ['drag', () => drag()],
    [
      'wheel',
      async () => {
        const point = await center();
        await page.mouse.move(point.x, point.y);
        await page.mouse.wheel(0, -240);
      },
    ],
    [
      'keyboard',
      async () => {
        await canvas.focus();
        await canvas.press('ArrowRight');
      },
    ],
    ['rotation', () => drag('right')],
    ['tilt button', () => control('Переключить наклон карты')],
    ['north button', () => control('Повернуть на север')],
    ['history button', () => control('Вернуться к предыдущему виду карты')],
  ];
  for (const [name, move] of movements) {
    await select();
    await move();
    await expect(marker).toHaveCount(0);
    report.scenarios.push(name + ' clears the search pin');
  }
  await begin(park);
  await drag();
  await expect(marker).toHaveCount(0);
  await page.waitForTimeout(1700);
  await expect(marker).toHaveCount(0);
  report.scenarios.push(
    'Interrupting the search flight removes the pin permanently for that selection',
  );

  await select();
  await page.setViewportSize({ width: 1000, height: 740 });
  await expect(marker).toHaveCount(0);
  await page.setViewportSize({ width: 390, height: 844 });
  await select(park);
  await fits();
  await page.screenshot({ path: directory + '/02-search-marker-mobile.png' });
  await drag();
  await expect(marker).toHaveCount(0);
  report.scenarios.push(
    'Resize clears the pin; mobile selection shows a readable label and subsequent drag clears it',
  );
  assert.deepEqual(report.errors, []);
  report.passed = true;
} finally {
  await writeFile(directory + '/marker.json', JSON.stringify(report, null, 2));
  await browser.close();
}
console.log(JSON.stringify(report));

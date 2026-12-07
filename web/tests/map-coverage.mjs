import { chromium } from 'playwright';
import { mkdir, writeFile } from 'node:fs/promises';
const scenes = [
  ['seoul-center', 126.978, 37.5665],
  ['seoul-residential', 126.924, 37.557],
  ['seoul-mall-coex', 127.059, 37.5125],
  ['seoul-park', 126.934, 37.528],
  ['seoul-outskirts', 127.047, 37.658],
  ['incheon-center', 126.7052, 37.4563],
  ['incheon-residential', 126.697, 37.493],
  ['incheon-songdo', 126.646, 37.389],
  ['incheon-mall', 126.662, 37.382],
  ['incheon-park', 126.755, 37.458],
  ['moscow-center', 37.6173, 55.7558],
  ['moscow-residential', 37.745, 55.649],
  ['moscow-mall', 37.54, 55.749],
  ['moscow-park', 37.603, 55.73],
  ['moscow-outskirts', 37.181, 55.985],
  ['tashkent-center', 69.2797, 41.3111],
  ['tashkent-residential', 69.199, 41.267],
  ['tashkent-mall', 69.246, 41.317],
  ['tashkent-park', 69.281, 41.353],
  ['tashkent-outskirts', 69.197, 41.344],
  ['world-new-york', -73.985, 40.748],
  ['world-sao-paulo', -46.655, -23.561],
  ['world-london', -0.127, 51.507],
  ['world-nairobi', 36.821, -1.286],
  ['world-cape-town', 18.424, -33.925],
  ['world-sydney', 151.209, -33.869],
  ['world-tokyo', 139.766, 35.681],
  ['world-delhi', 77.209, 28.614],
  ['rural-france', 2.473, 46.991],
  ['antimeridian-fiji', 179.96, -16.7],
  ['high-latitude-tromso', 18.955, 69.649],
  ['north-pole', 0, 89.9, 2],
];
const browser = await chromium.launch({
  executablePath: process.env.CHROME_PATH ?? '/usr/bin/google-chrome',
  headless: true,
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const page = await browser.newPage({ viewport: { width: 1280, height: 800 } });
await mkdir('reports/map-coverage', { recursive: true });
const results = [];
try {
  await page.goto('http://localhost:5173/tests/map-coverage.html');
  await page.waitForFunction(() => !!window.mapAcceptance, null, { timeout: 45000 });
  for (const [name, lon, lat, zoom = 16] of scenes) {
    const result = await page.evaluate(
      ([lon, lat, zoom]) => window.mapAcceptance.scene(lon, lat, zoom),
      [lon, lat, zoom],
    );
    results.push({ name, ...result });
    await page.screenshot({ path: 'reports/map-coverage/' + name + '.png' });
    console.log(
      JSON.stringify({
        name,
        buildings: result.buildings,
        labels: result.namedSymbols,
        errors: result.errors.length,
      }),
    );
    // This is a finite browsing acceptance sample, not a load test of the provider.
    await page.waitForTimeout(1000);
  }
} finally {
  await writeFile(
    'reports/map-coverage/results.json',
    JSON.stringify(
      {
        observedAt: new Date().toISOString(),
        renderer: 'MapLibre pinned in web/package-lock.json',
        device: 'headless Chrome / SwiftShader; NOT a GPU performance measurement',
        attribution: '© OpenStreetMap contributors; OpenFreeMap',
        scenes: results,
      },
      null,
      2,
    ) + '\n',
  );
  await browser.close();
}

// Populated memory cards against the real API and media processor. Only a newly
// created cardlayout_* account is changed; the user's demo data is never touched.
import assert from 'node:assert/strict';
import { mkdir, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';

const origin = process.env.E2E_ORIGIN ?? 'http://localhost:8088';
const directory = 'reports/memory-card-layout';
const password = 'Memory-card-layout-2026-synthetic!';
const report = {
  started: new Date().toISOString(),
  scenes: [],
  checks: [],
  errors: [],
  cleanup: false,
};
const browser = await chromium.launch({
  executablePath: process.env.CHROME_PATH ?? '/usr/bin/google-chrome',
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const setup = await browser.newContext({
  viewport: { width: 1440, height: 1000 },
  reducedMotion: 'reduce',
});
let session, page;
async function command(path, { method = 'GET', data, version } = {}) {
  const response = await setup.request.fetch(origin + '/api/v1' + path, {
    method,
    data,
    headers: {
      Origin: origin,
      'Idempotency-Key': crypto.randomUUID(),
      ...(session ? { 'X-CSRF-Token': session.csrf_token } : {}),
      ...(version ? { 'If-Match': version } : {}),
    },
  });
  assert.ok(response.ok(), `${path}: ${response.status()} ${await response.text()}`);
  return response.status() === 204 ? null : response.json();
}
async function openMemory(title) {
  if (await page.locator('.memory-panel').count())
    await page.getByRole('button', { name: 'Закрыть воспоминание', exact: true }).click();
  await page
    .getByRole('navigation', { name: 'Основная навигация' })
    .getByRole('button', { name: 'Список', exact: true })
    .click();
  await expect(page.locator('.memory-list')).toHaveAttribute('aria-busy', 'false');
  await page.locator('.memory-list').getByRole('button').filter({ hasText: title }).click();
  await expect(page.locator('.memory-content > h2')).toHaveText(title);
  await expect(page.getByRole('button', { name: 'Редактировать', exact: true })).toBeVisible();
}
async function scene(name) {
  const geometry = await page.locator('.memory-panel').evaluate((root) => {
    const rect = (node) => {
      const r = node.getBoundingClientRect();
      return { x: r.x, y: r.y, width: r.width, height: r.height, right: r.right, bottom: r.bottom };
    };
    const edit = root.querySelector('.memory-edit-button'),
      header = root.querySelector('.memory-toolbar'),
      bounds = rect(root),
      editBounds = rect(edit);
    const hit = document.elementFromPoint(
      editBounds.x + editBounds.width / 2,
      editBounds.y + editBounds.height / 2,
    );
    const grid = root.querySelector('.media-grid'),
      cards = [...grid.querySelectorAll('.media-tile')];
    const controls = [...root.querySelectorAll('button,a,summary,input,textarea,select')]
      .filter((node) => {
        if (!node.getClientRects().length || getComputedStyle(node).visibility === 'hidden')
          return false;
        let detail = node.closest('details:not([open])');
        while (detail) {
          if (!detail.querySelector(':scope>summary')?.contains(node)) return false;
          detail = detail.parentElement?.closest('details:not([open])');
        }
        const r = node.getBoundingClientRect();
        return (
          r.top >= header.getBoundingClientRect().bottom &&
          r.bottom <= bounds.bottom &&
          r.height > 0
        );
      })
      .map((node) => ({
        name: node.getAttribute('aria-label') || node.textContent.trim(),
        tag: node.tagName,
        ...rect(node),
        overflow: node.scrollWidth > node.clientWidth + 2,
      }));
    return {
      panel: bounds,
      scrollTop: root.scrollTop,
      scrollHeight: root.scrollHeight,
      clientHeight: root.clientHeight,
      overflow:
        root.scrollWidth > root.clientWidth + 1 ||
        document.documentElement.scrollWidth > innerWidth + 1,
      edit: {
        ...editBounds,
        name: edit.textContent,
        reachable: Boolean(hit && edit.contains(hit)),
        overflow: edit.scrollWidth > edit.clientWidth + 1,
      },
      close: rect(root.querySelector('[aria-label="Закрыть воспоминание"]')),
      grid: rect(grid),
      cards: cards.map(rect),
      images: [...root.querySelectorAll('.photo-open img')].map((image) => ({
        naturalWidth: image.naturalWidth,
        naturalHeight: image.naturalHeight,
        fit: getComputedStyle(image).objectFit,
        ...rect(image),
      })),
      controls,
    };
  });
  assert.equal(geometry.overflow, false, name + ': horizontal overflow');
  assert.equal(geometry.edit.reachable, true, name + ': sticky Edit is obscured');
  assert.equal(geometry.edit.name, 'Редактировать', name + ': Edit has no visible text');
  assert.equal(geometry.edit.overflow, false, name + ': Edit text clipped');
  assert.ok(geometry.edit.right <= geometry.close.x - 8, name + ': Edit overlaps Close');
  assert.ok(
    geometry.edit.width >= 44 && geometry.edit.height >= 44,
    name + ': Edit target too small',
  );
  for (const card of geometry.cards)
    assert.ok(
      Math.abs(card.width - geometry.grid.width) <= 2,
      name + ': media leaves an empty column (including last photo or mixed media)',
    );
  for (const image of geometry.images) {
    assert.ok(image.naturalWidth > 0, name + ': photo not loaded');
    assert.equal(image.fit, 'contain', name + ': photo cropped');
  }
  for (const control of geometry.controls) {
    assert.equal(control.overflow, false, name + ': text overflows in ' + control.name);
    assert.ok(
      control.x >= geometry.panel.x && control.right <= geometry.panel.right,
      name + ': control crosses panel edge: ' + control.name,
    );
    if (control.tag === 'BUTTON')
      assert.ok(
        control.width >= 43.5 && control.height >= 43.5,
        name + ': small button: ' + control.name,
      );
  }
  const screenshot = `${directory}/${name}.png`;
  await page.screenshot({ path: screenshot });
  report.scenes.push({ name, viewport: page.viewportSize(), screenshot, geometry });
}
await mkdir(directory, { recursive: true });
try {
  const handle = 'cardlayout_' + Date.now(),
    email = handle + '@example.test';
  await command('/auth/register', {
    method: 'POST',
    data: { handle, email, password, display_name: 'Анна — тест карточек', locale: 'ru' },
  });
  let token;
  await expect
    .poll(
      async () => {
        const inbox = await (
          await setup.request.get('http://localhost:8025/api/v1/messages')
        ).json();
        const letter = inbox.messages.find((message) =>
          message.To.some((to) => to.Address === email),
        );
        if (letter)
          token = (
            await (
              await setup.request.get('http://localhost:8025/api/v1/message/' + letter.ID)
            ).json()
          ).Text.match(/verify#token=([^\s]+)/)?.[1];
        return Boolean(token);
      },
      { timeout: 30000 },
    )
    .toBe(true);
  await command('/auth/verify-email', { method: 'POST', data: { token, password } });
  session = await command('/auth/login', { method: 'POST', data: { email, password } });
  page = await setup.newPage();
  await page.goto(origin);
  const imageFiles = await page.evaluate(() =>
    [
      [1600, 1000, '#d3bc97', 'Вечер у моря'],
      [900, 1600, '#8bb3c2', 'Прогулка по городу'],
      [1200, 1200, '#ada3c9', 'Выходной'],
    ].map(([width, height, color, text], index) => {
      const canvas = document.createElement('canvas');
      canvas.width = width;
      canvas.height = height;
      const context = canvas.getContext('2d');
      context.fillStyle = color;
      context.fillRect(0, 0, width, height);
      context.fillStyle = '#f6f3ec';
      context.fillRect(width * 0.12, height * 0.16, width * 0.76, height * 0.56);
      context.fillStyle = '#242331';
      context.font = '48px sans-serif';
      context.fillText(text, width * 0.15, height * 0.4);
      // Different aspect ratios are intentional. These are synthetic fixtures,
      // not screenshots of the product or approximations of map data.
      return {
        name: 'card-photo-' + index + '.png',
        mimeType: 'image/png',
        base64: canvas.toDataURL('image/png').split(',')[1],
      };
    }),
  );
  const pictures = imageFiles.map(({ name, mimeType, base64 }) => ({
    name,
    mimeType,
    buffer: Buffer.from(base64, 'base64'),
  }));
  const video = {
    name: 'clip.mp4',
    mimeType: 'video/mp4',
    buffer: await readFile('web/tests/fixtures/clip.mp4'),
  };
  const audio = {
    name: 'tone.wav',
    mimeType: 'audio/wav',
    buffer: await readFile('web/tests/fixtures/tone.wav'),
  };
  const document = {
    name: 'Заметки о поездке.txt',
    mimeType: 'text/plain',
    buffer: Buffer.from('Места, куда хочется вернуться.'),
  };
  const cases = [
    { key: 'landscape-photo', title: 'Вечер у моря', files: [pictures[0]] },
    {
      key: 'portrait-photo',
      title: 'Долгая прогулка по старым улицам и любимые места, куда хочется вернуться',
      files: [pictures[1]],
    },
    { key: 'photo-series', title: 'Три момента одного дня', files: pictures },
    {
      key: 'mixed-media',
      title: 'Фото, видео и звуки путешествия',
      files: [pictures[0], video, audio, document],
    },
  ];
  for (const item of cases) {
    console.log('Preparing card fixture:', item.key);
    const memory = await command('/memories', {
      method: 'POST',
      data: {
        title: item.title,
        body_markdown:
          'Неспешный день в городе.\n\nВстретились с друзьями, гуляли у воды и нашли уютное кафе.',
        location: {
          lat: 37.5665,
          lon: 126.978,
          source: 'MANUAL',
          place_label: 'Сеул, прогулка у ручья Чхонгечхон',
        },
      },
    });
    await command('/memories/' + memory.id + '/publish', {
      method: 'POST',
      version: `"memory:${memory.id}:${memory.version}"`,
    });
    await page.reload();
    await openMemory(item.title);
    await page.getByLabel('Файлы воспоминания', { exact: true }).setInputFiles(item.files);
    await expect
      .poll(
        async () => {
          const current = await command('/memories/' + memory.id);
          if (current.media.some((asset) => asset.state === 'FAILED'))
            throw new Error('Media processor failed for ' + item.key);
          return (
            current.media.length === item.files.length &&
            current.media.every((asset) => asset.state === 'READY')
          );
        },
        { timeout: 180000, intervals: [1000, 2000] },
      )
      .toBe(true);
  }
  const state = await setup.storageState();
  await page.close();
  for (const viewport of [
    { width: 320, height: 740 },
    { width: 390, height: 844 },
    { width: 768, height: 1024 },
    { width: 1440, height: 1000 },
    { width: 844, height: 390 },
  ]) {
    console.log('Inspecting cards at', viewport.width + 'x' + viewport.height);
    const context = await browser.newContext({
      viewport,
      hasTouch: viewport.width < 900,
      isMobile: viewport.width < 900,
      storageState: state,
      reducedMotion: 'reduce',
      locale: 'en-US',
    });
    try {
      page = await context.newPage();
      page.on('pageerror', (error) => report.errors.push(error.message));
      await page.goto(origin);
      await expect(page.locator('.map-canvas')).toHaveAttribute('aria-busy', 'false', {
        timeout: 90000,
      });
      for (const item of cases) {
        await openMemory(item.title);
        await expect(page.locator('.media-tile')).toHaveCount(item.files.length);
        for (const image of await page.locator('.photo-open img').all()) {
          await image.scrollIntoViewIfNeeded();
          await expect
            .poll(() => image.evaluate((node) => node.complete && node.naturalWidth > 0))
            .toBe(true);
        }
        const prefix = `${viewport.width}x${viewport.height}-${item.key}`;
        const panel = page.locator('.memory-panel');
        await panel.evaluate((root) => {
          root.scrollTop = 0;
        });
        let part = 0;
        while (true) {
          await scene(prefix + '-' + ++part);
          const end = await panel.evaluate((root) => {
            if (root.scrollTop + root.clientHeight >= root.scrollHeight - 1) return true;
            root.scrollTop += Math.max(80, root.clientHeight - 120);
            return false;
          });
          if (end) break;
          assert.ok(part < 30, 'Card scroll does not finish');
        }
        // The primary action must work from the bottom of a fully loaded card.
        await page.getByRole('button', { name: 'Редактировать', exact: true }).click();
        await expect(page.getByLabel('Название', { exact: true })).toHaveValue(item.title);
        await expect(page.getByLabel('Название', { exact: true })).toBeFocused();
        await page
          .getByLabel('Название', { exact: true })
          .fill(item.title + ' — несохранённая правка');
        let asked = false;
        page.once('dialog', (dialog) => {
          asked = true;
          return dialog.accept();
        });
        await page
          .locator('.memory-form')
          .getByRole('button', { name: 'Отмена', exact: true })
          .click();
        assert.ok(asked, 'Cancelling an edit did not protect unsaved text');
        await expect(page.locator('.memory-content > h2')).toHaveText(item.title);
        report.checks.push(
          prefix +
            ': full card, media decoded, sticky Edit works after scroll, discard guard retained',
        );
      }
    } finally {
      await context.close();
    }
  }
  assert.deepEqual(report.errors, [], 'Uncaught browser errors');
  report.completed = true;
} catch (error) {
  report.failure = error.stack || String(error);
  process.exitCode = 1;
  if (page && !page.isClosed())
    await page.screenshot({ path: directory + '/failure.png' }).catch(() => {});
  console.error(error);
} finally {
  if (session) {
    try {
      session = await command('/auth/session');
      await command('/me/deletion', {
        method: 'POST',
        data: { current_password: password, confirmation: 'DELETE_ACCOUNT' },
        version: `"user:${session.user.id}:${session.user.version}"`,
      });
      report.cleanup = true;
    } catch (error) {
      report.cleanupError = String(error);
      process.exitCode = 1;
    }
  }
  report.finished = new Date().toISOString();
  report.passed = Boolean(
    report.completed && report.cleanup && !report.failure && !report.errors.length,
  );
  await writeFile(directory + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
  if (report.passed) {
    const current = new Set(report.scenes.map((scene) => scene.screenshot));
    for (const name of await readdir(directory)) {
      const path = directory + '/' + name;
      if (name.endsWith('.png') && !current.has(path)) await rm(path);
    }
  }
  await browser.close();
}
console.log(
  JSON.stringify(
    {
      passed: report.passed,
      scenes: report.scenes.length,
      checks: report.checks,
      cleanup: report.cleanup,
    },
    null,
    2,
  ),
);

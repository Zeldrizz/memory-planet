// Exercise real local screens with long content and independent scroll containers.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdir, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';
import { auditAccessibility } from './accessibility.mjs';

const origin = process.env.E2E_ORIGIN || 'http://localhost:18089';
const mailpit = process.env.E2E_MAILPIT || 'http://localhost:18026';
for (const address of [origin, mailpit]) {
  assert.ok(['localhost', '127.0.0.1', '[::1]'].includes(new URL(address).hostname));
}
const folder = process.env.E2E_REPORT_DIR || 'reports/layout';
await mkdir(folder, { recursive: true });
const browser = await chromium.launch({
  executablePath: process.env.CHROME_PATH || '/usr/bin/google-chrome',
  headless: true,
  args: ['--no-sandbox', '--enable-unsafe-swiftshader', '--disable-quic'],
});
const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
const page = await context.newPage();
page.setDefaultTimeout(15000);
const people = [];
const report = { passed: false, scenes: [], issues: [], pageErrors: [] };
page.on('pageerror', (error) => report.pageErrors.push(error.message));
page.on('dialog', (dialog) => dialog.accept());

async function call(person, path, method = 'GET', data, version) {
  const response = await person.context.request.fetch(origin + '/api/v1' + path, {
    method,
    data,
    headers: {
      Origin: origin,
      'Idempotency-Key': randomUUID(),
      'X-CSRF-Token': person.session?.csrf_token || '',
      ...(version ? { 'If-Match': `"${version.kind}:${version.id}:${version.version}"` } : {}),
    },
  });
  assert.ok(response.ok(), `${method} ${path}: ${response.status()}`);
  return response.status() === 204 ? undefined : response.json();
}

async function register(label, displayName) {
  const person = {
    context: label === 'owner' ? context : await browser.newContext(),
    handle: 'layout_' + Date.now() + '_' + label,
    password: 'Synthetic-layout-password-2026!',
  };
  person.email = person.handle + '@example.test';
  people.push(person);
  await call(person, '/auth/register', 'POST', {
    handle: person.handle,
    email: person.email,
    password: person.password,
    display_name: displayName,
    locale: 'ru',
  });
  let token;
  await expect
    .poll(
      async () => {
        const inbox = await (await fetch(mailpit + '/api/v1/messages')).json();
        const message = inbox.messages.find((item) =>
          item.To.some((to) => to.Address === person.email),
        );
        if (message) {
          const detail = await (await fetch(mailpit + '/api/v1/message/' + message.ID)).json();
          token = detail.Text.match(/verify#token=([^\s]+)/)?.[1];
        }
        return !!token;
      },
      { timeout: 30000 },
    )
    .toBe(true);
  await call(person, '/auth/verify-email', 'POST', { token, password: person.password });
  person.session = await call(person, '/auth/login', 'POST', {
    email: person.email,
    password: person.password,
  });
  return person;
}

async function frame() {
  await page.evaluate(
    () => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve))),
  );
}
const navigation = () => page.getByRole('navigation', { name: 'Основная навигация' });
const library = () => page.locator('.library-panel');
async function openList() {
  await navigation().getByRole('button', { name: 'Список', exact: true }).click();
  await expect(library()).toBeVisible();
  await library().getByRole('button', { name: 'Все', exact: true }).click();
  await library().evaluate((node) => {
    node.scrollTop = 0;
  });
  await frame();
}

async function inspect(scene, region, controls = 'button, input, select, summary, textarea') {
  const issues = await page.evaluate(
    ({ selector, controls }) => {
      const root = document.querySelector(selector);
      const box = root.getBoundingClientRect();
      const result = [];
      if (
        document.documentElement.scrollWidth > innerWidth + 1 ||
        document.documentElement.scrollHeight > innerHeight + 1
      )
        result.push('document overflows viewport');
      if (root.scrollWidth > root.clientWidth + 1) result.push('panel has horizontal overflow');
      for (const node of root.querySelectorAll(controls)) {
        const rect = node.getBoundingClientRect();
        const style = getComputedStyle(node);
        if (
          !rect.width ||
          !rect.height ||
          style.visibility === 'hidden' ||
          node.disabled ||
          !node.checkVisibility()
        )
          continue;
        const closed = node.closest('details:not([open])');
        if (closed && !closed.querySelector(':scope > summary')?.contains(node)) continue;
        // Respect nested scroll areas as well as the outer screen.
        let top = Math.max(0, box.top),
          bottom = Math.min(innerHeight, box.bottom);
        let left = Math.max(0, box.left),
          right = Math.min(innerWidth, box.right);
        for (
          let parent = node.parentElement;
          parent && parent !== root;
          parent = parent.parentElement
        ) {
          const overflow = getComputedStyle(parent);
          const bounds = parent.getBoundingClientRect();
          if (/(auto|scroll|hidden|clip)/.test(overflow.overflowY)) {
            top = Math.max(top, bounds.top);
            bottom = Math.min(bottom, bounds.bottom);
          }
          if (/(auto|scroll|hidden|clip)/.test(overflow.overflowX)) {
            left = Math.max(left, bounds.left);
            right = Math.min(right, bounds.right);
          }
        }
        if (rect.top < top || rect.bottom > bottom || rect.left < left || rect.right > right)
          continue;
        const hit = document.elementFromPoint(rect.x + rect.width / 2, rect.y + rect.height / 2);
        const toolbar = hit?.closest('.drawer-header, .panel-actions');
        if (selector === '.memory-panel' && toolbar && !toolbar.contains(node)) continue;
        if (!node.contains(hit))
          result.push(
            `${node.className || node.tagName}: covered by ${hit?.className || hit?.tagName}`,
          );
      }
      return [...new Set(result)];
    },
    { selector: region, controls },
  );
  if (issues.length) {
    await snapshot(scene);
    if (issues.includes('panel has horizontal overflow')) {
      console.log(
        scene,
        await page.locator(region).evaluate((root) =>
          [...root.querySelectorAll('*')]
            .filter(
              (node) => node.getBoundingClientRect().right > root.getBoundingClientRect().right + 1,
            )
            .slice(0, 8)
            .map((node) => ({
              tag: node.tagName,
              class: String(node.className),
              width: node.getBoundingClientRect().width,
              right: node.getBoundingClientRect().right,
            })),
        ),
      );
    }
  }
  report.scenes.push(scene);
  report.issues.push(...issues.map((issue) => ({ scene, issue })));
}

async function snapshot(name) {
  await page.screenshot({ path: `${folder}/${name}.png` });
}

async function section(name) {
  const entry = page.locator(`[data-settings-section="${name}"]`);
  if (!(await entry.isVisible())) await page.locator('[data-settings-back]').click();
  await entry.click();
  await expect(page.locator('.settings-content')).toBeVisible();
  await frame();
}

async function closeSettings() {
  if (await page.locator('.settings-detail-open').count())
    await page.locator('[data-settings-back]').click();
  await page.locator('[data-settings-back]').click();
  await expect(page.locator('.settings-dialog')).toBeHidden();
}

try {
  const owner = await register('owner', 'Александра с длинным именем для проверки интерфейса');
  const friend = await register('friend', 'Константин Александрович из Владивостока');
  const invitation = await call(owner, '/friend-requests', 'POST', {
    target_handle: friend.handle,
  });
  await call(friend, '/friend-requests/' + invitation.id + '/accept', 'POST', undefined, {
    kind: 'friendship',
    id: invitation.id,
    version: invitation.version,
  });
  const album = await call(owner, '/collections', 'POST', {
    title: 'Большое путешествие по городам Южной Америки весной 2026 года',
    share_with_friends: true,
  });
  const friendAlbum = await call(friend, '/collections', 'POST', {
    title: 'Мои любимые места и маршруты для следующего путешествия',
    share_with_friends: true,
  });
  for (let i = 0; i < 14; i++) {
    await call(owner, '/memories', 'POST', {
      title:
        i % 2
          ? 'Очень длинное название воспоминания о прогулке по набережной и встрече с друзьями вечером'
          : `Прогулка по городу ${i + 1}`,
      body_markdown: 'Текст для проверки прокрутки и переноса строк. '.repeat(30),
      collection_ids: [album.id],
      location: {
        lat: 30 + i / 100,
        lon: 10 + i / 100,
        source: 'MANUAL',
        place_label: 'Набережная у старого города',
      },
    });
  }
  const shared = await call(friend, '/memories', 'POST', {
    title: 'Место друга',
    collection_ids: [friendAlbum.id],
    location: { lat: 30, lon: 10, source: 'MANUAL' },
  });
  await call(friend, '/memories/' + shared.id + '/publish', 'POST', undefined, {
    kind: 'memory',
    id: shared.id,
    version: shared.version,
  });
  await page.goto(origin);
  await expect(library().locator('.memory-list-open').first()).toBeVisible();

  const sizes = process.env.E2E_VIEWPORTS
    ? JSON.parse(process.env.E2E_VIEWPORTS)
    : [
        [1440, 900],
        [1280, 720],
        [1024, 640],
        [820, 800],
        [800, 900],
        [768, 1024],
        [390, 844],
        [360, 740],
        [320, 568],
        [844, 390],
        [667, 375],
      ];
  for (const [width, height] of sizes) {
    const scene = `${width}x${height}`;
    console.log('Checking', scene);
    await page.setViewportSize({ width, height });
    await expect
      .poll(() =>
        page
          .locator('.planet-app')
          .evaluate((node) =>
            Math.abs(node.getBoundingClientRect().height - (visualViewport?.height ?? innerHeight)),
          ),
      )
      .toBeLessThan(1);
    await openList();
    await inspect(`${scene}-topbar`, '.topbar');
    await inspect(`${scene}-navigation`, '.mobile-navigation');
    const navBefore = await navigation().boundingBox();
    for (const offset of [0, 40, 80, 120, 160, 240, 400, 10000]) {
      await library().evaluate((node, value) => {
        node.scrollTop = value;
      }, offset);
      await frame();
      await inspect(
        `${scene}-list-scroll-${offset}`,
        '.library-panel',
        '.memory-audience button, .primary-button, .library-tabs button, .library-filters input, .library-filters select, .advanced-filters > summary, .memory-list-open',
      );
      const navAfter = await navigation().boundingBox();
      assert.deepEqual(navAfter, navBefore, 'Global navigation moved while scrolling the list');
      if ([1440, 390, 844].includes(width) && [0, 120, 400].includes(offset))
        await snapshot(`${scene}-list-${offset}`);
    }
    await library().evaluate((node) => {
      node.scrollTop = 0;
    });
    await library().getByText('Другие фильтры', { exact: true }).click();
    await inspect(`${scene}-filters`, '.library-panel');
    await library().getByText('Другие фильтры', { exact: true }).click();
    await library().getByRole('button', { name: 'Друзья', exact: true }).click();
    await library().getByRole('button', { name: 'Выбрать друга', exact: true }).click();
    await expect(page.locator('.friend-choice')).toBeVisible();
    await inspect(`${scene}-friend-picker`, '.friend-picker');
    const dialog = await page.locator('.friend-picker').boundingBox();
    if (dialog.y < -1 || dialog.y + dialog.height > height + 1)
      report.issues.push({ scene, issue: 'friend picker outside viewport' });
    if ([1440, 390, 844].includes(width)) await snapshot(`${scene}-friend-picker`);
    await page.locator('.friend-choice').click();
    await navigation().getByRole('button', { name: 'Карта', exact: true }).click();
    await frame();
    if (width <= 800 || (width <= 950 && height <= 500)) {
      await expect(page.locator('.map-audience')).toBeVisible();
      await inspect(`${scene}-map-filters`, '.map-audience');
      const stage = await page.locator('.globe-stage').boundingBox();
      if (stage.height < (width >= 560 && height <= 500 ? 128 : 64))
        report.issues.push({ scene, issue: `map reduced to ${stage.height}px` });
      if ([390, 844].includes(width)) await snapshot(`${scene}-friend-map`);
    }
    await page.locator('.profile-button').click();
    for (const name of [
      'profile',
      'friends',
      'audience-groups',
      'access-categories',
      'tags',
      'collections',
      'storage',
      'audit',
    ]) {
      await section(name);
      await inspect(`${scene}-settings-${name}`, '.settings-dialog');
      if (name === 'collections' && [1440, 390, 844].includes(width))
        await snapshot(`${scene}-album-settings`);
    }
    await closeSettings();
    await openList();
    await library().getByRole('button', { name: 'Мои', exact: true }).click();
    await expect(library().locator('.memory-list-open').first()).not.toContainText('Место друга');
    await library().locator('.memory-list-open').first().click();
    await page.locator('.memory-edit-button').click();
    await expect(page.locator('.memory-form')).toBeVisible();
    for (const label of ['Название', 'Описание · необязательно']) {
      const input = page.getByLabel(label, { exact: true });
      await input.focus();
      await expect
        .poll(() =>
          input.evaluate((node) => {
            const r = node.getBoundingClientRect();
            return node.contains(document.elementFromPoint(r.x + r.width / 2, r.y + r.height / 2));
          }),
        )
        .toBe(true);
      await frame();
      await inspect(`${scene}-editor-${label}`, '.memory-panel');
    }
    await page.locator('.memory-panel').evaluate((node) => {
      node.scrollTop = node.scrollHeight;
    });
    await frame();
    await inspect(`${scene}-editor-bottom`, '.memory-panel');
    if ([1440, 390, 844].includes(width)) await snapshot(`${scene}-editor-bottom`);
    await page.getByRole('button', { name: 'Закрыть воспоминание', exact: true }).click();
    if ([1440, 390, 844].includes(width)) {
      const accessibility = await auditAccessibility(page, scene);
      report.issues.push(
        ...accessibility.violations.map((rule) => ({ scene, issue: 'accessibility: ' + rule.id })),
      );
    }
  }
  assert.deepEqual(report.issues, [], JSON.stringify(report.issues, null, 2));
  assert.deepEqual(report.pageErrors, []);
  report.passed = true;
} finally {
  if (!report.passed) await snapshot('failure').catch(() => {});
  await writeFile(`${folder}/layout.json`, JSON.stringify(report, null, 2));
  for (const person of people) {
    if (person.session)
      await call(person, '/me/deletion', 'POST', { password: person.password }).catch(() => {});
  }
  await browser.close();
}
console.log(
  JSON.stringify({ passed: report.passed, scenes: report.scenes.length, issues: report.issues }),
);

// Read-only journeys through both retained demonstration accounts. No domain
// data, account preferences, friendship or sharing rules are changed.
import assert from 'node:assert/strict';
import { readFile, mkdir, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';
import { auditAccessibility } from './accessibility.mjs';
const origin = 'http://localhost:8088',
  folder =
    process.env.FRIENDS_FINAL_SMOKE === '1'
      ? 'reports/friends-navigation-final'
      : 'reports/friends-navigation';
const first = JSON.parse(await readFile('.cache/deploy/demo-account.json', 'utf8'));
const manifest = JSON.parse(await readFile('.cache/deploy/social-demo.json', 'utf8'));
const accounts = [first, manifest.second];
const sizes =
  process.env.FRIENDS_FINAL_SMOKE === '1'
    ? [
        { width: 390, height: 844 },
        { width: 1440, height: 1000 },
      ]
    : [
        { width: 320, height: 740 },
        { width: 390, height: 844 },
        { width: 768, height: 1024 },
        { width: 844, height: 390 },
        { width: 1440, height: 1000 },
      ];
await mkdir(folder, { recursive: true });
const report = {
  started: new Date().toISOString(),
  completed: false,
  scenes: [],
  checks: [],
  errors: [],
};
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const contexts = [];
const nav = (page) => page.getByRole('navigation', { name: 'Основная навигация' });
const audience = (page) => page.locator('.memory-audience:visible');
async function snapshot(page, name, accessibility = false) {
  const layout = await page.evaluate(() => {
    const controls = [
      ...document.querySelectorAll('.memory-audience button, .friend-picker button'),
    ].filter((node) => node.getClientRects().length && !node.closest('[inert]'));
    const clipped = controls
      .filter((node) => {
        const r = node.getBoundingClientRect();
        return (
          r.top >= 0 &&
          r.top < innerHeight &&
          (r.left < -1 || r.right > innerWidth + 1 || r.height < 43)
        );
      })
      .map((node) => node.textContent.trim());
    const map = document.querySelector('.map-audience'),
      globe = document.querySelector('.globe-stage');
    return {
      overflow: document.documentElement.scrollWidth > innerWidth + 1,
      clipped,
      mapOverlap:
        !!map && map.getBoundingClientRect().bottom > globe.getBoundingClientRect().top + 1,
    };
  });
  assert.equal(layout.overflow, false, name + ' overflow');
  assert.deepEqual(layout.clipped, [], name + ' clipped or small targets');
  assert.equal(layout.mapOverlap, false, name + ' audience overlaps map');
  await page.screenshot({ path: folder + '/' + name + '.png' });
  const audit = accessibility ? await auditAccessibility(page, name) : null;
  if (audit) assert.deepEqual(audit.violations, [], name + ' accessibility');
  report.scenes.push({ name, viewport: page.viewportSize(), layout, audit });
  await writeFile(folder + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
}
async function read(context, path) {
  const response = await context.request.get(origin + '/api/v1' + path);
  assert.ok(response.ok(), path + ':' + response.status());
  return response.json();
}
async function scope(page, name) {
  await audience(page).getByRole('button', { name, exact: true }).click();
}
async function list(page) {
  await nav(page).getByRole('button', { name: 'Список', exact: true }).click();
  await expect(page.locator('.library-panel')).toBeVisible();
  await expect(page.locator('.memory-list')).toHaveAttribute('aria-busy', 'false');
}
async function records(page, expected) {
  await expect(page.locator('.memory-list-open')).toHaveCount(expected.items.length);
  await expect
    .poll(async () => (await page.locator('.memory-list-open strong').allTextContents()).sort())
    .toEqual(expected.items.map((item) => item.title || 'Без названия').sort());
}
async function choose(page, friend) {
  await audience(page)
    .getByRole('button', { name: /^(Выбрать друга|Другой друг)$/ })
    .click();
  const dialog = page.getByRole('dialog', { name: 'Чьи воспоминания посмотрим?' });
  await expect(dialog.locator('.friend-choices')).toHaveAttribute('aria-busy', 'false');
  await dialog.getByLabel('Найти друга').fill('@' + friend.handle);
  await expect(dialog.locator('.friend-choice')).toHaveCount(1);
  await dialog.locator('.friend-choice').click();
  await expect(dialog).toBeHidden();
  await expect(audience(page).locator('.viewing-friend')).toContainText(friend.display_name);
}
try {
  for (let i = 0; i < accounts.length; i++)
    for (const size of sizes) {
      const mobile = size.width <= 800 || (size.width <= 950 && size.height <= 500);
      const context = await browser.newContext({
        viewport: size,
        isMobile: mobile,
        hasTouch: mobile,
        locale: 'ru-RU',
        reducedMotion: 'reduce',
      });
      contexts.push(context);
      const login = await context.request.post(origin + '/api/v1/auth/login', {
        data: { email: accounts[i].email, password: accounts[i].password },
        headers: { Origin: origin },
      });
      assert.ok(login.ok(), 'login');
      const session = await login.json();
      const friend = (await read(context, '/friends')).items.find(
        (item) => item.handle === accounts[1 - i].handle,
      );
      assert.ok(friend, 'mutual friend');
      const all = await read(context, '/memories?owner=all'),
        mine = await read(context, '/memories?owner=me'),
        friends = await read(context, '/memories?owner=friends');
      const chosen = await read(context, '/memories?owner=friends&author_id=' + friend.user_id);
      assert.ok(chosen.items.length >= 2);
      assert.ok(mine.items.every((item) => item.owner_id === session.user.id));
      assert.ok(friends.items.every((item) => item.owner_id !== session.user.id));
      assert.ok(chosen.items.every((item) => item.owner_id === friend.user_id));
      assert.ok(
        !chosen.items.some((item) =>
          [manifest.resources[1 - i].privateMemory, manifest.resources[1 - i].draft].includes(
            item.id,
          ),
        ),
      );
      const page = await context.newPage();
      page.on('pageerror', (error) => report.errors.push(error.message));
      await page.goto(origin);
      await expect(
        page.getByRole('button', { name: 'Перейти к моему местоположению' }),
      ).toBeEnabled({ timeout: 60000 });
      const prefix = `account-${i + 1}-${size.width}x${size.height}`;
      await scope(page, 'Мои');
      await snapshot(page, prefix + '-my-map');
      await scope(page, 'Друзья');
      await snapshot(page, prefix + '-friends-map');
      await audience(page).getByRole('button', { name: 'Выбрать друга', exact: true }).click();
      await expect(page.locator('.friend-choices')).toHaveAttribute('aria-busy', 'false');
      await page.getByLabel('Найти друга').fill('no-such-friend-xyz');
      await expect(page.getByRole('status')).toContainText('Друг не найден');
      await page.getByLabel('Найти друга').fill('');
      await snapshot(page, prefix + '-picker', true);
      for (let n = 0; n < 8; n++) {
        await page.keyboard.press('Tab');
        assert.ok(
          await page.getByRole('dialog').evaluate((node) => node.contains(document.activeElement)),
          'focus escaped picker',
        );
      }
      await page.keyboard.press('Escape');
      await expect(page.getByRole('dialog')).toHaveCount(0);
      await expect(
        audience(page).getByRole('button', { name: 'Выбрать друга', exact: true }),
      ).toBeFocused();
      await choose(page, friend);
      await snapshot(page, prefix + '-selected-map', true);
      await list(page);
      await records(page, chosen);
      await snapshot(page, prefix + '-selected-list', true);
      await page.locator('.library-panel').evaluate((node) => (node.scrollTop = node.scrollHeight));
      const leave = audience(page).getByRole('button', { name: 'Все друзья', exact: true });
      await expect(leave).toBeInViewport();
      await page.locator('.memory-list-open').first().click();
      await expect(page.locator('.memory-panel')).toBeVisible();
      await expect(page.getByRole('button', { name: 'Редактировать', exact: true })).toHaveCount(0);
      await page.getByRole('button', { name: 'Закрыть воспоминание', exact: true }).click();
      await nav(page).getByRole('button', { name: 'Карта', exact: true }).click();
      await expect(audience(page).locator('.viewing-friend')).toContainText(friend.display_name);
      await audience(page).getByRole('button', { name: 'Все друзья', exact: true }).click();
      await expect(
        audience(page).getByRole('button', { name: 'Друзья', exact: true }),
      ).toHaveAttribute('aria-pressed', 'true');
      await list(page);
      await records(page, friends);
      await scope(page, 'Все');
      await records(page, all);
      await scope(page, 'Друзья');
      await records(page, friends);
      await choose(page, friend);
      await records(page, chosen);
      // Clearing content filters must preserve the deliberately selected friend.
      await page.locator('.advanced-filters summary').click();
      await page.getByRole('button', { name: 'Сбросить фильтры', exact: true }).click();
      await expect(audience(page).locator('.viewing-friend')).toContainText(friend.display_name);
      await records(page, chosen);
      await expect(page.locator('.library-tabs')).toHaveCount(0);
      await scope(page, 'Мои');
      await page
        .locator('.library-tabs')
        .getByRole('button', { name: 'Черновики', exact: true })
        .click();
      await expect(
        audience(page).getByRole('button', { name: 'Мои', exact: true }),
      ).toHaveAttribute('aria-pressed', 'true');
      await expect(audience(page).locator('.viewing-friend')).toHaveCount(0);
      await nav(page).getByRole('button', { name: 'Карта', exact: true }).click();
      await scope(page, 'Друзья');
      await choose(page, friend);
      await audience(page).getByRole('button', { name: 'Другой друг', exact: true }).click();
      await page.getByRole('button', { name: 'Добавить друзей', exact: true }).click();
      await expect(page.locator('.settings-content > h2')).toHaveText('Друзья');
      await nav(page).getByRole('button', { name: 'Карта', exact: true }).click();
      await expect(audience(page).locator('.viewing-friend')).toContainText(friend.display_name);
      await audience(page).getByRole('button', { name: 'Все друзья', exact: true }).click();
      await snapshot(page, prefix + '-returned');
      if (process.env.FRIENDS_FINAL_SMOKE === '1') {
        await scope(page, 'Друзья');
        await choose(page, friend);
        await nav(page).getByRole('button', { name: 'Добавить', exact: true }).click();
        await expect(page.getByRole('region', { name: 'Выбор места' })).toBeVisible();
        await page.getByRole('button', { name: 'Отменить выбор места', exact: true }).click();
        await expect(
          audience(page).getByRole('button', { name: 'Мои', exact: true }),
        ).toHaveAttribute('aria-pressed', 'true');
        await scope(page, 'Друзья');
        await choose(page, friend);
        await list(page);
        await page.locator('.advanced-filters summary').click();
        await expect(page.getByLabel('Мои записи без места')).toHaveCount(0);
        await scope(page, 'Мои');
        await records(page, mine);
        await page.getByLabel('Поиск по воспоминаниям').fill('no-such-memory-xyz');
        await expect(page.locator('.memory-list')).toHaveAttribute('aria-busy', 'false');
        await scope(page, 'Все');
        await records(page, all);
        report.checks.push({
          creationFromFriendReturnsToOwn: true,
          personalFilterHiddenForFriends: true,
        });
      }
      report.checks.push({
        account: i + 1,
        viewport: size,
        mutualAccess: true,
        scopes: true,
        selectionAcrossMapListCard: true,
        explicitExit: true,
        search: true,
        focusTrap: true,
        draftsAreOwn: true,
      });
      if (i === 0 && size.width === 390) {
        await scope(page, 'Друзья');
        await page.route('**/api/v1/friends?*', (route) =>
          route.fulfill({
            status: 503,
            contentType: 'application/json',
            body: JSON.stringify({ code: 'dependency_unavailable' }),
          }),
        );
        await audience(page).getByRole('button', { name: 'Выбрать друга', exact: true }).click();
        await expect(page.getByRole('dialog').getByRole('alert')).toBeVisible();
        await page.unroute('**/api/v1/friends?*');
        await page.getByRole('button', { name: 'Попробовать снова', exact: true }).click();
        await expect(page.locator('.friend-choice')).not.toHaveCount(0);
        await page.keyboard.press('Escape');
        await page.route('**/api/v1/friends?*', (route) =>
          route.fulfill({
            status: 200,
            contentType: 'application/json',
            body: JSON.stringify({ items: [] }),
          }),
        );
        await audience(page).getByRole('button', { name: 'Выбрать друга', exact: true }).click();
        await expect(page.getByRole('dialog').getByRole('status')).toContainText('Пока нет друзей');
        await snapshot(page, prefix + '-empty-friends', true);
        await page.unroute('**/api/v1/friends?*');
        await page.keyboard.press('Escape');
        report.checks.push({
          emptyAndRetry:
            'UI states exercised with intercepted responses; persistent accounts unchanged',
        });
      }
      await context.close();
      console.log(prefix + ' passed');
    }
  assert.deepEqual(report.errors, []);
  report.completed = true;
} finally {
  await writeFile(folder + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
  await browser.close();
}
console.log(
  `Friends navigation: ${report.scenes.length} scenes, ${sizes.length * accounts.length} account/viewport journeys passed`,
);

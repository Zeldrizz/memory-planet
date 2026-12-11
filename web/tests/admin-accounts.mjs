// Invoked by the isolated Go harness. Never changes persistent demo accounts.
import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';
import { auditAccessibility } from './accessibility.mjs';
import { observeAPI } from '../../tools/api-codegen/validate.mjs';
const f = JSON.parse(process.env.ADMIN_UI_TEST_CONFIG ?? '{}');
assert.ok(f.origin && f.admin_browser, 'Use isolated Go harness');
const origin = f.origin,
  folder = 'reports/admin-accounts',
  sizes = [
    [320, 740],
    [390, 844],
    [768, 1024],
    [844, 390],
    [1440, 1000],
  ];
await mkdir(folder, { recursive: true });
const report = { passed: false, scenes: [], errors: [], contracts: [], checks: [] },
  contexts = [];
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const button = (root, name) => root.getByRole('button', { name, exact: true });
async function call(c, path, data) {
  return c.request.fetch(origin + '/api/v1' + path, {
    method: data ? 'POST' : 'GET',
    data,
    headers: { Origin: origin },
  });
}
async function login(c) {
  const r = await call(c, '/auth/login', { email: f.user_browser.email, password: f.password });
  assert.equal(r.status(), 200);
}
async function ready(p) {
  await expect(p.locator('.admin-dashboard [aria-busy]')).toHaveAttribute('aria-busy', 'false');
}
async function search(p, q) {
  await p.getByLabel('Имя, ник или email').fill(q);
  await button(p, 'Найти').click();
  await ready(p);
}
async function edit(p) {
  await button(p, 'Управлять аккаунтом @' + f.user_browser.handle).click();
  await expect(p.getByRole('dialog')).toBeVisible();
}
async function shot(p, name) {
  const layout = await p.evaluate(() => ({
    overflow: document.documentElement.scrollWidth > innerWidth + 1,
    clipped: [
      ...document.querySelectorAll(
        '.admin-app button,.admin-app input,.admin-app select,.admin-app a',
      ),
    ]
      .filter((n) => n.getClientRects().length && !n.closest('[inert]'))
      .flatMap((n) => {
        const r = n.getBoundingClientRect();
        return r.top >= 0 && r.top < innerHeight && (r.left < -1 || r.right > innerWidth + 1)
          ? [n.textContent.trim()]
          : [];
      }),
  }));
  assert.equal(layout.overflow, false, name);
  assert.deepEqual(layout.clipped, [], name);
  await p.screenshot({ path: folder + '/' + name + '.png' });
  const a = await auditAccessibility(p, name);
  assert.deepEqual(a.violations, [], name + ' accessibility');
  report.scenes.push({ name, viewport: p.viewportSize(), layout, accessibility: a });
  await writeFile(folder + '/acceptance.json', JSON.stringify(report, null, 2));
}
try {
  for (const [index, [width, height]] of sizes.entries()) {
    f.user_browser = f['user_browser_' + index];
    const c = await browser.newContext({
      viewport: { width, height },
      isMobile: width < 800,
      hasTouch: width < 800,
      locale: 'ru-RU',
      reducedMotion: 'reduce',
    });
    contexts.push(c);
    const target = await browser.newContext();
    contexts.push(target);
    const p = await c.newPage(),
      finish = observeAPI(p),
      prefix = width + 'x' + height;
    p.on('pageerror', (e) => report.errors.push(e.message));
    p.on('dialog', (d) => d.accept());
    await p.goto(origin + '/admin');
    await expect(p.getByRole('heading', { name: 'Вход для администратора' })).toBeVisible();
    await shot(p, prefix + '-signed-out');
    await button(p, 'Войти').click();
    let modal = p.getByRole('dialog');
    await modal.getByLabel('Email', { exact: true }).fill(f.admin_browser.email);
    await modal.getByLabel('Пароль', { exact: true }).fill(f.password);
    await button(modal, 'Войти').click();
    await ready(p);
    await shot(p, prefix + '-accounts');
    await button(p, 'Следующие 50').click();
    await ready(p);
    await button(p, 'В начало списка').click();
    await ready(p);
    await search(p, 'no-such-user');
    await expect(p.getByText('Пользователи не найдены.', { exact: true })).toBeVisible();
    await search(p, f.user_browser.handle);
    await expect(p.locator('.admin-account')).toHaveCount(1);
    await p.getByLabel('Состояние', { exact: true }).selectOption('pending');
    await ready(p);
    await expect(p.locator('.admin-account')).toHaveCount(0);
    await p.getByLabel('Состояние', { exact: true }).selectOption('');
    await ready(p);
    await edit(p);
    await shot(p, prefix + '-account');
    for (let i = 0; i < 16; i++) {
      await p.keyboard.press('Tab');
      assert.ok(await modal.evaluate((n) => n.contains(document.activeElement)));
    }
    const quota = modal
      .locator('form')
      .filter({ has: p.getByRole('heading', { name: 'Хранилище', exact: true }) });
    const access = modal
      .locator('form')
      .filter({ has: p.getByRole('heading', { name: 'Доступ к аккаунту', exact: true }) });
    await quota.getByLabel(/Использовать общий лимит/).uncheck();
    await quota.getByLabel('Размер хранилища, МБ').fill('64');
    await quota.getByLabel('Причина изменения').fill('Browser individual quota');
    await button(quota, 'Сохранить лимит').click();
    await expect(modal).toBeHidden();
    await ready(p);
    await expect(p.locator('.admin-account')).toContainText('Индивидуальный лимит');
    await edit(p);
    await modal.locator('.admin-editor-body').evaluate((n) => (n.scrollTop = n.scrollHeight));
    await shot(p, prefix + '-access');
    await login(target);
    await access.getByLabel('Причина изменения').fill('Browser block');
    await button(access, 'Заблокировать аккаунт').click();
    await expect(modal).toBeHidden();
    await ready(p);
    assert.equal((await call(target, '/auth/session')).status(), 401);
    const blocked = await call(target, '/auth/login', {
      email: f.user_browser.email,
      password: f.password,
    });
    assert.equal(blocked.status(), 403);
    assert.equal((await blocked.json()).code, 'account_blocked');
    await p.getByLabel('Состояние', { exact: true }).selectOption('blocked');
    await ready(p);
    await expect(p.locator('.admin-account')).toHaveCount(1);
    await shot(p, prefix + '-blocked');
    await edit(p);
    await access.getByLabel('Причина изменения').fill('Browser unblock');
    await button(access, 'Разблокировать аккаунт').click();
    await expect(modal).toBeHidden();
    await ready(p);
    await p.getByLabel('Состояние', { exact: true }).selectOption('');
    await ready(p);
    await login(target);
    await edit(p);
    await access.getByLabel('Причина изменения').fill('Browser revoke sessions');
    await button(access, 'Завершить все сеансы').click();
    await expect(modal).toBeHidden();
    await ready(p);
    assert.equal((await call(target, '/auth/session')).status(), 401);
    await edit(p);
    await quota.getByLabel(/Использовать общий лимит/).check();
    await quota.getByLabel('Причина изменения').fill('Browser default');
    await button(quota, 'Сохранить лимит').click();
    await expect(modal).toBeHidden();
    await ready(p);
    await edit(p);
    await quota.getByLabel('Причина изменения').fill('Unsaved');
    await p.keyboard.press('Escape');
    await expect(modal).toBeHidden();
    await expect(button(p, 'Управлять аккаунтом @' + f.user_browser.handle)).toBeFocused();
    await button(p, 'Общий лимит').click();
    await shot(p, prefix + '-default-quota');
    await p.getByLabel('Размер хранилища, МБ').fill('512');
    await p.getByLabel('Причина изменения').fill('Browser default policy');
    await button(p, 'Сохранить общий лимит').click();
    await ready(p);
    await expect(p.getByText('Общий лимит обновлён.', { exact: true })).toBeVisible();
    await p.getByLabel('Размер хранилища, МБ').fill('1024');
    await p.getByLabel('Применить ко всем, включая индивидуальные лимиты').check();
    await p.getByLabel('Причина изменения').fill('Browser apply all');
    await button(p, 'Сохранить общий лимит').click();
    await ready(p);
    await button(p, 'Журнал').click();
    await shot(p, prefix + '-audit');
    await expect(p.locator('.admin-audit')).toContainText('Блокировка аккаунта');
    if (await button(p, 'Более ранние действия').count()) {
      await button(p, 'Более ранние действия').click();
      await ready(p);
      await button(p, 'Последние действия').click();
      await ready(p);
    }
    await button(p, 'Обновить').click();
    await ready(p);
    await button(p, 'Пользователи').click();
    await search(p, 'admin_browser');
    await button(p, 'Управлять аккаунтом @admin_browser').click();
    await expect(button(modal, 'Заблокировать аккаунт')).toBeDisabled();
    await shot(p, prefix + '-admin-protected');
    await button(p, 'Закрыть управление аккаунтом').click();
    await button(p, 'Выйти').click();
    await expect(p.getByRole('heading', { name: 'Вход для администратора' })).toBeVisible();
    report.contracts.push(await finish());
    await c.close();
    await target.close();
  }
  const ordinary = await browser.newContext({ viewport: { width: 390, height: 844 } });
  contexts.push(ordinary);
  await login(ordinary);
  const p = await ordinary.newPage();
  await p.goto(origin + '/admin');
  await expect(p.getByRole('heading', { name: 'Доступ ограничен' })).toBeVisible();
  await shot(p, 'ordinary-user-denied');
  assert.equal((await call(ordinary, '/admin/users')).status(), 403);
  assert.deepEqual(report.errors, []);
  report.passed = true;
  report.checks = [
    'sign-in/out',
    'pagination/search/status filters',
    'individual and inherited quotas',
    'global default/apply-all',
    'session invalidation',
    'blocked sign-in',
    'unblocking',
    'forced sign-out',
    'admin protection',
    'dirty form cancellation',
    'keyboard focus',
    'non-admin denial',
    'response schemas',
  ];
} catch (e) {
  report.failure = e.stack;
  throw e;
} finally {
  await writeFile(folder + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
  for (const c of contexts) await c.close().catch(() => {});
  await browser.close();
}
console.log(
  JSON.stringify({ passed: report.passed, scenes: report.scenes.length, checks: report.checks }),
);

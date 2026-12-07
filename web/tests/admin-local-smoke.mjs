// Read-only live acceptance. Credentials are supplied privately by the YAML runner.
import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';
import { auditAccessibility } from './accessibility.mjs';
const account = JSON.parse(process.env.MP_ADMIN_SMOKE_CREDENTIALS ?? '{}');
assert.ok(account.login && account.password, 'Supply credentials through the local YAML runner');
const origin = 'http://localhost:8088',
  folder = 'reports/admin-local';
await mkdir(folder, { recursive: true });
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const context = await browser.newContext({
  viewport: { width: 390, height: 844 },
  locale: 'ru-RU',
  reducedMotion: 'reduce',
});
const page = await context.newPage(),
  report = { passed: false, scenes: [], errors: [] };
page.on('pageerror', (e) => report.errors.push(e.message));
async function ready() {
  await expect(page.locator('.admin-dashboard [aria-busy]')).toHaveAttribute('aria-busy', 'false');
}
async function shot(name) {
  assert.equal(
    await page.evaluate(() => document.documentElement.scrollWidth > innerWidth + 1),
    false,
  );
  const audit = await auditAccessibility(page, name);
  assert.deepEqual(audit.violations, []);
  await page.screenshot({ path: folder + '/' + name + '.png' });
  report.scenes.push({ name, viewport: page.viewportSize(), violations: audit.violations });
}
try {
  await page.goto(origin + '/admin');
  await page.getByRole('button', { name: 'Войти', exact: true }).click();
  const dialog = page.getByRole('dialog');
  await dialog.getByLabel('Email', { exact: true }).fill(account.login);
  await dialog.getByLabel('Пароль', { exact: true }).fill(account.password);
  await dialog.getByRole('button', { name: 'Войти', exact: true }).click();
  await ready();
  await expect(page.getByRole('heading', { name: 'Аккаунты и хранилище' })).toBeVisible();
  for (const [width, height] of [
    [390, 844],
    [1440, 1000],
  ]) {
    await page.setViewportSize({ width, height });
    await page.getByRole('button', { name: 'Пользователи', exact: true }).click();
    await ready();
    await shot(width + '-accounts');
    await page.getByRole('button', { name: 'Общий лимит', exact: true }).click();
    await expect(page.getByLabel('Размер хранилища, МБ')).toHaveValue('1024');
    await shot(width + '-quota');
    await page.getByRole('button', { name: 'Журнал', exact: true }).click();
    await shot(width + '-audit');
  }
  const policy = await context.request.get(origin + '/api/v1/admin/storage-policy');
  assert.equal(policy.status(), 200);
  assert.equal((await policy.json()).default_limit_bytes, 1073741824);
  await page.getByRole('button', { name: 'Выйти', exact: true }).click();
  await expect(page.getByRole('heading', { name: 'Вход для администратора' })).toBeVisible();
  assert.equal((await context.request.get(origin + '/api/v1/admin/users')).status(), 401);
  assert.deepEqual(report.errors, []);
  report.passed = true;
} finally {
  await writeFile(folder + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
  await browser.close();
}
console.log(JSON.stringify({ passed: report.passed, scenes: report.scenes.length }));

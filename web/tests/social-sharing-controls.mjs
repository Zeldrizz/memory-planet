// Exercise only the dedicated demo category; restore its original grants even
// if an assertion fails. Never touch user-created categories or memories.
import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { randomUUID } from 'node:crypto';
import { chromium, expect } from '@playwright/test';
const origin = 'http://localhost:8088',
  folder = 'reports/social-acceptance';
const fixture = JSON.parse(await readFile('.cache/deploy/social-demo.json', 'utf8'));
const accounts = [
  JSON.parse(await readFile('.cache/deploy/demo-account.json', 'utf8')),
  fixture.second,
];
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const users = [],
  report = { started: new Date().toISOString(), checks: [], passed: false };
async function request(user, path, method = 'GET', data, version) {
  const r = await user.context.request.fetch(origin + '/api/v1' + path, {
    method,
    data,
    headers: {
      Origin: origin,
      'X-CSRF-Token': user.session?.csrf_token ?? '',
      'Idempotency-Key': randomUUID(),
      ...(version ? { 'If-Match': `"category:${version.id}:${version.version}"` } : {}),
    },
  });
  assert.ok(r.ok(), path + ': ' + r.status());
  return r.status() === 204 ? null : r.json();
}
try {
  for (const a of accounts) {
    const context = await browser.newContext({
      viewport: { width: 390, height: 844 },
      isMobile: true,
      hasTouch: true,
    });
    const user = { context };
    user.session = await request(user, '/auth/login', 'POST', {
      email: a.email,
      password: a.password,
    });
    user.page = await context.newPage();
    await user.page.goto(origin);
    users.push(user);
  }
  for (let i = 0; i < 2; i++) {
    const user = users[i],
      viewer = users[1 - i],
      categoryID = fixture.resources[i].category;
    const original = await request(user, '/access-categories/' + categoryID);
    assert.ok(original.name.startsWith('Демо ·'));
    try {
      const page = user.page;
      await page.getByRole('button', { name: 'Открыть профиль', exact: true }).click();
      await page.locator('[data-settings-section="access-categories"]').click();
      await page
        .locator('.organization-list')
        .getByRole('button', { name: original.name, exact: true })
        .click();
      const group = page.getByRole('checkbox', {
        name: 'Демо · друзья в путешествии',
        exact: true,
      });
      await expect(group).toBeChecked();
      await group.uncheck();
      page.once('dialog', (dialog) => dialog.accept());
      await page.getByRole('button', { name: 'Сохранить доступ', exact: true }).click();
      await expect
        .poll(async () =>
          (
            await viewer.context.request.get(
              origin + '/api/v1/memories/' + fixture.resources[i].sharedPhoto,
            )
          ).status(),
        )
        .toBe(404);
      await expect(group).toBeEnabled();
      await page.screenshot({ path: folder + `/sharing-${i + 1}-revoked.png` });
      await group.check();
      page.once('dialog', (dialog) => dialog.accept());
      await page.getByRole('button', { name: 'Сохранить доступ', exact: true }).click();
      await expect
        .poll(async () =>
          (
            await viewer.context.request.get(
              origin + '/api/v1/memories/' + fixture.resources[i].sharedPhoto,
            )
          ).status(),
        )
        .toBe(200);
      await page.screenshot({ path: folder + `/sharing-${i + 1}-restored.png` });
      report.checks.push(
        `Account ${i + 1}: UI uncheck/save => friend 404; UI check/save => friend 200`,
      );
    } finally {
      const current = await request(user, '/access-categories/' + categoryID);
      if (
        JSON.stringify([...current.group_ids].sort()) !==
        JSON.stringify([...original.group_ids].sort())
      )
        await request(
          user,
          '/access-categories/' + categoryID + '/grants',
          'PUT',
          { group_ids: original.group_ids },
          current,
        );
    }
  }
  report.passed = true;
} catch (error) {
  report.failure = error.stack;
  console.error(error);
  process.exitCode = 1;
} finally {
  report.finished = new Date().toISOString();
  await writeFile(folder + '/sharing-controls.json', JSON.stringify(report, null, 2) + '\n');
  await browser.close();
  console.log(JSON.stringify(report));
}

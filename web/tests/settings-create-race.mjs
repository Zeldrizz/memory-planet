// One disposable account; hold genuine POST responses while editing the form.
import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';
const axOnly = process.env.MP_SETTINGS_AX_ONLY === '1';
const origin = 'http://localhost:8088',
  directory = 'reports/settings-create-race' + (axOnly ? '-ax' : '');
const handle = 'create_race_' + Date.now(),
  email = handle + '@example.test',
  password = 'Synthetic-create-race-2026!';
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const context = await browser.newContext({
  viewport: { width: 390, height: 844 },
  isMobile: true,
  hasTouch: true,
});
const page = await context.newPage(),
  report = { at: new Date().toISOString(), scenarios: [], errors: [], requests: [] };
page.on('pageerror', (error) => report.errors.push(error.message));
page.on('request', (request) => {
  if (
    /\/api\/v1\/(collections|tags|audience-groups|access-categories)(\/|$)/.test(request.url()) &&
    ['POST', 'PATCH'].includes(request.method())
  )
    report.requests.push({ method: request.method(), path: new URL(request.url()).pathname });
});
let session, releasePending;
async function command(path, data, headers = {}) {
  const response = await context.request.post(origin + '/api/v1' + path, {
    data,
    headers: {
      Origin: origin,
      'Idempotency-Key': crypto.randomUUID(),
      ...(session ? { 'X-CSRF-Token': session.csrf_token } : {}),
      ...headers,
    },
  });
  assert.ok(response.ok(), path + ': HTTP ' + response.status() + ' ' + (await response.text()));
  return response.status() === 204 ? null : response.json();
}
async function section(kind) {
  if (!(await page.locator('.settings-dialog').isVisible())) {
    const nav = page.getByRole('navigation', { name: 'Основная навигация' });
    if (await nav.isVisible())
      await nav.getByRole('button', { name: 'Профиль', exact: true }).click();
    else await page.locator('.profile-button').click();
  }
  const target = page.locator('[data-settings-section="' + kind + '"]');
  if (!(await target.isVisible())) await page.locator('[data-settings-back]').click();
  await target.click();
  await expect(
    page.locator('.settings-content').getByLabel('Название', { exact: true }),
  ).toBeVisible();
}
async function holdCreate(kind) {
  let release, observed, complete;
  const gate = new Promise((done) => {
      release = done;
    }),
    responseSeen = new Promise((done) => {
      observed = done;
    }),
    handled = new Promise((done) => {
      complete = done;
    });
  releasePending = release;
  const url = origin + '/api/v1/' + kind;
  await page.route(url, async (route) => {
    if (route.request().method() !== 'POST') return route.continue();
    const response = await route.fetch();
    observed({ status: response.status(), item: await response.json() });
    await gate;
    await route.fulfill({ response });
    complete();
  });
  return {
    responseSeen,
    release: async () => {
      release();
      releasePending = null;
      await handled;
      await page.unroute(url);
    },
  };
}
await mkdir(directory, { recursive: true });
try {
  await page.goto(origin);
  await command('/auth/register', {
    handle,
    email,
    password,
    display_name: 'Проверка сохранения',
    locale: 'ru',
  });
  let token;
  await expect
    .poll(
      async () => {
        const inbox = await (await fetch('http://localhost:8025/api/v1/messages')).json();
        const message = inbox.messages.find((item) => item.To.some((to) => to.Address === email));
        if (message) {
          const detail = await (
            await fetch('http://localhost:8025/api/v1/message/' + message.ID)
          ).json();
          token = detail.Text.match(/verify#token=([^\s]+)/)?.[1];
        }
        return !!token;
      },
      { timeout: 30000 },
    )
    .toBe(true);
  await command('/auth/verify-email', { token, password });
  session = await command('/auth/login', { email, password });
  await page.reload();
  for (const [width, kind] of axOnly
    ? [[390, 'collections']]
    : [
        [390, 'tags'],
        [390, 'collections'],
        [390, 'audience-groups'],
        [390, 'access-categories'],
        [1440, 'collections'],
      ]) {
    await page.setViewportSize({ width, height: 844 });
    await section(kind);
    const panel = page.locator('.settings-content');
    await panel.getByRole('button', { name: '+ Создать', exact: true }).click();
    const name = 'Проверка ' + width + ' ' + kind,
      edited = name + ' — обновлено';
    await panel.getByLabel('Название', { exact: true }).fill(name);
    if (kind !== 'tags') await panel.locator('textarea[name=description]').fill('Первое описание');
    const held = await holdCreate(kind);
    await panel.getByRole('button', { name: 'Создать', exact: true }).click();
    const created = await held.responseSeen;
    assert.equal(created.status, 201);
    await panel.getByLabel('Название', { exact: true }).fill(edited);
    if (kind !== 'tags')
      await panel
        .locator('textarea[name=description]')
        .fill('Описание, введённое во время сохранения');
    await held.release();
    await expect(
      panel.getByRole('button', { name: 'Сохранить изменения', exact: true }),
    ).toBeEnabled();
    await expect(panel.getByLabel('Название', { exact: true })).toHaveValue(edited);
    if (kind !== 'tags')
      await expect(panel.locator('textarea[name=description]')).toHaveValue(
        'Описание, введённое во время сохранения',
      );
    let descriptionAXName;
    if (kind !== 'tags') {
      // Check Chromium's accessibility tree, independently of Playwright's
      // label-text locator, which also reads the textarea's default text node.
      const cdp = await context.newCDPSession(page);
      const { root } = await cdp.send('DOM.getDocument');
      const { nodeId } = await cdp.send('DOM.querySelector', {
        nodeId: root.nodeId,
        selector: '.settings-content textarea[name=description]',
      });
      const tree = await cdp.send('Accessibility.getPartialAXTree', {
        nodeId,
        fetchRelatives: false,
      });
      descriptionAXName = tree.nodes.find((node) => node.role?.value === 'textbox')?.name?.value;
      await cdp.detach();
      assert.equal(descriptionAXName, 'Описание');
    }
    const patch = page.waitForResponse(
      (response) =>
        response.url() === origin + '/api/v1/' + kind + '/' + created.item.id &&
        response.request().method() === 'PATCH',
    );
    await panel.getByRole('button', { name: 'Сохранить изменения', exact: true }).click();
    const response = await patch,
      updated = await response.json();
    assert.equal(response.status(), 200);
    assert.equal(updated.id, created.item.id);
    assert.equal(updated.name, edited);
    if (kind !== 'tags')
      assert.equal(updated.description, 'Описание, введённое во время сохранения');
    const listing = await (
      await context.request.get(origin + '/api/v1/' + kind + '?limit=100')
    ).json();
    const matches = listing.items.filter((item) => item.name === name || item.name === edited);
    assert.equal(matches.length, 1);
    assert.equal(matches[0].id, created.item.id);
    report.scenarios.push({
      width,
      kind,
      createdID: created.item.id,
      updatedID: updated.id,
      matchingObjects: matches.length,
      descriptionAXName,
    });
    await page.screenshot({ path: directory + '/' + width + '-' + kind + '.png' });
  }
  if (!axOnly) {
    // Leaving the section must fence the old response without locking navigation.
    await page.setViewportSize({ width: 390, height: 844 });
    await section('collections');
    const panel = page.locator('.settings-content');
    await panel.getByRole('button', { name: '+ Создать', exact: true }).click();
    await panel.getByLabel('Название', { exact: true }).fill('Альбом с поздним ответом');
    const held = await holdCreate('collections');
    await panel.getByRole('button', { name: 'Создать', exact: true }).click();
    const created = await held.responseSeen;
    assert.equal(created.status, 201);
    page.once('dialog', (dialog) => dialog.accept());
    await section('tags');
    await panel.getByLabel('Название', { exact: true }).fill('Несохранённый новый тег');
    const lateResponse = page.waitForResponse(
      (response) =>
        response.url() === origin + '/api/v1/collections' && response.request().method() === 'POST',
    );
    await held.release();
    await (await lateResponse).finished();
    await page.evaluate(
      () => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve))),
    );
    await expect(panel.getByLabel('Название', { exact: true })).toHaveValue(
      'Несохранённый новый тег',
    );
    await expect(panel.getByRole('button', { name: 'Создать', exact: true })).toBeEnabled();
    await expect(panel.getByRole('status')).toHaveCount(0);
    await page.screenshot({ path: directory + '/late-response-after-navigation.png' });
    report.scenarios.push({ name: 'late-response-after-navigation', draftPreserved: true });
  }
  assert.deepEqual(report.errors, []);
} catch (error) {
  report.failure = error.message;
  process.exitCode = 1;
  await page.screenshot({ path: directory + '/failure.png' });
} finally {
  releasePending?.();
  if (session) {
    try {
      const current = await (await context.request.get(origin + '/api/v1/auth/session')).json();
      await command(
        '/me/deletion',
        { current_password: password, confirmation: 'DELETE_ACCOUNT' },
        { 'If-Match': `"user:${current.user.id}:${current.user.version}"` },
      );
      report.cleanup = true;
    } catch (error) {
      report.cleanupError = error.message;
      process.exitCode = 1;
    }
  }
  await writeFile(directory + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
  await browser.close();
}
console.log(JSON.stringify(report, null, 2));

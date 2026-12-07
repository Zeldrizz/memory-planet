// Shared fixtures for acceptance tests. Requests are limited to a disposable local app.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdir, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';
import { observeAPI } from '../../tools/api-codegen/validate.mjs';

export async function localApplication() {
  const origin = process.env.E2E_ORIGIN || 'http://localhost:18089';
  const mailpit = process.env.E2E_MAILPIT || 'http://localhost:18026';
  for (const address of [origin, mailpit]) {
    assert.ok(
      ['localhost', '127.0.0.1', '[::1]'].includes(new URL(address).hostname),
      'A disposable localhost app is required',
    );
  }
  const folder = process.env.E2E_REPORT_DIR || 'reports/collaboration';
  await mkdir(folder, { recursive: true, mode: 0o700 });
  const browser = await chromium.launch({
    executablePath: process.env.CHROME_PATH || '/usr/bin/google-chrome',
    headless: true,
    args: ['--no-sandbox', '--enable-unsafe-swiftshader', '--disable-quic'],
  });
  const people = [],
    errors = [];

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

  async function register(label) {
    const person = {
      context: await browser.newContext({
        viewport: { width: 1440, height: 1000 },
        locale: 'ru-RU',
      }),
      handle: 'collab_' + Date.now() + '_' + randomUUID().slice(0, 5),
      password: 'Synthetic-collaboration-password-2026!',
    };
    person.email = person.handle + '@example.test';
    people.push(person);
    await call(person, '/auth/register', 'POST', {
      handle: person.handle,
      email: person.email,
      password: person.password,
      display_name: label,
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
    person.page = await person.context.newPage();
    person.page.setDefaultTimeout(20000);
    person.page.on('pageerror', (error) => errors.push(error.message));
    person.contract = observeAPI(person.page);
    await person.page.goto(origin);
    return person;
  }

  async function close() {
    for (const person of people) {
      if (person.session)
        await call(person, '/me/deletion', 'POST', { password: person.password }).catch(() => {});
    }
    await browser.close();
  }
  async function snapshot(page, name) {
    assert.ok(
      await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1),
      name + ': viewport overflow',
    );
    await page.screenshot({ path: `${folder}/${name}.png` });
  }
  async function saveReport(report) {
    await writeFile(`${folder}/collaboration.json`, JSON.stringify({ ...report, errors }, null, 2));
  }
  return { origin, folder, browser, people, errors, register, call, close, snapshot, saveReport };
}

// Populated UI interactions. Only disposable interface_* accounts are mutated.
import assert from 'node:assert/strict';
import { mkdir, rm, writeFile } from 'node:fs/promises';
import { chromium, firefox, webkit, expect } from '@playwright/test';
import { auditAccessibility } from './accessibility.mjs';

const origin = process.env.E2E_ORIGIN ?? 'http://localhost:8088';
const mailpit = process.env.E2E_MAILPIT ?? 'http://localhost:8025';
const profileOnly = process.env.INTERFACE_PROFILE_ONLY === '1';
const folder =
  process.env.E2E_REPORT_DIR ??
  (profileOnly ? 'reports/interface-profile-followup' : 'reports/interface-rebuild');
const password = 'Interface-review-2026-synthetic!';
const engineName = process.env.E2E_BROWSER ?? 'chromium';
const selectedWidths = (process.env.E2E_VIEWPORTS ?? '').split(',').filter(Boolean).map(Number);
const sizes = [
  { width: 320, height: 740 },
  { width: 360, height: 800 },
  { width: 390, height: 844 },
  { width: 430, height: 932 },
  { width: 600, height: 960 },
  { width: 768, height: 1024 },
  { width: 844, height: 390 },
  { width: 1024, height: 768 },
  { width: 1440, height: 1000 },
  { width: 1920, height: 1080 },
].filter((size) => !selectedWidths.length || selectedWidths.includes(size.width));
const sections = {
  profile: /^(Профиль|Профиль и вход|Личные данные)$/,
  friends: /^Друзья$/,
  'audience-groups': /^(Группы людей|Группы друзей|Группы)$/,
  'access-categories': /^(Категории доступа|Категории|Кто видит воспоминания)$/,
  tags: /^Теги$/,
  collections: /^Альбомы$/,
  storage: /^(Хранилище|Файлы и хранилище)$/,
  audit: /^История действий$/,
};
const report = {
  started: new Date().toISOString(),
  scenes: [],
  actions: [],
  layoutFindings: [],
  checks: [],
  errors: [],
  console: [],
  cleanup: [],
};
assert.ok(['chromium', 'firefox', 'webkit'].includes(engineName));
const browser = await { chromium, firefox, webkit }[engineName].launch(
  engineName === 'chromium'
    ? {
        executablePath: process.env.CHROME_PATH ?? '/usr/bin/google-chrome',
        args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
      }
    : { headless: true },
);
const contexts = [],
  fixtures = [];
let page, owner, friend, memoryID;
const nav = () => page.getByRole('navigation', { name: 'Основная навигация' });
const content = () => page.locator('.settings-content');
const exactButton = (scope, name) => scope.getByRole('button', { name, exact: true });
async function contextFor(size) {
  const mobile = size.width < 900;
  // Deliberately use an English browser with a Russian app account: the date
  // field must follow the app locale, not silently become MM/DD/YYYY.
  const context = await browser.newContext({
    viewport: size,
    hasTouch: mobile,
    ...(engineName === 'firefox' ? {} : { isMobile: mobile }),
    locale: 'en-US',
    reducedMotion: 'reduce',
  });
  await context.addInitScript(() => {
    window.__interfaceActions = [];
    for (const kind of ['click', 'change'])
      document.addEventListener(
        kind,
        (event) => {
          const target =
            event.target instanceof Element
              ? event.target.closest('button,a,summary,input,select,textarea')
              : null;
          if (!target) return;
          // Log control identity, never entered text/password or request headers.
          const labels = target.labels
            ? [...target.labels]
                .map((label) => label.textContent.trim().replace(/\s+/g, ' '))
                .join(' ')
            : '';
          window.__interfaceActions.push({
            event: kind,
            tag: target.tagName,
            type: target.getAttribute('type'),
            name:
              target.getAttribute('aria-label') ||
              labels ||
              target.getAttribute('name') ||
              target.textContent.trim().replace(/\s+/g, ' ').slice(0, 120),
          });
        },
        true,
      );
  });
  context.setDefaultTimeout(20000);
  contexts.push(context);
  return context;
}
async function command(fixture, path, { method = 'POST', data, headers = {} } = {}) {
  const response = await fixture.context.request.fetch(origin + '/api/v1' + path, {
    method,
    data,
    headers: {
      Origin: origin,
      'Idempotency-Key': crypto.randomUUID(),
      ...(fixture.session ? { 'X-CSRF-Token': fixture.session.csrf_token } : {}),
      ...headers,
    },
  });
  assert.ok(response.ok(), path + ': ' + response.status() + ' ' + (await response.text()));
  return response.status() === 204 ? null : response.json();
}
async function read(fixture, path) {
  return command(fixture, path, { method: 'GET' });
}
async function createFixture(label, context) {
  const handle = 'interface_' + label + '_' + Date.now(),
    email = handle + '@example.test';
  const fixture = { handle, email, context, session: null };
  fixtures.push(fixture);
  await command(fixture, '/auth/register', {
    data: {
      handle,
      email,
      password,
      display_name:
        label === 'owner' ? 'Александра — тест интерфейса' : 'Друг для проверки доступа',
      locale: 'ru',
    },
  });
  let token;
  await expect
    .poll(
      async () => {
        const response = await context.request.get(mailpit + '/api/v1/messages');
        const inbox = await response.json();
        const message = inbox.messages.find((item) => item.To.some((to) => to.Address === email));
        if (message) {
          const detail = await (
            await context.request.get(mailpit + '/api/v1/message/' + message.ID)
          ).json();
          token = detail.Text.match(/verify#token=([^\s]+)/)?.[1];
        }
        return Boolean(token);
      },
      { timeout: 30000 },
    )
    .toBe(true);
  await command(fixture, '/auth/verify-email', { data: { token, password } });
  fixture.session = await command(fixture, '/auth/login', { data: { email, password } });
  return fixture;
}
async function attach(context) {
  page = await context.newPage();
  page.on('pageerror', (error) => report.errors.push(error.message));
  page.on('console', (message) => {
    if (['warning', 'error'].includes(message.type()))
      report.console.push({ type: message.type(), message: message.text() });
  });
  await page.goto(origin);
  await expect(page.getByRole('button', { name: 'Перейти к моему местоположению' })).toBeEnabled({
    timeout: 60000,
  });
}
async function openSettings() {
  if (await page.locator('.settings-dialog').isVisible()) return;
  if (await nav().isVisible()) await exactButton(nav(), 'Профиль').click();
  else await page.locator('.profile-button').click();
  await expect(page.locator('.settings-dialog')).toBeVisible();
}
async function section(id) {
  await openSettings();
  const target = page.locator('[data-settings-section="' + id + '"]:visible').first();
  if (await target.count()) await target.click();
  else if (await page.getByLabel('Раздел настроек', { exact: true }).isVisible())
    await page.getByLabel('Раздел настроек', { exact: true }).selectOption(id);
  else {
    let button = page
      .locator('.settings-dialog')
      .getByRole('button', { name: sections[id] })
      .first();
    if (!(await button.isVisible())) {
      const back = page.locator('[data-settings-back]:visible').first();
      if (await back.count()) await back.click();
      else
        await page
          .locator('.settings-dialog')
          .getByRole('button', { name: /Назад|Все настройки|К профилю/ })
          .first()
          .click();
      button = page.locator('.settings-dialog').getByRole('button', { name: sections[id] }).first();
    }
    await button.click();
  }
  await expect(content()).toBeVisible();
}
async function closeSettings() {
  if (await nav().isVisible()) {
    await exactButton(nav(), 'Карта').click();
    await expect(page.locator('.settings-dialog')).toBeHidden();
  } else {
    const button = page
      .locator('.settings-dialog')
      .getByRole('button', { name: /Закрыть настройки|Вернуться к карте|Назад к карте/ })
      .first();
    await button.click();
    await expect(page.locator('.settings-dialog')).toBeHidden();
  }
}
async function library() {
  if (await page.locator('.settings-dialog').isVisible()) await closeSettings();
  if (await nav().isVisible())
    await nav()
      .getByRole('button', { name: /^(Истории|Воспоминания|Список)$/ })
      .click();
  await expect(page.locator('.library-panel')).toBeVisible();
  await expect(page.locator('.memory-list')).toHaveAttribute('aria-busy', 'false');
}
async function populatedSection(id) {
  if (id === 'profile')
    await expect(content().locator('input[name="name"]')).toHaveValue('Саша — летние путешествия');
  if (id === 'friends')
    await expect(content().locator('.person strong')).toHaveText('Друг для проверки доступа');
  const names = {
    'audience-groups': 'Близкие друзья',
    'access-categories': 'Путешествия с друзьями',
    tags: 'Прогулки у моря — избранное',
    collections: 'Лето 2026 — Сеул, Инчхон и любимые места — избранное',
  };
  if (names[id]) {
    await exactButton(content().locator('.organization-list'), names[id]).click();
    await expect(content().getByLabel('Название', { exact: true })).toHaveValue(names[id]);
    if (id === 'audience-groups' || id === 'access-categories')
      await expect(content().getByRole('checkbox')).toBeChecked();
  }
  if (id === 'storage') {
    await expect(content().locator('.storage-total')).toBeVisible();
    await expect(content().getByRole('link', { name: /Скачать ZIP/ })).toBeVisible();
  }
  if (id === 'audit')
    await expect.poll(() => content().locator('.settings-row').count()).toBeGreaterThan(5);
}
async function snapshot(name, scope = 'body', axe = true) {
  const screenshot = folder + '/' + name + '.png';
  await page.screenshot({ path: screenshot });
  report.actions.push(
    ...(await page.evaluate(() => window.__interfaceActions.splice(0))).map((action) => ({
      ...action,
      beforeScene: name,
      viewport: page.viewportSize(),
    })),
  );
  const geometry = await page.locator(scope).evaluate((root) => {
    const width = innerWidth,
      height = innerHeight;
    const controls = [
      ...root.querySelectorAll(
        'button, input:not([type="hidden"]), select, textarea, summary, a[href]',
      ),
    ]
      .filter((node) => {
        if (
          !node.getClientRects().length ||
          getComputedStyle(node).visibility === 'hidden' ||
          node.closest('[hidden]')
        )
          return false;
        // Chromium may retain layout boxes inside closed <details>. Their form
        // controls are not painted/hit-testable; only the summary is visible.
        let details = node.closest('details:not([open])');
        while (details) {
          if (!details.querySelector(':scope > summary')?.contains(node)) return false;
          details = details.parentElement?.closest('details:not([open])') ?? null;
        }
        return true;
      })
      .map((node) => {
        const r = node.getBoundingClientRect(),
          s = getComputedStyle(node);
        return {
          tag: node.tagName,
          type: node.getAttribute('type'),
          name:
            node.getAttribute('aria-label') ||
            node.textContent?.trim().replace(/\s+/g, ' ').slice(0, 120) ||
            node.getAttribute('name') ||
            '',
          x: r.x,
          y: r.y,
          width: r.width,
          height: r.height,
          font: parseFloat(s.fontSize),
          color: s.color,
          background: s.backgroundColor,
          radius: s.borderRadius,
          disabled: Boolean(node.disabled),
          inViewport: r.bottom > 0 && r.top < height,
          overflow: node.scrollWidth > node.clientWidth + 2,
        };
      });
    return {
      viewport: { width, height },
      documentOverflow: document.documentElement.scrollWidth > width + 1,
      panelOverflow: root.scrollWidth > root.clientWidth + 1,
      controls,
    };
  });
  const finding = (kind, controls = []) =>
    report.layoutFindings.push({ scene: name, kind, controls });
  if (geometry.documentOverflow) finding('document horizontal overflow');
  if (scope !== 'body' && geometry.panelOverflow) finding('panel horizontal overflow');
  const clipped = geometry.controls.filter(
    (item) =>
      item.inViewport &&
      item.width > 0 &&
      (item.x < -1 || item.x + item.width > geometry.viewport.width + 1),
  );
  if (clipped.length) finding('controls clipped horizontally', clipped);
  // Record every visible control; assert application buttons (map attribution has
  // its own compact third-party widget). Native checkboxes use their full label.
  if (geometry.viewport.width < 900 && scope !== 'body') {
    const tiny = geometry.controls.filter(
      (item) =>
        item.inViewport && item.tag === 'BUTTON' && (item.width < 43.5 || item.height < 43.5),
    );
    if (tiny.length) finding('touch button smaller than 44 CSS px', tiny);
    const tinyText = geometry.controls.filter(
      (item) =>
        item.inViewport &&
        ['INPUT', 'SELECT', 'TEXTAREA'].includes(item.tag) &&
        !['checkbox', 'radio'].includes(item.type) &&
        item.font < 16,
    );
    if (tinyText.length) finding('mobile form text smaller than 16 CSS px', tinyText);
  }
  if (scope === '.settings-dialog') {
    const navigation = await nav()
      .getByRole('button')
      .evaluateAll((buttons) =>
        buttons.map((button) => {
          const r = button.getBoundingClientRect(),
            target = document.elementFromPoint(r.left + r.width / 2, r.top + r.height / 2);
          return {
            name: button.textContent.trim(),
            width: r.width,
            height: r.height,
            reachable: Boolean(target && button.contains(target)),
          };
        }),
      );
    if (navigation.length < 4) finding('main navigation missing');
    const blocked = navigation.filter(
      (item) => !item.reachable || item.width < 43.5 || item.height < 43.5,
    );
    if (blocked.length) finding('navigation covered or too small', blocked);
    geometry.navigation = navigation;
  }
  const audit = axe ? await auditAccessibility(page, name) : { scene: name, violations: [] };
  report.scenes.push({ ...audit, screenshot, geometry });
  await writeFile(folder + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
}
async function disclosure(text, scope = page) {
  const summary = scope.locator('summary').filter({ hasText: text }).first();
  const open = await summary.evaluate((node) => node.parentElement.open);
  if (!open) await summary.click();
}
async function acceptNext(action) {
  page.once('dialog', (dialog) => dialog.accept());
  await action();
}
async function dismissDiscard(action) {
  let asked = false;
  page.once('dialog', async (dialog) => {
    asked = true;
    await dialog.dismiss();
  });
  await action();
  assert.equal(asked, true, 'unsaved changes were discarded without confirmation');
}
async function waitStatus() {
  await expect(content().locator('.form-message')).toBeVisible();
}
async function saveOrganization(name, description = '') {
  await content().locator('.organization-list button').first().click();
  await content().getByLabel('Название', { exact: true }).fill(name);
  if (description) await content().getByLabel('Описание', { exact: true }).fill(description);
  await exactButton(content(), 'Создать').click();
  await waitStatus();
  await expect(content().getByLabel('Название', { exact: true })).toHaveValue(name);
}

await mkdir(folder, { recursive: true });
try {
  owner = await createFixture('owner', await contextFor({ width: 390, height: 844 }));
  if (!profileOnly)
    friend = await createFixture('friend', await contextFor({ width: 390, height: 844 }));
  await attach(owner.context);

  await section('profile');
  await snapshot('01-profile', '.settings-dialog');
  await expect(nav()).toBeVisible();
  assert.ok(
    await nav().evaluate((node) => {
      const r = node.getBoundingClientRect();
      return r.top >= 0 && r.bottom <= innerHeight;
    }),
    'profile bottom navigation outside viewport',
  );
  await content().locator('input[name="name"]').fill('Саша — летние путешествия');
  await content().locator('input[name="timezone"]').fill('Europe/Moscow');
  await content().locator('select[name="avatar_symbol"]').selectOption({ index: 1 });
  await content().locator('select[name="avatar_color"]').selectOption({ index: 1 });
  await content().locator('select[name="map_labels"]').selectOption('ru');
  await content().locator('input[name="map_remember"]').uncheck();
  await exactButton(content(), 'Сохранить профиль').click();
  await waitStatus();
  await disclosure('Изменить пароль', content());
  await content().locator('input[name="current"]').fill('Wrong-current-password!');
  await content().locator('input[name="next"]').fill('Another-synthetic-password!');
  await exactButton(content(), 'Сменить пароль').click();
  await expect(content().getByRole('alert')).toBeVisible();
  if (profileOnly)
    await expect(content().getByRole('alert')).toHaveText('Текущий пароль указан неверно.');
  await snapshot('02-password-error', '.settings-dialog');
  await disclosure(/Удалить аккаунт/, content());
  await snapshot('03-account-deletion-expanded', '.settings-dialog');
  if (profileOnly) {
    await content().locator('input[name="password"]').fill('Wrong-current-password!');
    await content().locator('input[name="confirmation"]').fill(owner.handle);
    await exactButton(content(), 'Удалить аккаунт без возможности восстановления').click();
    await expect(content().getByRole('alert')).toHaveText('Текущий пароль указан неверно.');
    await snapshot('04-deletion-password-error', '.settings-dialog');
    await expect
      .poll(async () => (await read(owner, '/auth/session')).user.id)
      .toBe(owner.session.user.id);
  }
  await acceptNext(closeSettings);
  report.checks.push(
    'profile update, avatar/map preferences, invalid password, expanded account deletion, usable bottom navigation',
  );

  if (!profileOnly) {
    await section('friends');
    await content()
      .getByLabel('Имя пользователя друга')
      .fill('missing_' + Date.now());
    await exactButton(content(), 'Пригласить').click();
    await expect(content().getByRole('alert')).toBeVisible();
    await snapshot('04-friend-not-found', '.settings-dialog');
    await content().getByLabel('Имя пользователя друга').fill(friend.handle);
    await exactButton(content(), 'Пригласить').click();
    await waitStatus();
    await snapshot('05-outgoing-invitation', '.settings-dialog');
    await exactButton(content(), 'Отменить').click();
    await waitStatus();
    await command(friend, '/friend-requests', { data: { target_handle: owner.handle } });
    await section('tags');
    await section('friends');
    await exactButton(content(), 'Принять').click();
    await waitStatus();
    await snapshot('06-friend-accepted', '.settings-dialog');
    await acceptNext(() =>
      content()
        .getByRole('button', { name: /^(Блокировать|Заблокировать)$/ })
        .click(),
    );
    await waitStatus();
    await exactButton(content(), 'Разблокировать').click();
    await waitStatus();
    await command(friend, '/friend-requests', { data: { target_handle: owner.handle } });
    await section('tags');
    await section('friends');
    await exactButton(content(), 'Принять').click();
    await waitStatus();
    report.checks.push(
      'friend not found, outgoing invite/cancel, incoming accept, block/unblock and re-invite',
    );

    await section('audience-groups');
    await saveOrganization('Близкие друзья', 'Люди, с которыми делюсь поездками.');
    // Membership is persisted before the controlled checkbox changes; unlike a
    // local checkbox it need not flip synchronously during Playwright.check().
    await content().getByRole('checkbox').click();
    await expect(content().getByRole('checkbox')).toBeChecked();
    await waitStatus();
    await snapshot('07-group-member', '.settings-dialog');
    await section('access-categories');
    await saveOrganization('Путешествия с друзьями', 'Фотографии и заметки из поездок.');
    await content().getByRole('checkbox', { name: 'Близкие друзья' }).check();
    await dismissDiscard(() => page.locator('[data-settings-back]').click());
    await expect(content().getByRole('checkbox', { name: 'Близкие друзья' })).toBeChecked();
    await content()
      .getByRole('button', { name: /^(Проверить аудиторию|Показать список людей)$/ })
      .click();
    await expect(content().locator('.audience-preview')).toContainText('Друг для проверки доступа');
    await snapshot('08-category-audience', '.settings-dialog');
    await acceptNext(() => exactButton(content(), 'Сохранить доступ').click());
    await waitStatus();
    await saveOrganization('Проверочная категория');
    await content().getByLabel('Название', { exact: true }).fill('Категория для удаления');
    await content()
      .getByRole('button', { name: /^(Сохранить название|Сохранить изменения)$/ })
      .click();
    await waitStatus();
    await acceptNext(() => exactButton(content(), 'Удалить').click());
    await waitStatus();
    await expect(content().locator('.organization-list')).not.toContainText(
      'Категория для удаления',
    );
    await section('audience-groups');
    await saveOrganization('Проверочная группа');
    await content().getByLabel('Название', { exact: true }).fill('Группа для удаления');
    await content()
      .getByRole('button', { name: /^(Сохранить название|Сохранить изменения)$/ })
      .click();
    await waitStatus();
    await acceptNext(() => exactButton(content(), 'Удалить').click());
    await waitStatus();
    await expect(content().locator('.organization-list')).not.toContainText('Группа для удаления');

    for (const [id, name] of [
      ['tags', 'Прогулки у моря'],
      ['collections', 'Лето 2026 — Сеул, Инчхон и любимые места'],
    ]) {
      await section(id);
      await page.route(
        '**/api/v1/' + id,
        (route) =>
          route.request().method() === 'POST'
            ? route.fulfill({
                status: 503,
                contentType: 'application/json',
                body: '{"code":"dependency_unavailable"}',
              })
            : route.continue(),
        { times: 1 },
      );
      await content().getByLabel('Название', { exact: true }).fill(name);
      await exactButton(content(), 'Создать').click();
      await expect(content().getByRole('alert')).toBeVisible();
      await expect(content().getByLabel('Название', { exact: true })).toHaveValue(name);
      await snapshot('09-' + id + '-save-error', '.settings-dialog');
      await exactButton(content(), 'Создать').click();
      await waitStatus();
      await content()
        .getByLabel('Название', { exact: true })
        .fill(name + ' — избранное');
      await dismissDiscard(() => content().locator('.organization-list button').first().click());
      await expect(content().getByLabel('Название', { exact: true })).toHaveValue(
        name + ' — избранное',
      );
      await content()
        .getByRole('button', { name: /^(Сохранить название|Сохранить изменения)$/ })
        .click();
      await waitStatus();
      await snapshot('10-' + id + '-renamed', '.settings-dialog');
      await expect(content().locator('.form-message')).toHaveText('Изменения сохранены.');
      await saveOrganization('Удаляемый ' + id);
      await acceptNext(() => exactButton(content(), 'Удалить').click());
      await waitStatus();
      await expect(content().locator('.organization-list')).not.toContainText('Удаляемый ' + id);
    }
    report.checks.push(
      'group member, category audience preview/grants, tag and album create/rename/delete, server failure retains input',
    );

    await closeSettings();
    await exactButton(nav(), 'Добавить').click();
    await expect(page.locator('.memory-form')).toHaveCount(0);
    const canvasBox = await page.locator('.maplibregl-canvas').boundingBox();
    await page
      .locator('.maplibregl-canvas')
      .tap({ position: { x: canvasBox.width / 2, y: canvasBox.height * 0.45 } });
    await exactButton(page, 'Да, здесь').click();
    await page.getByLabel('Название', { exact: true }).fill('Вечер у реки — любимое воспоминание');
    await page
      .getByLabel(/Описание.*необязательно/)
      .fill('Мы гуляли до заката.\nОбычный текст **без форматирования** и #вечер.');
    await disclosure(/^Теги$/);
    await page.getByLabel('Новый тег', { exact: true }).fill('#вечер');
    await exactButton(page, 'Добавить тег').click();
    await exactButton(page, 'Убрать #вечер').click();
    await page.getByLabel('Новый тег', { exact: true }).fill('#вечер');
    await page.getByLabel('Новый тег', { exact: true }).press('Enter');
    await page.getByLabel('Название альбома', { exact: true }).fill('Прогулки у воды');
    await exactButton(page, 'Создать альбом').click();
    await disclosure(/Когда это было|Добавить дату/);
    const day = page.getByLabel(/^День воспоминания/);
    await expect(day).toHaveAttribute('placeholder', 'ДД.ММ.ГГГГ');
    await day.fill('31.02.2026');
    await day.blur();
    await expect(day).toHaveAttribute('aria-invalid', 'true');
    await snapshot('11-date-error', '.memory-panel');
    await day.fill('22.09.2026');
    await day.blur();
    await disclosure('Уточнить время и часовой пояс');
    await page.getByLabel('Местное время', { exact: true }).fill('18:30:00');
    await page
      .locator('.memory-form select')
      .filter({ has: page.locator('option[value="KNOWN_ZONE"]') })
      .selectOption('KNOWN_ZONE');
    await page.getByLabel('Часовой пояс места', { exact: true }).fill('Asia/Seoul');
    await snapshot('11-memory-expanded-editor', '.memory-panel');
    await exactButton(page, 'Сохранить на карте').click();
    await expect(page.locator('.memory-text').first()).toContainText('**без форматирования**');
    const memories = await read(owner, '/memories');
    assert.equal(memories.items.length, 1);
    memoryID = memories.items[0].id;
    await disclosure(/Кто видит это воспоминание|Кому видно воспоминание/);
    await page.locator('.audience-preview select').selectOption(friend.session.user.id);
    await expect(page.locator('.friend-preview')).toBeVisible();
    await snapshot('12-private-audience', '.memory-panel');
    await exactButton(page, 'Редактировать').click();
    await page
      .getByRole('combobox', { name: /Кто увидит|Кому видно/ })
      .selectOption({ label: 'Путешествия с друзьями · групп: 1' });
    await page.getByRole('button', { name: /^(Сохранить историю|Сохранить изменения)$/ }).click();
    await disclosure(/Кто видит это воспоминание|Кому видно воспоминание/);
    await page.locator('.audience-preview select').selectOption(friend.session.user.id);
    await expect(page.locator('.friend-preview')).toContainText('Вечер у реки');
    await snapshot('13-shared-audience', '.memory-panel');
    await exactButton(page, 'Переместить в корзину').click();
    await snapshot('14-trash-confirmation', '.memory-panel');
    await exactButton(page.locator('.confirm-box'), 'Отмена').click();
    await exactButton(page, 'Снять с публикации').click();
    await snapshot('14-hide-confirmation', '.memory-panel');
    await exactButton(page.locator('.confirm-box'), 'В черновики').click();
    await expect(page.locator('.memory-state-note')).toBeVisible();
    await exactButton(page, 'Добавить на карту').click();
    await expect(page.locator('.memory-state-note')).toBeHidden();
    await exactButton(page, 'Переместить в корзину').click();
    await exactButton(page.locator('.confirm-box'), 'В корзину').click();
    await expect(page.locator('.memory-panel')).toBeHidden();
    await library();
    await exactButton(page.locator('.library-tabs'), 'Корзина').click();
    await expect(page.locator('.memory-list-open')).toContainText('Вечер у реки');
    await snapshot('14-library-trash', '.library-panel');
    await exactButton(page.locator('.library-panel'), 'Восстановить').click();
    await expect(page.locator('.memory-list-open')).toHaveCount(0);
    await exactButton(page.locator('.library-tabs'), 'Все записи').click();
    await page.locator('.memory-list-open').filter({ hasText: 'Вечер у реки' }).click();
    const restored = await read(owner, '/memories/' + memoryID);
    assert.equal(restored.state, 'PUBLISHED');
    const categories = await read(owner, '/access-categories');
    assert.equal(restored.category_id, categories.items.find((item) => item.is_private_system).id);
    await exactButton(page, 'Закрыть воспоминание').click();
    report.checks.push(
      'map-first creation, plain text, inline tag and album, Russian date validation/timezone, private/shared preview, edit, hide/republish, cancelled and confirmed trash, restore to private on map',
    );

    await section('storage');
    await page.getByRole('button', { name: /Создать экспорт|Создать архив/ }).click();
    await expect(page.getByRole('link', { name: /Скачать ZIP/ })).toBeVisible({ timeout: 90000 });
    await disclosure('Проверить контрольную сумму');
    await snapshot('15-export-ready', '.settings-dialog');
    await page.getByRole('button', { name: 'Обновить архивы' }).click();
    const downloadEvent = page.waitForEvent('download');
    await page.getByRole('link', { name: /Скачать ZIP/ }).click();
    const download = await downloadEvent;
    assert.equal(await download.failure(), null);
    await page
      .getByLabel('Архив Memory Planet', { exact: true })
      .setInputFiles({ name: 'empty.zip', mimeType: 'application/zip', buffer: Buffer.alloc(0) });
    await expect(content().getByRole('alert')).toBeVisible();
    await snapshot('16-import-empty-file-error', '.settings-dialog');
    report.checks.push(
      'export real archive, SHA-256 disclosure, download, refresh, empty ZIP validation',
    );
    await closeSettings();

    // Independent contexts: desktop is actually mouse/keyboard, mobile has touch.
    for (const size of sizes) {
      const context = await contextFor(size);
      const fixture = { context, session: null };
      fixture.session = await command(fixture, '/auth/login', {
        data: { email: owner.email, password },
      });
      await attach(context);
      // Repeated mutations are confined to this disposable fixture.
      page.on('dialog', (dialog) => dialog.accept());
      await snapshot('world-' + size.width);
      await library();
      await snapshot('library-' + size.width, '.library-panel');
      await disclosure(
        /Период, теги и другие фильтры|Другие фильтры|Ещё фильтры/,
        page.locator('.library-panel'),
      );
      await snapshot('library-filters-' + size.width, '.library-panel');
      await page.getByLabel('Поиск по воспоминаниям').fill('ничего_не_найдено');
      await expect(page.locator('.memory-list-open')).toHaveCount(0);
      await expect(page.locator('.memory-list')).toHaveAttribute('aria-busy', 'false');
      await snapshot('library-empty-' + size.width, '.library-panel', false);
      await exactButton(page, 'Сбросить фильтры').click();
      await page.locator('.memory-list-open').filter({ hasText: 'Вечер у реки' }).click();
      await expect(page.locator('.memory-content > h2')).toHaveText(
        'Вечер у реки — любимое воспоминание',
      );
      await snapshot('memory-' + size.width, '.memory-panel');
      await exactButton(page, 'Редактировать').click();
      await disclosure(/^Теги$/);
      await disclosure(/Когда это было|Добавить дату/);
      await expect(page.getByLabel('День воспоминания', { exact: true })).toHaveValue('22.09.2026');
      await snapshot('editor-expanded-' + size.width, '.memory-panel');
      await exactButton(page, 'Закрыть воспоминание').click();
      await openSettings();
      await snapshot('settings-overview-' + size.width, '.settings-dialog');
      for (const id of Object.keys(sections)) {
        await section(id);
        await populatedSection(id);
        if (id === 'profile') {
          await exactButton(content(), 'Сохранить профиль').click();
          await waitStatus();
        }
        if (id === 'friends') {
          await exactButton(content(), 'Воспоминания друга').click();
          await expect(page.locator('.library-panel')).toBeVisible();
          await expect(page.locator('.library-panel .viewing-friend')).toContainText(
            'Друг для проверки доступа',
          );
          await expect(page.locator('.empty-library')).toContainText('Нет доступных воспоминаний');
          await snapshot('friend-empty-' + size.width, '.library-panel');
          await section(id);
          await populatedSection(id);
        }
        if (id === 'audience-groups') {
          for (const included of [false, true]) {
            // Wait for the authoritative membership refresh, not the native
            // checkbox's transient state before the asynchronous save finishes.
            await Promise.all([
              page.waitForResponse(
                (response) =>
                  response.request().method() === 'GET' &&
                  /\/audience-groups\/[^/]+\/members(?:\?|$)/.test(response.url()) &&
                  response.status() === 200,
              ),
              content().getByRole('checkbox').click(),
            ]);
            await expect(content().getByRole('checkbox')).toBeChecked({ checked: included });
            await waitStatus();
          }
        }
        if (id === 'access-categories') {
          await exactButton(content(), 'Показать список людей').click();
          await expect(content().locator('.audience-preview')).toContainText(
            'Друг для проверки доступа',
          );
          await exactButton(content(), 'Сохранить доступ').click();
          await waitStatus();
        }
        if (id === 'tags' || id === 'collections') {
          await saveOrganization('Проверка ' + id + ' ' + size.width);
          await content()
            .getByLabel('Название', { exact: true })
            .fill('Изменено ' + size.width);
          await exactButton(content(), 'Сохранить изменения').click();
          await waitStatus();
          await exactButton(content(), 'Удалить').click();
          await waitStatus();
          await populatedSection(id);
          await exactButton(content(), 'Открыть воспоминания').click();
          await expect(page.locator('.active-library-filters')).toBeVisible();
          await snapshot('open-' + id + '-' + size.width, '.library-panel');
          await section(id);
          await populatedSection(id);
        }
        if (id === 'storage') await exactButton(content(), 'Обновить архивы').click();
        await content().evaluate((node) => {
          node.scrollTop = 0;
        });
        await snapshot('settings-' + id + '-' + size.width, '.settings-dialog');
        if (id === 'profile') {
          await disclosure('Изменить пароль', content());
          await disclosure(/Удалить аккаунт/, content());
          await content().evaluate((node) => {
            node.scrollTop = node.scrollHeight;
          });
          await snapshot('settings-profile-bottom-' + size.width, '.settings-dialog');
        }
        if (id === 'audit') {
          await expect(content()).toHaveAttribute('tabindex', '0');
          const scrollable = await content().evaluate(
            (node) => node.scrollHeight > node.clientHeight,
          );
          await content().focus();
          await page.keyboard.press('End');
          if (scrollable)
            await expect
              .poll(() => content().evaluate((node) => node.scrollTop))
              .toBeGreaterThan(0);
          await snapshot('settings-audit-bottom-' + size.width, '.settings-dialog');
        }
        if (size.width < 900) {
          await expect(nav()).toBeVisible();
          assert.ok(
            await nav().evaluate((node) => {
              const r = node.getBoundingClientRect();
              return r.bottom <= innerHeight && r.height >= 44;
            }),
            'bottom navigation unavailable at ' + size.width,
          );
        }
      }
      await closeSettings();
      if (size.width < 900) {
        await expect(nav().getByRole('button', { name: 'Карта', exact: true })).toHaveAttribute(
          'aria-pressed',
          'true',
        );
      }
      await context.close();
    }
    report.checks.push(
      `${engineName}: ${sizes.map(({ width, height }) => `${width}x${height}`).join(', ')}; populated screens, expanded forms, empty filter result, persistent navigation, keyboard scroll in action history`,
    );
  } else
    report.checks.push(
      'contextual current-password message for password change and account deletion, wrong password keeps session/account intact',
    );
  assert.deepEqual(report.errors, [], 'uncaught application errors');
  report.completed = true;
} catch (failure) {
  report.failure = failure.stack ?? failure.message;
  if (page && !page.isClosed())
    await page.screenshot({ path: folder + '/failure.png' }).catch(() => {});
  console.error(failure);
  process.exitCode = 1;
} finally {
  for (const fixture of fixtures.reverse()) {
    try {
      if (!fixture.session) continue;
      const current = await read(fixture, '/auth/session');
      fixture.session = current;
      await command(fixture, '/me/deletion', {
        data: { current_password: password, confirmation: 'DELETE_ACCOUNT' },
        headers: { 'If-Match': `"user:${current.user.id}:${current.user.version}"` },
      });
      report.cleanup.push({ handle: fixture.handle, deleted: true });
    } catch (error) {
      report.cleanup.push({ handle: fixture.handle, deleted: false, error: error.message });
      process.exitCode = 1;
    }
  }
  report.finished = new Date().toISOString();
  report.result = {
    passed: Boolean(
      report.completed &&
      !report.failure &&
      !report.layoutFindings.length &&
      !report.scenes.some((scene) => scene.violations.length) &&
      !report.errors.length &&
      report.cleanup.every((item) => item.deleted),
    ),
    accessibilityViolationCount: report.scenes.reduce(
      (sum, scene) => sum + scene.violations.length,
      0,
    ),
    layoutFindingCount: report.layoutFindings.length,
  };
  if (report.result.passed) await rm(folder + '/failure.png', { force: true });
  await writeFile(folder + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
  await browser.close();
}
const violations = report.scenes.flatMap((scene) =>
  scene.violations.map((rule) => ({
    scene: scene.scene,
    id: rule.id,
    targets: rule.nodes.map((node) => node.target),
  })),
);
assert.deepEqual(violations, [], 'Accessibility findings: ' + JSON.stringify(violations));
assert.deepEqual(
  report.layoutFindings,
  [],
  'Layout findings: ' + JSON.stringify(report.layoutFindings),
);
console.log(
  JSON.stringify(
    { scenes: report.scenes.length, checks: report.checks, violations, cleanup: report.cleanup },
    null,
    2,
  ),
);

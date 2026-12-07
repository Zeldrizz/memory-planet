// Explicitly invoked LOCAL demonstration. These two accounts are retained for the
// owner. Only resources recorded in the private manifest are created/updated.
import assert from 'node:assert/strict';
import { readFile, writeFile, mkdir, chmod, rename } from 'node:fs/promises';
import { randomBytes, randomUUID } from 'node:crypto';
import { chromium, expect } from '@playwright/test';
import { auditAccessibility } from './accessibility.mjs';
const origin = 'http://localhost:8088',
  folder = 'reports/social-acceptance';
const manifestPath = '.cache/deploy/social-demo.json';
const first = JSON.parse(await readFile('.cache/deploy/demo-account.json', 'utf8'));
assert.equal(first.origin, origin, 'This script only seeds the local demonstration');
let saved;
try {
  saved = JSON.parse(await readFile(manifestPath, 'utf8'));
} catch (error) {
  if (error.code !== 'ENOENT') throw error;
  const handle = 'demo_friend_' + Date.now();
  saved = {
    origin,
    second: {
      handle,
      email: handle + '@memoryplanet.test',
      password: 'Planet-' + randomBytes(18).toString('base64url'),
    },
    resources: [{}, {}],
  };
}
async function persist() {
  await writeFile(manifestPath + '.tmp', JSON.stringify(saved, null, 2) + '\n', { mode: 0o600 });
  await chmod(manifestPath + '.tmp', 0o600);
  await rename(manifestPath + '.tmp', manifestPath);
}
await persist();
await mkdir(folder, { recursive: true });
const report = {
  started: new Date().toISOString(),
  completed: false,
  scenes: [],
  checks: [],
  errors: [],
  actions: [],
};
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
});
const people = [],
  contexts = [];
let activePage;
const version = (kind, item) => `"${kind}:${item.id}:${item.version}"`;
async function call(person, path, method = 'GET', data, tag, key) {
  const response = await person.context.request.fetch(origin + '/api/v1' + path, {
    method,
    data,
    headers: {
      Origin: origin,
      ...(method === 'GET' ? {} : { 'Idempotency-Key': key ?? randomUUID() }),
      ...(person.session ? { 'X-CSRF-Token': person.session.csrf_token } : {}),
      ...(tag ? { 'If-Match': tag } : {}),
    },
  });
  assert.ok(response.ok(), `${method} ${path}: ${response.status()} ${await response.text()}`);
  return response.status() === 204 ? null : response.json();
}
async function list(person, path) {
  let cursor = '',
    items = [];
  do {
    const result = await call(
      person,
      path +
        (path.includes('?') ? '&' : '?') +
        'limit=100' +
        (cursor ? '&cursor=' + encodeURIComponent(cursor) : ''),
    );
    items.push(...result.items);
    cursor = result.next_cursor ?? '';
  } while (cursor);
  return items;
}
async function context(size = { width: 390, height: 844 }) {
  const ctx = await browser.newContext({
    viewport: size,
    isMobile: size.width < 900,
    hasTouch: size.width < 900,
    locale: 'en-US',
    reducedMotion: 'reduce',
  });
  ctx.setDefaultTimeout(20000);
  contexts.push(ctx);
  await ctx.addInitScript(() => {
    window.__socialActions = [];
    document.addEventListener(
      'click',
      (event) => {
        const node =
          event.target instanceof Element ? event.target.closest('button,a,summary') : null;
        if (node)
          window.__socialActions.push(
            node.getAttribute('aria-label') ||
              node.textContent.trim().replace(/\s+/g, ' ').slice(0, 100),
          );
      },
      true,
    );
  });
  return ctx;
}
async function node(person, key, path, name) {
  if (!person.resources[key]) {
    const existing = (await list(person, '/' + path)).find((item) => item.name === name);
    const result =
      existing ??
      (await call(
        person,
        '/' + path,
        'POST',
        { [path === 'collections' ? 'title' : 'name']: name },
        undefined,
        'social-demo:' + person.credentials.handle + ':' + key,
      ));
    person.resources[key] = result.id;
    await persist();
  }
  return call(person, '/' + path + '/' + person.resources[key]);
}
async function settings(page, id) {
  if (!(await page.locator('.settings-dialog').isVisible()))
    await page.getByRole('button', { name: 'Открыть профиль', exact: true }).click();
  const target = page.locator(`[data-settings-section="${id}"]`);
  if (!(await target.isVisible())) await page.locator('[data-settings-back]').click();
  await target.click();
  await expect(page.locator('.settings-content')).toBeVisible();
}
async function library(page) {
  if (await page.locator('.settings-dialog').isVisible()) {
    const navigation = page.getByRole('navigation', { name: 'Основная навигация' });
    if (await navigation.isVisible())
      await navigation.getByRole('button', { name: 'Карта', exact: true }).click();
    else await page.getByRole('button', { name: 'Закрыть настройки', exact: true }).click();
  }
  const nav = page.getByRole('navigation', { name: 'Основная навигация' });
  if (await nav.isVisible()) await nav.getByRole('button', { name: 'Список', exact: true }).click();
  await expect(page.locator('.library-panel')).toBeVisible();
  await expect(page.locator('.memory-list')).toHaveAttribute('aria-busy', 'false');
}
async function screen(page, name) {
  const geometry = await page.evaluate(() => {
    const visible = (node) =>
      node.getClientRects().length &&
      getComputedStyle(node).visibility !== 'hidden' &&
      !node.closest('[inert]') &&
      !node.closest('details:not([open])');
    return {
      overflow: document.documentElement.scrollWidth > innerWidth + 1,
      clipped: [
        ...document.querySelectorAll(
          '.settings-content button,.memory-panel button,.library-panel button',
        ),
      ]
        .filter(visible)
        .filter((node) => {
          const r = node.getBoundingClientRect();
          return r.bottom > 0 && r.top < innerHeight && (r.left < -1 || r.right > innerWidth + 1);
        })
        .map((node) => node.textContent.trim()),
    };
  });
  assert.equal(geometry.overflow, false, name + ' overflow');
  assert.deepEqual(geometry.clipped, [], name + ' clipped controls');
  await page.screenshot({ path: `${folder}/${name}.png` });
  const audit = await auditAccessibility(page, name);
  assert.deepEqual(audit.violations, [], name + ' accessibility');
  report.scenes.push({ name, viewport: page.viewportSize(), ...geometry, audit });
  report.actions.push(
    ...(await page.evaluate(() => window.__socialActions.splice(0))).map((control) => ({
      scene: name,
      control,
    })),
  );
  await writeFile(folder + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
}
async function openMemory(page, title) {
  await library(page);
  await page.getByLabel('Поиск по воспоминаниям').fill(title);
  await expect(page.locator('.memory-list-open')).toHaveCount(1);
  await page.locator('.memory-list-open').click();
  await expect(page.locator('.memory-content > h2')).toHaveText(title);
}
try {
  for (let i = 0; i < 2; i++) {
    const credentials = i ? saved.second : first;
    const person = {
      credentials,
      context: await context(),
      resources: saved.resources[i],
      session: null,
    };
    people.push(person);
    if (i && !saved.registered) {
      const login = await person.context.request.post(origin + '/api/v1/auth/login', {
        data: { email: credentials.email, password: credentials.password },
        headers: { Origin: origin },
      });
      if (login.ok()) {
        saved.registered = true;
        await persist();
      } else {
        const registration = await person.context.request.post(origin + '/api/v1/auth/register', {
          data: { ...credentials, display_name: 'Аня · демо', locale: 'ru' },
          headers: {
            Origin: origin,
            'Idempotency-Key': 'social-demo-register:' + credentials.handle,
          },
        });
        assert.ok(registration.ok() || registration.status() === 409, 'demo registration failed');
        let token;
        await expect
          .poll(
            async () => {
              const inbox = await (
                await person.context.request.get('http://localhost:8025/api/v1/messages')
              ).json();
              const message = inbox.messages.find((item) =>
                item.To.some((to) => to.Address === credentials.email),
              );
              if (message)
                token = (
                  await (
                    await person.context.request.get(
                      'http://localhost:8025/api/v1/message/' + message.ID,
                    )
                  ).json()
                ).Text.match(/verify#token=([^\s]+)/)?.[1];
              return !!token;
            },
            { timeout: 30000 },
          )
          .toBe(true);
        await call(person, '/auth/verify-email', 'POST', { token, password: credentials.password });
        saved.registered = true;
        await persist();
      }
    }
    person.session = await call(person, '/auth/login', 'POST', {
      email: credentials.email,
      password: credentials.password,
    });
    person.page = await person.context.newPage();
    await person.page.goto(origin);
    person.page.on('pageerror', (error) => report.errors.push(error.message));
  }
  const [a, b] = people;
  const ownBefore = await list(a, '/memories?owner=me');
  const untouched = ownBefore
    .filter((item) => !Object.values(a.resources).includes(item.id))
    .map((item) => ({ id: item.id, version: item.version }));
  if (!(await list(a, '/friends')).some((item) => item.user_id === b.session.user.id)) {
    const pending = (await list(b, '/friend-requests?direction=incoming')).find(
      (item) => item.user_id === a.session.user.id,
    );
    if (!pending) {
      await settings(a.page, 'friends');
      await a.page.getByLabel('Имя пользователя друга').fill(b.credentials.handle);
      await a.page.getByRole('button', { name: 'Пригласить', exact: true }).click();
      await expect(a.page.locator('.settings-content .form-message')).toBeVisible();
      await screen(a.page, 'invite-sent');
    }
    await settings(b.page, 'friends');
    await b.page.getByRole('button', { name: 'Принять', exact: true }).click();
    await expect(b.page.locator('.settings-content .form-message')).toBeVisible();
    await screen(b.page, 'invite-accepted');
  }
  for (let i = 0; i < 2; i++) {
    const p = people[i],
      other = people[1 - i];
    let group = await node(p, 'group', 'audience-groups', 'Демо · друзья в путешествии');
    if (
      !(await list(p, '/audience-groups/' + group.id + '/members')).some(
        (item) => item.user_id === other.session.user.id,
      )
    )
      await call(
        p,
        '/audience-groups/' + group.id + '/members/' + other.session.user.id,
        'PUT',
        undefined,
        version('group', group),
      );
    let category = await node(p, 'category', 'access-categories', 'Демо · делюсь с другом');
    if (!category.group_ids.includes(group.id))
      await call(
        p,
        '/access-categories/' + category.id + '/grants',
        'PUT',
        { group_ids: [group.id] },
        version('category', category),
      );
    const tag = await node(p, 'tag', 'tags', i ? 'демо_прогулки' : 'демо_путешествия');
    const privateTag = await node(p, 'privateTag', 'tags', i ? 'демо_личное_ани' : 'демо_личное');
    const album = await node(
      p,
      'album',
      'collections',
      i ? 'Демо · Ташкент и Москва' : 'Демо · Корея с друзьями',
    );
    await node(p, 'privateAlbum', 'collections', 'Демо · личный дневник');
    const privateCategory = (await list(p, '/access-categories')).find(
      (item) => item.is_private_system,
    );
    const entries = i
      ? [
          [
            'sharedPhoto',
            'Демо · вечер в Ташкенте',
            69.2401,
            41.2995,
            'Ташкент',
            true,
            'planet.png',
          ],
          [
            'sharedVideo',
            'Демо · прогулка по Москве',
            37.6173,
            55.7558,
            'Москва',
            true,
            'clip.mp4',
          ],
          [
            'privateMemory',
            'Демо · личная заметка Ани',
            126.978,
            37.5665,
            'Сеул',
            false,
            'tone.wav',
          ],
        ]
      : [
          [
            'sharedPhoto',
            'Демо · день в Сеуле',
            126.978,
            37.5665,
            'Сеул',
            true,
            'seoul-synthetic.jpg',
          ],
          [
            'sharedVideo',
            'Демо · набережная Инчхона',
            126.7052,
            37.4563,
            'Инчхон',
            true,
            'clip.mp4',
          ],
          [
            'privateMemory',
            'Демо · только для меня',
            37.6173,
            55.7558,
            'Москва',
            false,
            'notes.txt',
          ],
        ];
    for (const [key, title, lon, lat, city, shared, file] of entries) {
      if (!p.resources[key]) {
        const record = await call(
          p,
          '/memories',
          'POST',
          {
            title,
            body_markdown: shared
              ? 'Это демонстрационное воспоминание для проверки доступа друзей. Все приложенные материалы синтетические.\n\nЗдесь можно попробовать фото, видео и фильтры.'
              : 'Это закрытая демонстрационная запись. Друг не должен видеть её на карте, в списке или внутри альбома.',
            location: { lon, lat, source: 'MANUAL', place_label: city },
            category_id: shared ? category.id : privateCategory.id,
            tag_ids: [shared ? tag.id : privateTag.id],
          },
          undefined,
          'social-demo:' + p.credentials.handle + ':' + key,
        );
        p.resources[key] = record.id;
        await persist();
      }
      let record = await call(p, '/memories/' + p.resources[key]);
      // A shared album deliberately also contains a private entry: its presence
      // must not leak to the friend through the album or the filter facets.
      if (!(record.collection_ids ?? []).includes(album.id)) {
        const currentAlbum = await call(p, '/collections/' + album.id);
        await call(
          p,
          '/collections/' + album.id + '/memories/' + record.id,
          'PUT',
          undefined,
          version('collection', currentAlbum),
        );
      }
      if (!shared) {
        const diary = await call(p, '/collections/' + p.resources.privateAlbum);
        if (!(record.collection_ids ?? []).includes(diary.id))
          await call(
            p,
            '/collections/' + diary.id + '/memories/' + record.id,
            'PUT',
            undefined,
            version('collection', diary),
          );
      }
      record = await call(p, '/memories/' + record.id);
      if (record.state === 'DRAFT')
        await call(p, '/memories/' + record.id + '/publish', 'POST', {}, version('memory', record));
      await openMemory(p.page, title);
      const media = { items: (await call(p, '/memories/' + record.id)).media };
      if (!media.items.some((item) => item.display_name === file))
        await p.page
          .locator('input[type="file"]')
          .first()
          .setInputFiles('web/tests/fixtures/' + file);
      await expect
        .poll(
          async () => {
            const assets = { items: (await call(p, '/memories/' + record.id)).media };
            return assets.items.some(
              (item) => item.display_name === file && item.state === 'READY',
            );
          },
          { timeout: 120000 },
        )
        .toBe(true);
      await p.page.getByRole('button', { name: 'Закрыть воспоминание', exact: true }).click();
    }
    // Private draft exercises the second library tab without publishing content.
    if (!p.resources.draft) {
      const record = await call(
        p,
        '/memories',
        'POST',
        {
          title: 'Демо · планы на следующую поездку',
          body_markdown: 'Этот черновик виден только владельцу.',
          category_id: privateCategory.id,
        },
        undefined,
        'social-demo:' + p.credentials.handle + ':draft',
      );
      p.resources.draft = record.id;
      await persist();
    }
    report.checks.push(
      `Account ${i + 1}: 2 shared + 1 private published, 1 draft, 2 tags, 2 albums, isolated group/category, 3 processed files`,
    );
  }
  for (let i = 0; i < 2; i++) {
    const viewer = people[i],
      owner = people[1 - i];
    for (const key of ['privateMemory', 'draft']) {
      const denied = await viewer.context.request.get(
        origin + '/api/v1/memories/' + owner.resources[key],
      );
      assert.equal(denied.status(), 404, 'private memory leak');
    }
    const ownPrivateAsset = (await call(owner, '/memories/' + owner.resources.privateMemory))
      .media[0];
    assert.equal(
      (
        await viewer.context.request.get(
          origin + '/api/v1/media/' + ownPrivateAsset.id + '/original',
        )
      ).status(),
      404,
      'private media leak',
    );
    const shared = await call(viewer, '/memories/' + owner.resources.sharedPhoto);
    const mutation = await viewer.context.request.patch(origin + '/api/v1/memories/' + shared.id, {
      data: { title: 'MUST NOT CHANGE' },
      headers: {
        Origin: origin,
        'X-CSRF-Token': viewer.session.csrf_token,
        'Idempotency-Key': randomUUID(),
        'If-Match': version('memory', shared),
      },
    });
    assert.ok([403, 404].includes(mutation.status()), 'friend could edit owner content');
    const visibleAlbum = await list(viewer, '/memories?collection_id=' + owner.resources.album);
    assert.deepEqual(
      new Set(visibleAlbum.map((item) => item.id)),
      new Set([owner.resources.sharedPhoto, owner.resources.sharedVideo]),
    );
    const facets = await call(viewer, '/memory-filters?limit=100');
    assert.ok(
      !facets.tags.some((item) => item.id === owner.resources.privateTag),
      'private tag leaked',
    );
    assert.ok(
      !facets.collections.some((item) => item.id === owner.resources.privateAlbum),
      'private album leaked',
    );
    report.checks.push(
      `Account ${i + 1}: other account private memory/draft/media denied; mutation denied; mixed album exposes 2 shared records only; private facets hidden`,
    );
  }
  const sizes = [
    [320, 740],
    [360, 800],
    [390, 844],
    [430, 932],
    [600, 960],
    [768, 1024],
    [844, 390],
    [1024, 768],
    [1440, 1000],
    [1920, 1080],
  ];
  for (let i = 0; i < 2; i++)
    for (const [width, height] of sizes) {
      const owner = people[1 - i],
        ctx = await context({ width, height }),
        viewer = { ...people[i], context: ctx };
      viewer.session = await call(viewer, '/auth/login', 'POST', {
        email: viewer.credentials.email,
        password: viewer.credentials.password,
      });
      const page = await ctx.newPage();
      activePage = page;
      page.on('pageerror', (error) => report.errors.push(error.message));
      await page.goto(origin);
      await settings(page, 'friends');
      const row = page.locator('.friend-row').filter({ hasText: owner.credentials.handle });
      await expect(row).toBeVisible();
      await screen(page, `${i + 1}-friends-${width}`);
      await row.getByRole('button', { name: 'Воспоминания друга', exact: true }).click();
      await expect(page.locator('.library-panel .viewing-friend')).toContainText(
        owner.session.user.display_name,
      );
      await expect(page.locator('.memory-list-open')).toHaveCount(2);
      await screen(page, `${i + 1}-shared-library-${width}`);
      const photo = await call(viewer, '/memories/' + owner.resources.sharedPhoto);
      await page.locator('.memory-list-open').filter({ hasText: photo.title }).click();
      await expect(page.locator('.memory-content > h2')).toHaveText(photo.title);
      await expect(page.getByRole('button', { name: 'Редактировать', exact: true })).toHaveCount(0);
      await expect(page.locator('.photo-open')).toBeVisible();
      await page.locator('.photo-open').click();
      await screen(page, `${i + 1}-friend-photo-${width}`);
      await page.getByRole('button', { name: 'Закрыть фотографию' }).click();
      await page.getByRole('button', { name: 'Закрыть воспоминание', exact: true }).click();
      await library(page);
      const video = await call(viewer, '/memories/' + owner.resources.sharedVideo);
      await page.locator('.memory-list-open').filter({ hasText: video.title }).click();
      await expect(page.locator('video[src]')).toBeVisible();
      await page.locator('video').evaluate(async (node) => {
        node.muted = true;
        await node.play();
      });
      await expect
        .poll(() => page.locator('video').evaluate((node) => node.currentTime))
        .toBeGreaterThan(0.15);
      await page.locator('video').evaluate((node) => node.pause());
      await screen(page, `${i + 1}-friend-video-${width}`);
      await page.locator('.memory-content button.location-card').click();
      if (await page.locator('.memory-panel').isVisible())
        await page.getByRole('button', { name: 'Закрыть воспоминание', exact: true }).click();
      await screen(page, `${i + 1}-friend-map-${width}`);
      await library(page);
      await page
        .locator('.library-panel .audience-options')
        .getByRole('button', { name: 'Все', exact: true })
        .click();
      const filters = page.locator('.advanced-filters');
      if (!(await filters.evaluate((node) => node.open))) await filters.locator('summary').click();
      await page
        .getByRole('combobox', { name: 'Альбом', exact: true })
        .selectOption(owner.resources.album);
      await expect(page.locator('.memory-list-open')).toHaveCount(2);
      await screen(page, `${i + 1}-friend-album-${width}`);
      await page
        .locator('.library-tabs')
        .getByRole('button', { name: 'Черновики', exact: true })
        .click();
      await expect(
        page.locator('.memory-list-open').filter({ hasText: 'Демо · планы на следующую поездку' }),
      ).toBeVisible();
      await expect(page.locator('.active-library-filters')).toHaveCount(0);
      await page
        .locator('.library-tabs')
        .getByRole('button', { name: 'Все записи', exact: true })
        .click();
      await settings(page, 'collections');
      const ownAlbum = await call(viewer, '/collections/' + viewer.resources.album);
      await page
        .locator('.organization-list')
        .getByRole('button', { name: ownAlbum.name, exact: true })
        .click();
      await page.getByRole('button', { name: 'Открыть воспоминания', exact: true }).click();
      await expect(page.locator('.active-library-filters')).toContainText(ownAlbum.name);
      await expect(page.locator('.memory-list-open')).toHaveCount(3);
      await screen(page, `${i + 1}-own-album-${width}`);
      await ctx.close();
    }
  const after = await list(a, '/memories?owner=me');
  for (const original of untouched)
    assert.equal(
      after.find((item) => item.id === original.id)?.version,
      original.version,
      'pre-existing owner memory changed',
    );
  assert.deepEqual(report.errors, []);
  report.checks.push(
    'Existing first-account memories retained unchanged; 20 browser contexts tested mutual viewing, map, lightbox, video playback, mixed albums, filter reset and direct navigation',
  );
  report.completed = true;
} catch (error) {
  report.failure = error.stack;
  console.error(error);
  process.exitCode = 1;
  if (activePage && !activePage.isClosed()) {
    await activePage.screenshot({ path: folder + '/failure.png' });
    console.error(await activePage.locator('.library-panel').ariaSnapshot());
  }
} finally {
  report.finished = new Date().toISOString();
  await writeFile(folder + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
  await browser.close();
  console.log(
    JSON.stringify({
      completed: report.completed,
      scenes: report.scenes.length,
      checks: report.checks,
      credentials: manifestPath,
    }),
  );
}

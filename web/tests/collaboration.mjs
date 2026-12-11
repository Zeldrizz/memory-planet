import assert from 'node:assert/strict';
import { expect } from '@playwright/test';
import AxeBuilder from '@axe-core/playwright';
import { localApplication } from './localApplication.mjs';

const app = await localApplication();
const report = { passed: false, checks: [] };
const version = (kind, item) => ({ kind, id: item.id, version: item.version });
const navigation = (page) => page.getByRole('navigation', { name: 'Основная навигация' });

async function settings(page, name) {
  await page.locator('.profile-button').click();
  const section = page.locator(`[data-settings-section="${name}"]`);
  if (!(await section.isVisible())) await page.locator('[data-settings-back]').click();
  await section.click();
}
async function closeSettings(page) {
  if (await page.locator('.settings-detail-open').count())
    await page.locator('[data-settings-back]').click();
  await page.locator('[data-settings-back]').click();
}
async function friendsAlbum(page, ownerName, albumID) {
  await navigation(page).getByRole('button', { name: 'Список', exact: true }).click();
  const panel = page.locator('.library-panel');
  await panel.getByRole('button', { name: 'Друзья', exact: true }).click();
  await panel.getByRole('button', { name: /Выбрать друга|Другой друг/ }).click();
  await page.locator('.friend-choice').filter({ hasText: ownerName }).click();
  await panel.getByRole('combobox', { name: 'Альбом', exact: true }).selectOption(albumID);
}
async function openMemory(page, title) {
  await page.locator('.memory-list-open').filter({ hasText: title }).click();
  await expect(page.locator('.memory-panel')).toBeVisible();
}
async function closeMemory(page) {
  await page.getByRole('button', { name: 'Закрыть воспоминание', exact: true }).click();
}

try {
  const owner = await app.register('Создатель альбома');
  const friend = await app.register('Редактор');
  const viewer = await app.register('Читатель');
  const stranger = await app.register('Друг без доступа');
  for (const person of [friend, viewer, stranger]) {
    const invitation = await app.call(owner, '/friend-requests', 'POST', {
      target_handle: person.handle,
    });
    await app.call(
      person,
      `/friend-requests/${invitation.id}/accept`,
      'POST',
      undefined,
      version('friendship', invitation),
    );
  }

  await settings(owner.page, 'collections');
  await owner.page.getByLabel('Название', { exact: true }).fill('Наши поездки');
  await owner.page.getByRole('radio', { name: 'Выбранные друзья', exact: true }).check();
  await owner.page.getByLabel('Доступ для Редактор', { exact: true }).check();
  await owner.page.getByLabel('Права для Редактор', { exact: true }).selectOption('editor');
  await owner.page.getByLabel('Доступ для Читатель', { exact: true }).check();
  await owner.page.getByRole('button', { name: 'Создать', exact: true }).click();
  await expect(
    owner.page.getByRole('button', { name: 'Сохранить изменения', exact: true }),
  ).toBeVisible();
  let album = (await app.call(owner, '/collections')).items.find(
    (item) => item.name === 'Наши поездки',
  );
  assert.deepEqual(album.members.map((member) => member.role).sort(), ['editor', 'viewer']);
  const accessAudit = await new AxeBuilder({ page: owner.page })
    .include('.album-sharing-field')
    .analyze();
  assert.deepEqual(accessAudit.violations, [], 'Album permissions accessibility');
  await app.snapshot(owner.page, '01-per-friend-permissions-desktop');
  await owner.page.setViewportSize({ width: 390, height: 844 });
  await app.snapshot(owner.page, '02-per-friend-permissions-mobile');
  await owner.page
    .getByRole('radio', { name: 'Выбранные друзья', exact: true })
    .scrollIntoViewIfNeeded();
  await app.snapshot(owner.page, '02a-access-controls-mobile');
  const roleSelect = owner.page.getByLabel('Права для Редактор', { exact: true });
  await roleSelect.scrollIntoViewIfNeeded();
  await app.snapshot(owner.page, '02b-member-roles-mobile');
  await owner.page.setViewportSize({ width: 320, height: 740 });
  await app.snapshot(owner.page, '02c-member-roles-small-phone');
  await owner.page.setViewportSize({ width: 1440, height: 1000 });
  await closeSettings(owner.page);

  let original = await app.call(owner, '/memories', 'POST', {
    title: 'Запись создателя',
    collection_ids: [album.id],
    body_markdown: 'Первоначальный текст.',
    location: { lon: 10, lat: 20, source: 'MANUAL' },
  });
  await app.call(
    owner,
    `/memories/${original.id}/publish`,
    'POST',
    undefined,
    version('memory', original),
  );
  const ownIDs = async (person, scope = 'me') =>
    (await app.call(person, '/memories?owner=' + scope)).items.map((item) => item.id);
  const mapIDs = async (person, scope = 'all', collection = '') =>
    (
      await app.call(
        person,
        '/map/memories?owner=' +
          scope +
          '&west=-180&east=180&south=-85&north=85&zoom=22&viewport_id=album-access' +
          (collection ? '&collection=' + collection : ''),
      )
    ).items.map((item) => item.id);
  assert.ok((await mapIDs(friend)).includes(original.id));
  assert.ok(!(await mapIDs(viewer)).includes(original.id));
  assert.ok((await ownIDs(friend)).includes(original.id));
  assert.ok(!(await ownIDs(viewer)).includes(original.id));
  assert.ok(!(await ownIDs(viewer, 'all')).includes(original.id));
  assert.ok(
    (
      await app.call(viewer, '/memories?owner=friends&author_id=' + owner.session.user.id)
    ).items.some((item) => item.id === original.id),
  );
  assert.equal(
    (await stranger.context.request.get(app.origin + '/api/v1/memories/' + original.id)).status(),
    404,
  );
  report.checks.push(
    'Only selected friends can read the album; viewers use Friends and editors also see its memories in their personal feed.',
  );

  // Create through the normal browser editor inside the shared album context.
  await friend.page.reload();
  await friendsAlbum(friend.page, 'Создатель альбома', album.id);
  await friend.page
    .locator('.library-panel')
    .getByRole('button', { name: 'Добавить в альбом', exact: true })
    .click();
  const canvas = friend.page.locator('.maplibregl-canvas');
  await canvas.waitFor({ state: 'visible', timeout: 60000 });
  const box = await canvas.boundingBox();
  await canvas.click({ position: { x: box.width / 2, y: box.height / 2 } });
  await friend.page.getByRole('button', { name: 'Да, здесь', exact: true }).click();
  await friend.page.getByLabel('Название', { exact: true }).fill('Добавлено редактором');
  await friend.page.getByRole('button', { name: 'Сохранить на карте', exact: true }).click();
  await expect(friend.page.locator('.memory-panel h2')).toHaveText('Добавлено редактором');
  let contribution = (await app.call(owner, '/memories?owner=me')).items.find(
    (item) => item.title === 'Добавлено редактором',
  );
  assert.ok(contribution);
  assert.equal(contribution.owner_id, owner.session.user.id);
  assert.equal(contribution.created_by, friend.session.user.id);
  assert.equal(contribution.creator_name, 'Редактор');
  await expect(friend.page.locator('.memory-byline')).toContainText('Автор: Редактор');
  assert.ok((await ownIDs(friend)).includes(contribution.id));
  report.checks.push(
    'A memory created through the editor UI belongs to the album creator and is visible in both personal libraries.',
  );

  const beforeOwner = await app.call(owner, '/me/storage');
  const beforeFriend = await app.call(friend, '/me/storage');
  const jpeg = await friend.page.evaluate(() => {
    const canvas = document.createElement('canvas');
    canvas.width = 300;
    canvas.height = 200;
    const paint = canvas.getContext('2d');
    paint.fillStyle = '#71aa91';
    paint.fillRect(0, 0, 300, 200);
    return canvas.toDataURL('image/jpeg').split(',')[1];
  });
  await friend.page.getByLabel('Файлы воспоминания', { exact: true }).setInputFiles({
    name: 'shared-photo.jpg',
    mimeType: 'image/jpeg',
    buffer: Buffer.from(jpeg, 'base64'),
  });
  await expect(friend.page.locator('.photo-open img')).toBeVisible({ timeout: 90000 });
  const afterOwner = await app.call(owner, '/me/storage');
  const afterFriend = await app.call(friend, '/me/storage');
  report.storage = { beforeOwner, afterOwner, beforeFriend, afterFriend };
  assert.ok(
    afterOwner.committed_bytes > beforeOwner.committed_bytes,
    'album creator storage did not increase',
  );
  assert.equal(
    afterFriend.committed_bytes,
    beforeFriend.committed_bytes,
    'editor storage was charged',
  );
  await friend.page.locator('.memory-details summary').click();
  const activity = friend.page.getByRole('region', { name: 'История изменений' });
  await expect(activity).toContainText('Начата загрузка материала');
  const added = activity.locator('li').filter({ hasText: 'Начата загрузка материала' });
  await expect(added.locator('strong')).toHaveText('Редактор');
  const attribution = friend.page.locator('.memory-attribution');
  await expect(attribution.locator('div').filter({ hasText: 'Владелец' })).toContainText(
    'Создатель альбома',
  );
  await app.snapshot(friend.page, '03-collaborator-upload');
  await friend.page.setViewportSize({ width: 390, height: 844 });
  await friend.page.locator('.memory-details').scrollIntoViewIfNeeded();
  await app.snapshot(friend.page, '04-authorship-history-mobile');
  const historyA11y = await new AxeBuilder({ page: friend.page })
    .include('.memory-details')
    .analyze();
  assert.deepEqual(historyA11y.violations, []);
  await friend.page.setViewportSize({ width: 1440, height: 1000 });
  await closeMemory(friend.page);

  await friend.page.reload();
  await friendsAlbum(friend.page, 'Создатель альбома', album.id);
  await openMemory(friend.page, 'Запись создателя');
  await friend.page.getByRole('button', { name: 'Редактировать', exact: true }).click();
  await friend.page
    .getByLabel('Описание · необязательно', { exact: true })
    .fill('Текст, который дополнил редактор.');
  await friend.page.getByRole('button', { name: 'Сохранить изменения', exact: true }).click();
  await expect(friend.page.locator('.memory-text')).toHaveText('Текст, который дополнил редактор.');
  const edited = await app.call(owner, '/memories/' + original.id);
  assert.equal(edited.owner_id, owner.session.user.id);
  assert.equal(edited.created_by, owner.session.user.id);
  await friend.page.locator('.memory-details summary').click();
  const edits = friend.page.getByRole('region', { name: 'История изменений' });
  const edit = edits.locator('li').filter({ hasText: 'Изменено воспоминание' });
  await expect(edit.locator('strong')).toHaveText('Редактор');
  await expect(edit).toContainText('Описание');
  await expect(friend.page.locator('.memory-byline')).toContainText('Создатель альбома');
  await app.snapshot(friend.page, '05-edited-memory-history');
  await closeMemory(friend.page);
  report.checks.push(
    'Real image processing succeeds through the editor UI. Only the original owner is charged; existing memories are editable without changing ownership.',
  );

  await settings(owner.page, 'collections');
  await owner.page
    .locator('.organization-list')
    .getByRole('button', { name: 'Наши поездки', exact: true })
    .click();
  await owner.page.getByLabel('Права для Редактор', { exact: true }).selectOption('viewer');
  await owner.page.getByRole('button', { name: 'Сохранить изменения', exact: true }).click();
  await expect
    .poll(async () => (await app.call(friend, '/memories/' + contribution.id)).can_edit)
    .toBe(false);
  assert.ok(!(await ownIDs(friend)).includes(contribution.id));
  assert.ok(!(await mapIDs(friend)).includes(contribution.id));
  assert.ok(
    (
      await app.call(friend, '/memories?owner=friends&author_id=' + owner.session.user.id)
    ).items.some((item) => item.id === contribution.id),
  );
  const headers = {
    Origin: app.origin,
    'X-CSRF-Token': friend.session.csrf_token,
    'Idempotency-Key': crypto.randomUUID(),
  };
  const denied = await friend.context.request.post(
    app.origin + `/api/v1/memories/${contribution.id}/uploads`,
    {
      headers,
      data: {
        filename: 'denied.jpg',
        expected_bytes: 100,
        declared_mime: 'image/jpeg',
        expected_sha256: 'a'.repeat(64),
      },
    },
  );
  assert.equal(denied.status(), 404);
  await owner.page.getByLabel('Доступ для Редактор', { exact: true }).uncheck();
  await owner.page.getByRole('button', { name: 'Сохранить изменения', exact: true }).click();
  await expect
    .poll(async () =>
      (
        await friend.context.request.get(app.origin + '/api/v1/memories/' + contribution.id)
      ).status(),
    )
    .toBe(404);
  assert.equal((await app.call(owner, '/memories/' + contribution.id)).media.length, 1);
  assert.equal(
    (
      await friend.context.request.get(
        app.origin + '/api/v1/memories/' + contribution.id + '/activity',
      )
    ).status(),
    404,
  );
  report.checks.push(
    'Downgrade removes personal-feed and write access but keeps Friends viewing. Full revocation hides even the editor-created memory while preserving the owner’s files.',
  );

  for (const person of app.people) await person.contract();
  assert.deepEqual(app.errors, []);
  report.passed = true;
} finally {
  if (!report.passed)
    for (let index = 0; index < app.people.length; index++)
      await app.snapshot(app.people[index].page, 'failure-' + index).catch(() => {});
  await app.saveReport(report);
  await app.close();
}
console.log(JSON.stringify({ passed: report.passed, checks: report.checks }));

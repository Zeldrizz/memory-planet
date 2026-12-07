// Real local HTTP/data and a synthetic camera. No personal/demo data are modified.
import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { chromium, expect } from '@playwright/test';
const origin = 'http://localhost:8088',
  folder = 'reports/video-playback';
const handle = 'video_' + Date.now(),
  email = handle + '@example.test',
  password = 'Synthetic-UX-review-2026!';
const browser = await chromium.launch({
  executablePath: '/usr/bin/google-chrome',
  args: [
    '--no-sandbox',
    '--enable-unsafe-swiftshader',
    '--use-fake-device-for-media-stream',
    '--use-fake-ui-for-media-stream',
  ],
});
const context = await browser.newContext({
  viewport: { width: 390, height: 844 },
  hasTouch: true,
  isMobile: true,
  permissions: ['camera', 'microphone'],
  reducedMotion: 'reduce',
});
context.setDefaultTimeout(20000);
// Instrument only fake streams, to assert hardware lifetime without real camera access.
await context.addInitScript(() => {
  window.__streams = [];
  window.__cspViolations = [];
  document.addEventListener('securitypolicyviolation', (event) =>
    window.__cspViolations.push({
      directive: event.effectiveDirective,
      source: event.sourceFile,
      blocked: event.blockedURI,
    }),
  );
  const original = navigator.mediaDevices?.getUserMedia.bind(navigator.mediaDevices);
  if (original)
    navigator.mediaDevices.getUserMedia = async (options) => {
      const stream = await original(options);
      window.__streams.push(stream);
      return stream;
    };
});
const page = await context.newPage(),
  report = {
    started: new Date().toISOString(),
    scenes: [],
    checks: [],
    errors: [],
    console: [],
    cleanup: false,
  };
page.on('pageerror', (error) => report.errors.push(error.message));
page.on('console', (msg) => {
  if (['warning', 'error'].includes(msg.type())) report.console.push(msg.text());
});
const nav = () => page.getByRole('navigation', { name: 'Основная навигация' });
let session;
const request = async (path, body, extra = {}) => {
  const response = await context.request.post(origin + '/api/v1' + path, {
    data: body,
    headers: {
      Origin: origin,
      'Idempotency-Key': crypto.randomUUID(),
      ...(session ? { 'X-CSRF-Token': session.csrf_token } : {}),
      ...extra,
    },
  });
  assert.ok(response.ok(), path + ': ' + response.status() + ' ' + (await response.text()));
  return response.status() === 204 ? null : response.json();
};
async function ready() {
  await expect(page.getByRole('button', { name: 'Перейти к моему местоположению' })).toBeEnabled({
    timeout: 60000,
  });
}
async function noTracks() {
  await expect
    .poll(() =>
      page.evaluate(
        () =>
          window.__streams
            .flatMap((stream) => stream.getTracks())
            .filter((track) => track.readyState === 'live').length,
      ),
    )
    .toBe(0);
}
await mkdir(folder, { recursive: true });
try {
  await page.goto(origin);
  await request('/auth/register', {
    handle,
    email,
    password,
    display_name: 'Летние истории',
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
  await request('/auth/verify-email', { token, password });
  session = await request('/auth/login', { email, password });
  await page.reload();
  await ready();
  const memory = await request('/memories', {
    title: 'Synthetic video playback',
    body_markdown: '',
    tag_ids: [],
    collection_ids: [],
    location: { lat: 37.5665, lon: 126.978, source: 'MANUAL' },
    capture_time: null,
  });
  await request('/memories/' + memory.id + '/publish', undefined, {
    'If-Match': `"memory:${memory.id}:${memory.version}"`,
  });
  await page.reload();
  await ready();
  await nav()
    .getByRole('button', { name: /Список|Истории|Воспоминания/, exact: true })
    .click();
  await page.locator('.memory-list-open').filter({ hasText: 'Synthetic video playback' }).click();
  await page.getByRole('button', { name: 'Записать видео', exact: true }).click();
  await expect(page.getByRole('button', { name: 'Начать запись', exact: true })).toBeEnabled();
  await page.evaluate(() => {
    window.__liveVideo = document.querySelector('.camera-preview video');
  });
  await page.getByRole('button', { name: 'Начать запись', exact: true }).click();
  await expect(page.locator('.camera-duration')).toContainText('4 /', { timeout: 7000 });
  await page.getByRole('button', { name: 'Остановить запись', exact: true }).click();
  await expect(
    page.getByRole('button', { name: 'Добавить в воспоминание', exact: true }),
  ).toBeVisible();
  await noTracks();
  const recorded = page.locator('.camera-preview video');
  report.previewBeforePlay = await recorded.evaluate((video) => ({
    reusedLiveElement: video === window.__liveVideo,
    hasStream: !!video.srcObject,
    src: video.src,
    currentSrc: video.currentSrc,
    duration: video.duration,
    readyState: video.readyState,
  }));
  const playResult = await recorded.evaluate(async (video) => {
    try {
      await Promise.race([
        video.play(),
        new Promise((_, reject) => setTimeout(() => reject(new Error('play timed out')), 5000)),
      ]);
      return 'playing';
    } catch (error) {
      return error.name + ': ' + error.message;
    }
  });
  report.previewPlayResult = playResult;
  await page.screenshot({ path: folder + '/recorded-preview.png' });
  if (process.env.MP_PLAYBACK_REPRO_ONLY === '1') {
    report.checks.push('pre-fix source/lifecycle reproduction');
  } else {
    assert.equal(
      report.previewBeforePlay.hasStream,
      false,
      'recorded video retains camera srcObject',
    );
    assert.equal(
      report.previewBeforePlay.reusedLiveElement,
      false,
      'camera and recorded player must not share a DOM node',
    );
    assert.equal(playResult, 'playing');
    await expect.poll(() => recorded.evaluate((video) => video.currentTime)).toBeGreaterThan(0.3);
    await recorded.evaluate((video) => video.pause());
    report.previewAfterPlay = await recorded.evaluate((video) => ({
      currentTime: video.currentTime,
      readyState: video.readyState,
      error: video.error?.message,
    }));
    await page.getByRole('button', { name: 'Добавить в воспоминание', exact: true }).click();
    await expect
      .poll(
        async () => {
          const saved = await (
            await context.request.get(origin + '/api/v1/memories/' + memory.id)
          ).json();
          return saved.media.find((asset) => asset.kind === 'VIDEO')?.state;
        },
        { timeout: 90000 },
      )
      .toBe('READY');
    const saved = page.locator('.media-video video');
    await expect(saved).toBeVisible();
    await saved.evaluate((video) => video.play());
    await expect.poll(() => saved.evaluate((video) => video.currentTime)).toBeGreaterThan(0.5);
    await saved.evaluate((video) => {
      video.pause();
      video.currentTime = 2;
    });
    await expect
      .poll(() =>
        saved.evaluate(
          (video) => !video.seeking && video.currentTime >= 1.9 && video.readyState >= 2,
        ),
      )
      .toBe(true);
    report.savedPlayback = await saved.evaluate((video) => ({
      currentTime: video.currentTime,
      duration: video.duration,
      readyState: video.readyState,
      error: video.error?.message,
    }));
    const source = new URL(await saved.getAttribute('src'), origin).href;
    const range = await context.request.get(source, { headers: { Range: 'bytes=0-1023' } });
    assert.equal(range.status(), 206);
    assert.equal((await range.body()).length, 1024);
    report.range = { status: range.status(), contentRange: range.headers()['content-range'] };
    await page.screenshot({ path: folder + '/saved-playback.png' });
    await page.getByRole('button', { name: 'Закрыть воспоминание', exact: true }).click();
    await nav().getByRole('button', { name: 'Список', exact: true }).click();
    await page.locator('.memory-list-open').filter({ hasText: 'Synthetic video playback' }).click();
    await expect(page.locator('.media-video video')).toBeVisible();
    await page.locator('.media-video video').evaluate((video) => video.play());
    await expect
      .poll(() => page.locator('.media-video video').evaluate((video) => video.currentTime))
      .toBeGreaterThan(0.3);
    await page.route(source, (route) => route.abort('failed'));
    await page.locator('.media-video video').evaluate((video) => video.load());
    await expect(page.locator('.media-playback-error')).toBeVisible();
    await page.screenshot({ path: folder + '/playback-network-error.png' });
    await page.unroute(source);
    await page.getByRole('button', { name: 'Загрузить снова', exact: true }).click();
    await expect(page.locator('.media-playback-error')).toHaveCount(0);
    await page.locator('.media-video video').evaluate((video) => video.play());
    await expect
      .poll(() => page.locator('.media-video video').evaluate((video) => video.currentTime))
      .toBeGreaterThan(0.3);
    report.checks.push(
      'camera preview plays and advances; saved H264 video plays, seeks, supports Range and reopens; network failure is visible and retries successfully',
    );
    report.cspViolations = await page.evaluate(() => window.__cspViolations);
    assert.deepEqual(report.cspViolations, []);
    assert.deepEqual(report.errors, []);
  }
} catch (failure) {
  report.failure = failure.message;
  await page.screenshot({ path: folder + '/failure.png' });
  console.error(failure.message, await page.locator('.form-error,.toast').allTextContents());
  process.exitCode = 1;
} finally {
  if (session) {
    try {
      const current = await (await context.request.get(origin + '/api/v1/auth/session')).json();
      await request(
        '/me/deletion',
        { current_password: password, confirmation: 'DELETE_ACCOUNT' },
        { 'If-Match': `"user:${current.user.id}:${current.user.version}"` },
      );
      report.cleanup = true;
    } catch (error) {
      report.cleanupError = error.message;
    }
  }
  await writeFile(folder + '/acceptance.json', JSON.stringify(report, null, 2) + '\n');
  await browser.close();
}
console.log(JSON.stringify(report, null, 2));

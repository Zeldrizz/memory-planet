// Browser checks complement, and do not replace, physical-device/screen-reader QA.
import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { chromium } from 'playwright';
import AxeBuilder from '@axe-core/playwright';

export async function auditAccessibility(page, scene) {
  const result = await new AxeBuilder({ page })
    .withTags(['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa'])
    .analyze();
  return {
    scene,
    url: page.url(),
    viewport: page.viewportSize(),
    timestamp: result.timestamp,
    engine: result.testEngine,
    violations: result.violations,
    incomplete: result.incomplete,
    passedRules: result.passes.length,
  };
}

if (
  process.argv[1]?.endsWith('/accessibility.mjs') ||
  process.argv[1] === 'web/tests/accessibility.mjs'
) {
  const browser = await chromium.launch({
    executablePath: process.env.CHROME_PATH ?? '/usr/bin/google-chrome',
    args: ['--no-sandbox', '--enable-unsafe-swiftshader'],
  });
  const context = await browser.newContext({
    viewport: { width: 1440, height: 1000 },
    reducedMotion: 'reduce',
  });
  const page = await context.newPage();
  const reports = [];
  try {
    await page.goto(process.env.E2E_ORIGIN ?? 'http://localhost:8088');
    const login = page.locator('.top-login');
    await login.waitFor();
    reports.push(await auditAccessibility(page, 'landing-desktop'));
    // Open by keyboard, cycle through the dialog, Escape returns to its trigger.
    await login.focus();
    await page.keyboard.press('Enter');
    const dialog = page.getByRole('dialog');
    await dialog.waitFor();
    for (let i = 0; i < 15; i++) {
      await page.keyboard.press('Tab');
      assert.ok(
        await dialog.evaluate((node) => node.contains(document.activeElement)),
        'Tab escaped dialog',
      );
    }
    await page.keyboard.press('Shift+Tab');
    assert.ok(await dialog.evaluate((node) => node.contains(document.activeElement)));
    reports.push(await auditAccessibility(page, 'login-desktop'));
    await page.getByRole('button', { name: 'Впервые здесь? Создать аккаунт' }).click();
    reports.push(await auditAccessibility(page, 'register-desktop'));
    await page.keyboard.press('Escape');
    await dialog.waitFor({ state: 'hidden' });
    assert.ok(
      await login.evaluate((node) => document.activeElement === node),
      'focus did not return to opener',
    );
    await page.setViewportSize({ width: 390, height: 844 });
    reports.push(await auditAccessibility(page, 'landing-mobile'));
    assert.ok(
      await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth),
      'horizontal document overflow',
    );
    await page
      .getByRole('navigation', { name: 'Основная навигация' })
      .getByRole('button', { name: 'Войти', exact: true })
      .click();
    reports.push(await auditAccessibility(page, 'login-mobile'));
    await mkdir('reports/browser', { recursive: true });
    await page.screenshot({ path: 'reports/browser/login-mobile.png', fullPage: true });
  } finally {
    await mkdir('reports/browser', { recursive: true });
    await writeFile('reports/browser/accessibility.json', JSON.stringify(reports, null, 2) + '\n');
    await browser.close();
  }
  const violations = reports.flatMap((report) =>
    report.violations.map((rule) => ({
      scene: report.scene,
      id: rule.id,
      targets: rule.nodes.map((node) => node.target),
    })),
  );
  assert.deepEqual(violations, [], JSON.stringify(violations, null, 2));
  console.log(
    'Accessibility: 5 scenes, keyboard focus/restore, narrow viewport and reduced-motion environment passed.',
  );
}

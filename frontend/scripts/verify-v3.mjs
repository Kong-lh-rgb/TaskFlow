import { chromium } from 'playwright-core';

const CHROME = '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';
const BASE = 'http://127.0.0.1:5173';
const OUT = '../bench-results/frontend';
const email = `v3-e2e-${Date.now()}@example.com`;
const password = 'correct-horse-123';
const question =
  'How are large language models being evaluated for systematic reviews of clinical evidence?';

const browser = await chromium.launch({ executablePath: CHROME, headless: true });
const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
const page = await context.newPage();
const consoleErrors = [];
page.on('console', (msg) => {
  if (msg.type() === 'error') consoleErrors.push(msg.text());
});
page.on('pageerror', (error) => consoleErrors.push(String(error)));

const result = {
  email,
  registered: false,
  dashboardLoaded: false,
  sidebarEmail: '',
  taskId: null,
  finalStatus: '',
  reportTitle: '',
  reportChars: 0,
  hasExecutionId: false,
  hasNode: false,
  redirectedToLoginWhenSignedOut: false,
  loggedInAgain: false,
  consoleErrors: [],
};

try {
  // 1. Unauthenticated visit must land on the login page.
  await page.goto(BASE, { waitUntil: 'networkidle' });
  await page.waitForURL(/\/login$/, { timeout: 15000 });
  await page.locator('.auth-card').waitFor({ timeout: 10000 });
  await page.screenshot({ path: `${OUT}/v3-login.png` });

  // 2. Register through the UI.
  await page.getByRole('link', { name: 'Create an account' }).click();
  await page.waitForURL(/\/register$/);
  // Wait for the register form itself: the URL changes one render earlier.
  const newPasswords = page.locator('input[autocomplete="new-password"]');
  await newPasswords.nth(1).waitFor({ state: 'visible', timeout: 15000 });
  await page.locator('input[autocomplete="email"]').fill(email);
  await newPasswords.nth(0).fill(password);
  await newPasswords.nth(1).fill(password);
  await page.screenshot({ path: `${OUT}/v3-register.png` });
  await page.waitForFunction(() =>
    [...document.querySelectorAll('button')].some(
      (button) => button.textContent?.includes('Create account') && !button.disabled,
    ),
  );
  await page.getByRole('button', { name: 'Create account' }).click();

  await page.locator('.page-head h1').waitFor({ timeout: 20000 });
  result.registered = true;
  result.dashboardLoaded = true;
  result.sidebarEmail = (await page.locator('.sidebar__user-text strong').innerText()).trim();
  await page.screenshot({ path: `${OUT}/v3-dashboard.png` });

  // 3. Create a real research task from the drawer.
  await page.getByRole('button', { name: /New research/ }).first().click();
  await page.getByRole('dialog').waitFor();
  await page.locator('.field textarea').fill(question);
  await page.getByRole('button', { name: 'Start research' }).click();

  await page.waitForURL(/\/tasks\/\d+$/, { timeout: 20000 });
  result.taskId = Number(page.url().match(/\/tasks\/(\d+)$/)?.[1]);
  await page.locator('.detail-head h1').waitFor({ timeout: 20000 });

  const deadline = Date.now() + 300000;
  while (Date.now() < deadline) {
    result.finalStatus = (
      await page.locator('.detail-head .status').first().innerText()
    ).trim();
    if (result.finalStatus === 'Completed' || result.finalStatus === 'Failed') break;
    await page.waitForTimeout(3000);
  }

  if (result.finalStatus === 'Completed') {
    await page.locator('.report-body').waitFor({ timeout: 30000 });
    result.reportTitle = (
      await page.locator('.report-body h1').first().innerText()
    ).trim();
    result.reportChars = (await page.locator('.report-body').innerText()).length;
  }
  const rail = await page.locator('.detail-rail').innerText();
  result.hasExecutionId = /dr-[0-9a-f]{32}/.test(rail);
  result.hasNode = rail.includes('node-1');
  await page.screenshot({ path: `${OUT}/v3-detail.png` });

  // 4. Sign out, then a protected URL must bounce to login.
  await page.getByRole('button', { name: 'Sign out' }).click();
  await page.waitForURL(/\/login$/, { timeout: 15000 });
  const taskURL = `${BASE}/tasks/${result.taskId}`;
  await page.goto(taskURL, { waitUntil: 'networkidle' });
  await page.waitForURL(/\/login$/, { timeout: 15000 });
  result.redirectedToLoginWhenSignedOut = true;

  // 5. Log back in with the same account.
  await page
    .locator('input[autocomplete="current-password"]')
    .waitFor({ state: 'visible', timeout: 15000 });
  await page.locator('input[autocomplete="email"]').fill(email);
  await page.locator('input[autocomplete="current-password"]').fill(password);
  await page.waitForFunction(() =>
    [...document.querySelectorAll('button')].some(
      (button) => button.textContent?.includes('Sign in') && !button.disabled,
    ),
  );
  await page.getByRole('button', { name: 'Sign in' }).click();
  await page.waitForURL((url) => !url.pathname.endsWith('/login'), {
    timeout: 20000,
  });
  await page.locator('.detail-head h1, .page-head h1').first().waitFor({
    timeout: 20000,
  });
  result.loggedInAgain = true;

  await page.screenshot({ path: `${OUT}/v3-signed-in.png` });
} finally {
  await browser.close();
  // The unauthenticated /auth/me probe is a 401 by design; browsers log it
  // as a failed resource. Keep any other console error.
  result.consoleErrors = consoleErrors.filter(
    (message) => !message.includes('401 (Unauthorized)'),
  );
  console.log(JSON.stringify(result, null, 2));
}

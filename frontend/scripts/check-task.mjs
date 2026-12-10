import { chromium } from 'playwright-core';

const CHROME = '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';
const BASE = 'http://127.0.0.1:5173';
const taskId = Number(process.argv[2]);
if (!Number.isInteger(taskId) || taskId <= 0) {
  throw new Error('usage: node scripts/check-task.mjs <task-id>');
}

const browser = await chromium.launch({ executablePath: CHROME, headless: true });
const page = await (await browser.newContext({ viewport: { width: 1440, height: 1000 } })).newPage();
const consoleErrors = [];
page.on('console', (msg) => {
  if (msg.type() === 'error') consoleErrors.push(msg.text());
});
page.on('pageerror', (error) => consoleErrors.push(String(error)));

try {
  await page.goto(`${BASE}/tasks/${taskId}`, { waitUntil: 'networkidle' });
  await page.locator('.detail-head h1').waitFor({ timeout: 20000 });
  const status = (await page.locator('.detail-head .status').first().innerText()).trim();

  let reportTitle = '';
  let reportChars = 0;
  if (status === 'Completed') {
    await page.locator('.report-body').waitFor({ timeout: 30000 });
    reportTitle = (await page.locator('.report-body h1').first().innerText()).trim();
    reportChars = (await page.locator('.report-body').innerText()).length;
  }

  const rail = await page.locator('.detail-rail').innerText();
  await page.screenshot({ path: '../bench-results/frontend/detail-41322.png' });
  console.log(JSON.stringify({
    taskId,
    status,
    reportTitle,
    reportChars,
    hasExecutionId: /dr-[0-9a-f]{32}/.test(rail),
    hasNode: rail.includes('node-1'),
    consoleErrors,
  }, null, 2));
} finally {
  await browser.close();
}

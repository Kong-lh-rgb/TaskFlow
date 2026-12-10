import { chromium } from 'playwright-core';
import fs from 'node:fs';

const CHROME = '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';
const BASE = 'http://127.0.0.1:5173';
const OUT = '../bench-results/frontend';
const query = 'Applications of large language models in systematic reviews of clinical evidence';

const browser = await chromium.launch({ executablePath: CHROME, headless: true });
const context = await browser.newContext({ viewport: { width: 1440, height: 1000 } });
const page = await context.newPage();
const consoleErrors = [];
page.on('console', (msg) => {
  if (msg.type() === 'error') consoleErrors.push(msg.text());
});
page.on('pageerror', (error) => consoleErrors.push(String(error)));

try {
  await page.goto(BASE, { waitUntil: 'networkidle' });
  await page.locator('.run-table tbody tr').first().waitFor({ timeout: 15000 });
  const initialRows = await page.locator('.run-table tbody tr').count();
  await page.screenshot({ path: `${OUT}/overview.png`, fullPage: false });

  await page.getByRole('button', { name: /New research/ }).first().click();
  await page.getByRole('dialog').waitFor();
  await page.locator('.field textarea').fill(query);
  await page.screenshot({ path: `${OUT}/new-run.png`, fullPage: false });
  await page.getByRole('button', { name: 'Start research' }).click();

  await page.waitForURL(/\/tasks\/\d+$/, { timeout: 15000 });
  const taskURL = page.url();
  const taskId = Number(taskURL.match(/\/tasks\/(\d+)$/)?.[1]);
  await page.locator('.detail-head h1').waitFor({ timeout: 20000 });

  let finalStatus = '';
  const deadline = Date.now() + 180000;
  while (Date.now() < deadline) {
    finalStatus = (await page.locator('.detail-head .status').first().innerText()).trim();
    if (finalStatus === 'Completed' || finalStatus === 'Failed') break;
    await page.waitForTimeout(2000);
  }

  await page.locator('.ledger .meta-row').first().waitFor({ timeout: 10000 });
  let reportChars = 0;
  if (finalStatus === 'Completed') {
    await page.locator('.report-body').waitFor({ timeout: 30000 });
    reportChars = (await page.locator('.report-body').innerText()).length;
  }

  await page.screenshot({ path: `${OUT}/detail.png`, fullPage: false });
  const ledgerText = await page.locator('.detail-rail').innerText();
  const reportTitle = finalStatus === 'Completed'
    ? (await page.locator('.report-body h1').first().innerText()).trim()
    : '';

  const summary = {
    initialRows,
    taskId,
    taskURL,
    finalStatus,
    reportTitle,
    reportChars,
    ledgerHasExecutionId: /dr-[0-9a-f]{32}/.test(ledgerText),
    ledgerHasNode: /node-1/.test(ledgerText),
    consoleErrors,
    screenshots: [`${OUT}/overview.png`, `${OUT}/new-run.png`, `${OUT}/detail.png`],
  };
  fs.writeFileSync(`${OUT}/verification.json`, JSON.stringify(summary, null, 2));
  console.log(JSON.stringify(summary, null, 2));
  if (finalStatus !== 'Completed' || reportChars < 500) process.exitCode = 1;
} finally {
  await browser.close();
}

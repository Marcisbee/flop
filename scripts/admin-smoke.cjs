// Optional browser regression check. All requests are intercepted in Playwright.
// Run from the repo root after go generate ./... with Playwright available on NODE_PATH.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const { chromium } = require('playwright');

async function check(browser) {
  const page = await browser.newPage({ viewport: { width: 390, height: 844 } });
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on('pageerror', (error) => errors.push(error.message));
  const table = {
    name: 'posts',
    rowCount: 1,
    schema: { id: { type: 'string' }, title: { type: 'string' }, published: { type: 'boolean' } },
  };
  const archived = {
    ...table,
    archive: true,
    readOnly: true,
    schema: { ...table.schema, _archiveId: { type: 'string' } },
  };
  const row = { id: 'post-1', title: 'First post', published: false };
  const writes = [];
  let features = 'tables,archive,write';
  const base = 'https://flop.test/_';
  const content = fs.readFileSync('internal/server/admin.html', 'utf8');
  await page.addInitScript(() => localStorage.setItem('flop_admin_token', 'test'));
  await page.route('**/*', (route) => {
    const req = route.request();
    if (req.url() === base) return route.fulfill({ contentType: 'text/html', body: content });
    const path = req
      .url()
      .split('?')[0]
      .slice((base + '/api').length);
    if (req.headers().authorization !== 'Bearer test') errors.push('Missing auth: ' + path);
    if (req.method() !== 'GET') {
      writes.push([req.method(), path, req.postDataJSON()]);
      return route.fulfill({ json: { ok: true } });
    }
    const result = {
      '/tables': { tables: [table] },
      '/archive/tables': { tables: [archived] },
      '/tables/posts/rows': { rows: [row], total: 1, pages: 1 },
      '/archive/tables/posts/rows': { rows: [{ ...row, _archiveId: 'archive-7' }], total: 1, pages: 1 },
    }[path];
    if (!result) errors.push('Unexpected request: ' + req.url());
    return route.fulfill({ json: result || {}, headers: { 'X-Flop-Admin': features } });
  });

  const button = (name) => page.getByRole('button', { name, exact: true }).last();
  const post = button('First post');
  await page.goto(base);
  await page.getByText('Total rows').waitFor();
  await button('Toggle navigation').click();
  await page.locator('dialog').getByRole('link', { name: 'Tables' }).click();
  await page.locator('main').getByRole('link', { name: /posts/ }).click();
  await post.click();
  await page.getByLabel('title', { exact: true }).fill('Second post');
  await button('Close').click();
  await button('Cancel').click();
  await button('Save changes').click();
  await page.getByText('Changes saved').waitFor();
  assert.deepEqual(writes.shift(), ['PUT', '/tables/posts/rows/post-1', { title: 'Second post' }]);

  await page.goto(base + '#_archive/posts');
  await page.getByText('Archived rows').waitFor();
  await post.click();
  await button('Restore').click();
  await button('Restore').click();
  await page.getByText('Row restored').waitFor();
  assert.deepEqual(writes.shift(), ['POST', '/archive/tables/posts/rows/archive-7/restore', null]);

  features = 'tables';
  await page.reload();
  await page.goto(base + '#posts');
  await post.waitFor();
  assert.equal(await button('New row').count(), 0);
  for (const width of [320, 390, 768, 1440]) {
    await page.setViewportSize({ width, height: 844 });
    assert.ok(
      await page.locator('main').evaluate((el) => el.scrollWidth === el.clientWidth),
      'Overflow at ' + width,
    );
  }
  await post.click();
  await page.getByText('Row details').waitFor();
  assert.equal(await button('Save changes').count(), 0);
  assert.deepEqual(errors, []);
}

(async () => {
  const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH });
  try {
    await check(browser);
  } finally {
    await browser.close();
  }
})();

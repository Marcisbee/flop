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
    rowCount: 25,
    schema: {
      id: { type: 'string' },
      title: { type: 'string' },
      published: { type: 'boolean' },
      createdAt: { type: 'timestamp' },
      previous: { type: 'ref', refTable: 'posts', refField: 'id' },
    },
  };
  const archived = {
    ...table,
    archive: true,
    readOnly: true,
    schema: { ...table.schema, _archiveId: { type: 'string' } },
  };
  const row = { id: 'post-1', title: 'First post', published: false, createdAt: Date.UTC(2026, 0, 1) };
  const rows = Array.from({ length: table.rowCount }, (_, i) =>
    i ? { ...row, id: 'post-' + (i + 1), title: 'Post ' + (i + 1), previous: 'post-' + i } : row,
  );
  const writes = [];
  let features = 'tables,archive,write,settings';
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
    const params = new URL(req.url()).searchParams;
    const offset = Number(params.get('offset'));
    const limit = Number(params.get('limit')) || rows.length;
    const result = {
      '/tables': { tables: [table] },
      '/mail/settings': {
        settings: { templates: { verification: { subject: 'Hello', body: 'Open link' } } },
      },
      '/archive/tables': { tables: [archived] },
      '/tables/posts/rows': {
        rows: rows.slice(offset, offset + limit),
        total: rows.length,
        pages: Math.ceil(rows.length / limit),
      },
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
  await post.waitFor();
  await page.evaluate(() => document.fonts.ready);
  const visibleRows = () =>
    page.locator('tbody tr').evaluateAll((items) => {
      const bottom = Math.min(innerHeight, document.querySelector('.pager').getBoundingClientRect().top);
      return items.filter((tr) => tr.getBoundingClientRect().bottom <= bottom).length;
    });
  assert.ok((await visibleRows()) >= 9, 'Compact mobile rows');
  await page.getByLabel('Rows per page').selectOption('10');
  await page.getByText('1 / 3').waitFor();
  await button('Next page').click();
  await button('Post 11').waitFor();
  await page.getByLabel('Rows per page').selectOption('25');
  await post.waitFor();
  await button('Add to favorites · posts').click();
  await button('Switch table').click();
  await page.getByLabel('Find a table').fill('pos');
  await page.locator('dialog').getByRole('link', { name: /posts/ }).waitFor();
  await page.keyboard.press('Escape');
  await page.getByRole('dialog').waitFor({ state: 'hidden' });
  await button('Columns').click();
  await button('Show published first').click();
  await page.getByRole('checkbox', { name: 'createdAt' }).uncheck();
  await button('Apply layout').click();
  await page.reload();
  await button('Remove from favorites · posts').waitFor();
  await page.locator('tbody button').first().waitFor();
  assert.equal(await page.locator('tbody button').first().textContent(), 'false');
  assert.equal(await page.locator('thead th').count(), 5);
  await button('Columns').click();
  await button('Reset').click();
  await button('Apply layout').click();
  await button('Remove from favorites · posts').click();
  await post.click();
  await button('Next record').click();
  assert.equal(await page.getByLabel('title', { exact: true }).inputValue(), 'Post 2');
  await button('Previous record').click();
  await page.getByLabel('title', { exact: true }).fill('Second post');
  assert.ok(await button('Next record').isDisabled());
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

  await page.goto(base + '#_mail');
  await button('Templates').click();
  const subject = page.getByLabel('Subject', { exact: true });
  const body = page.getByLabel('HTML body', { exact: true });
  await subject.press('End');
  await button('{{.Email}}').click();
  await body.selectText();
  await body.focus();
  await button('{{.URL}}').click();
  assert.equal(await subject.inputValue(), 'Hello{{.Email}}');
  assert.equal(await body.inputValue(), '{{.URL}}');
  await button('Reset').click();
  assert.equal(await subject.inputValue(), 'Hello');
  assert.deepEqual(writes, []);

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
  assert.ok((await visibleRows()) >= 15, 'Compact desktop rows');
  await post.click();
  await page.getByText('Row details').waitFor();
  assert.equal(await button('Save changes').count(), 0);
  await button('Close').click();
  await page.getByRole('link', { name: 'post-1', exact: true }).click();
  await page.getByText('id="post-1"', { exact: true }).waitFor();
  assert.equal(await page.getByRole('dialog').count(), 0);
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

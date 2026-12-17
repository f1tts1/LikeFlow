// Run with Playwright installed in the acceptance environment.
const assert = require('node:assert/strict');
const { chromium } = require('playwright');

async function main() {
  const baseURL = process.env.LIKEFLOW_BROWSER_URL || 'http://127.0.0.1:8080';
  const browser = await chromium.launch({ executablePath: process.env.LIKEFLOW_CHROMIUM });
  try {
    const context = await browser.newContext({ baseURL });
    const page = await context.newPage();
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    const id = '9007199254740993';
    await page.goto('/blog/' + id);
    await page.getByText('大 ID 博客', { exact: true }).waitFor();
    assert(await page.getByRole('button', { name: '点赞', exact: true }).isDisabled());
    async function login(userId) {
      const switchUser = page.getByRole('button', { name: '切换用户' });
      if (await switchUser.isVisible()) await switchUser.click();
      else if (new URL(page.url()).pathname !== '/login') await page.goto('/login');
      await page.getByLabel('用户ID').fill(userId);
      await page.getByRole('button', { name: '登录', exact: true }).click();
      await page.getByText('精选博客', { exact: true }).waitFor();
    }
    async function detail() {
      await page.getByRole('link', { name: /大 ID 博客/ }).click();
      await page.waitForURL('**/blog/' + id);
    }
    await login('101');
    await detail();
    const firstCookie = (await context.cookies()).find(cookie => cookie.name === 'SESSION');
    assert(firstCookie.httpOnly && firstCookie.sameSite === 'Lax' && firstCookie.path === '/');
    if (process.env.LIKEFLOW_VERIFY_RATE_UI === 'true') {
      const rejected = '**/api/thumb/do';
      await page.route(rejected, route => route.fulfill({
        status: 429,
        json: { code: 42900, data: null, message: '操作过于频繁，请稍后重试' },
      }));
      await page.getByRole('button', { name: '点赞', exact: true }).click();
      await page.getByText('操作过于频繁，请稍后重试').waitFor();
      assert.equal(await page.getByRole('button', { name: '点赞', exact: true }).getAttribute('aria-pressed'), 'false');
      assert.equal(await page.getByRole('button', { name: '重新查询' }).count(), 0);
      await page.unroute(rejected);
    }
    let likeWrites = 0;
    page.on('request', request => {
      if (new URL(request.url()).pathname === '/api/thumb/do') likeWrites++;
    });
    await page.getByRole('button', { name: '点赞', exact: true }).dblclick();
    await page.getByRole('button', { name: '取消点赞', exact: true }).waitFor();
    assert.equal(likeWrites, 1);
    await page.evaluate(() => localStorage.setItem('userId', '102'));
    const replayedLogins = [];
    page.on('request', request => {
      if (new URL(request.url()).pathname === '/api/user/login') replayedLogins.push(request.url());
    });
    await page.reload();
    await page.getByRole('button', { name: '取消点赞', exact: true }).waitFor();
    assert.equal(replayedLogins.length, 0);
    await page.getByText('用户 101', { exact: true }).waitFor();
    await page.goto('/');
    let releaseOldRead;
    let sawOldRead;
    let fulfilledOldRead;
    const paused = new Promise(resolve => { sawOldRead = resolve; });
    const hold = new Promise(resolve => { releaseOldRead = resolve; });
    const completed = new Promise(resolve => { fulfilledOldRead = resolve; });
    const oldDetail = '**/api/blog/get?blogId=' + id;
    await page.route(oldDetail, async route => {
      const original = await route.fetch();
      assert.equal((await original.json()).data.hasThumb, true);
      sawOldRead();
      await hold;
      await route.fulfill({ response: original });
      fulfilledOldRead();
    });
    await detail();
    await paused;
    // Move the Vue route while the old user's detail response is held in the browser.
    await page.getByRole('button', { name: '切换用户' }).dispatchEvent('click');
    await page.waitForURL('**/login');
    await login('102');
    const card = page.locator('.blog-card-container').filter({ hasText: '大 ID 博客' });
    await card.getByRole('button', { name: '点赞', exact: true }).waitFor();
    releaseOldRead();
    await completed;
    await page.unroute(oldDetail);
    await page.waitForFunction(() => {
      const target = Array.from(document.querySelectorAll('.blog-card-container'))
        .find(card => card.textContent.includes('大 ID 博客'));
      return target?.querySelector('.thumb-button')?.getAttribute('aria-pressed') === 'false';
    });
    await detail();
    await page.getByRole('button', { name: '点赞', exact: true }).waitFor();
    assert.notEqual((await context.cookies()).find(c => c.name === 'SESSION').value, firstCookie.value);
    const body = { data: { blogId: id } };
    assert.equal((await (await context.request.post('/api/thumb/do', body)).json()).data, true);
    await page.getByRole('button', { name: '点赞', exact: true }).click();
    await page.getByText('已核实当前状态').waitFor();
    await page.getByRole('button', { name: '取消点赞', exact: true }).waitFor();
    await page.getByRole('button', { name: '取消点赞', exact: true }).click();
    await page.getByRole('button', { name: '点赞', exact: true }).waitFor();
    if (process.env.LIKEFLOW_BROWSER_LARGE_USER) {
      await login(process.env.LIKEFLOW_BROWSER_LARGE_USER);
      await page.getByText('大 ID 用户', { exact: true }).waitFor();
    }
    await login('101');
    await detail();
    const beforeLogout = (await context.cookies()).find(c => c.name === 'SESSION');
    let writes = 0;
    await page.route('**/api/thumb/undo', async route => {
      writes++;
      const reply = await route.fetch();
      assert.equal((await reply.json()).data, true);
      await route.abort('failed');
    });
    await page.getByRole('button', { name: '取消点赞', exact: true }).click();
    await page.getByText('已核实当前状态').waitFor();
    assert.equal(writes, 1);
    await page.getByRole('button', { name: '点赞', exact: true }).waitFor();
    await page.getByRole('button', { name: '退出' }).click();
    await page.getByRole('button', { name: '登录', exact: true }).waitFor();
    const oldSession = await browser.newContext({ baseURL });
    await oldSession.addCookies([beforeLogout]);
    const oldPage = await oldSession.newPage();
    await oldPage.goto('/blog/' + id);
    await oldPage.getByRole('button', { name: '登录', exact: true }).waitFor();
    assert(await oldPage.getByRole('button', { name: '点赞', exact: true }).isDisabled());
    await oldPage.goto('/blog/9223372036854775807');
    await oldPage.getByRole('alert').waitFor();
    await oldPage.getByText('博客不存在', { exact: false }).first().waitFor();
    await oldPage.goto('/missing-s5-route');
    await oldPage.getByText('404', { exact: true }).waitFor();
    assert.deepEqual(errors, []);
    console.log('Chromium passed login, rotation, deep link, large IDs, debouncing, refresh, late identity response, conflict, lost response, logout, old cookie and 404');
  } finally {
    await browser.close();
  }
}
main().catch(error => { console.error(error); process.exitCode = 1; });

'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs/promises');
const path = require('node:path');
const { chromium } = require('playwright');

async function run() {
  const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_PATH || undefined });
  const root = path.resolve(__dirname, '../../public');
  const origin = 'http://packets.test';
  try {
    const page = await browser.newPage({ serviceWorkers: 'block' });
    const offsets = [];
    const now = Date.now();
    const all = Array.from({ length: 205 }, (_, i) => ({
      id: i + 1, hash: (i + 1).toString(16).padStart(16, '0'), payload_type: 4,
      latest: new Date(now - i * 1000).toISOString(), first_seen: new Date(now - i * 1000).toISOString(),
      observation_count: 1, count: 1, path_json: '[]',
    }));
    await page.routeWebSocket('**/*', socket => socket.close());
    await page.route('**/*', async route => {
      const url = new URL(route.request().url());
      if (url.origin !== origin) return route.abort();
      if (url.pathname === '/api/packets') {
        const offset = Number(url.searchParams.get('offset') || 0);
        offsets.push(offset);
        if (offset === 0) {
          assert.equal(url.searchParams.get('limit'), '200');
          return route.fulfill({ json: { packets: all.slice(0, 200), cursor: 'test-window', windowed: true, total: 205 } });
        }
        assert.equal(url.searchParams.get('cursor'), 'test-window');
        return route.fulfill({ json: { packets: all.slice(offset), windowed: true, total: 205 } });
      }
      if (url.pathname.startsWith('/api/')) return route.fulfill({ json: { nodes: [], observers: [], areas: [], regions: [], channels: [] } });
      const filename = path.join(root, url.pathname === '/' ? 'index.html' : url.pathname);
      const types = { '.js': 'text/javascript', '.json': 'application/json', '.html': 'text/html', '.css': 'text/css', '.svg': 'image/svg+xml' };
      try {
        return await route.fulfill({ contentType: types[path.extname(filename)] || 'application/octet-stream', body: await fs.readFile(filename) });
      } catch {
        return route.fulfill({ status: 404, body: '' });
      }
    });
    await page.goto(origin + '/#/packets');
    const more = page.getByRole('button', { name: 'Load older packets' });
    await more.waitFor();
    assert.deepEqual(offsets, [0]);
    await more.click();
    await more.waitFor({ state: 'hidden' });
    assert.deepEqual(offsets, [0, 200]);
    assert.equal(await page.locator('#pktLeft .count').textContent(), '(205)');
    assert.equal(await page.evaluate(() => new Set(window._packetsTestAPI._getPackets().map(p => p.hash)).size), 205);
  } finally {
    await browser.close();
  }
}
run().then(() => console.log('Packet window browser test passed')).catch(error => { console.error(error); process.exitCode = 1; });

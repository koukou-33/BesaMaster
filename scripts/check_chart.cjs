// Optional browser acceptance check. Requires Playwright and local Edge/Chromium.
// node scripts/check_chart.cjs <chart.html> <output-directory>
// Override resolution with BESA_PLAYWRIGHT_MODULE and BESA_BROWSER_EXECUTABLE.
const { chromium } = require(process.env.BESA_PLAYWRIGHT_MODULE || 'playwright');
const fs = require('node:fs');
const path = require('node:path');
const { pathToFileURL } = require('node:url');
const assert = require('node:assert/strict');

(async () => {
  assert(process.argv[2] && process.argv[3], 'Supply HTML path and QA output directory');
  const output = path.resolve(process.argv[3]);
  fs.mkdirSync(output, { recursive: true });
  const browser = await chromium.launch({
    executablePath: process.env.BESA_BROWSER_EXECUTABLE || 'C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe',
    headless: true,
  });
  try {
    const context = await browser.newContext({ viewport: { width: 1440, height: 1100 }, offline: true, acceptDownloads: true });
    const page = await context.newPage(), errors = [], requests = [];
    page.on('pageerror', error => errors.push(error.message));
    page.on('request', request => { if (/^https?:/.test(request.url())) requests.push(request.url()); });
    await page.goto(pathToFileURL(path.resolve(process.argv[2])).href);
    await page.waitForSelector('#chart[data-ready="true"]', { timeout: 60000 });
    const render = Number(await page.locator('#chart').getAttribute('data-render-ms'));
    const data = await page.evaluate(() => JSON.parse(document.getElementById('chart-data').textContent));
    await page.screenshot({ path: path.join(output, 'desktop.png'), fullPage: true });
    const coords = await page.evaluate(() => {
      const plot = document.getElementById('chart'), rect = plot.getBoundingClientRect(), layout = plot._fullLayout;
      const first = plot.data[0];
      return {
        left: rect.left + layout.xaxis._offset, top: rect.top + layout.yaxis._offset,
        width: layout.xaxis._length, height: layout.yaxis._length,
        point: first && { x: rect.left + layout.xaxis._offset + layout.xaxis.l2p(first.x[0]),
          y: rect.top + layout.yaxis._offset + layout.yaxis.l2p(first.y[0]) },
      };
    });
    let command = null, selection = null, selectionMs = null;
    if (data.manifest.counts.point_count) {
      await page.mouse.move(coords.point.x, coords.point.y);
      await page.waitForSelector('.hoverlayer .hovertext');
      await page.mouse.click(coords.point.x, coords.point.y);
      await page.waitForFunction(() => !document.getElementById('copy-point').disabled);
      command = await page.locator('#point-command').textContent();
      const ids = new Set(data.traces.flatMap(trace => trace.customdata.filter(Boolean).map(p => data.manifest.sources[p[0]].file_id + ':' + p[1])));
      assert([...ids].some(id => command.includes("'" + id + "'")), 'Click must resolve an actual plotted record');
      await page.locator('#copy-point').click();
      assert.match(await page.locator('#status').textContent(), /已复制|手动/);
      await page.locator('#box').click();
      await page.mouse.move(coords.left + 2, coords.top + 2);
      await page.mouse.down();
      await page.mouse.move(coords.left + coords.width - 2, coords.top + coords.height - 2, { steps: 15 });
      const started = Date.now();
      await page.mouse.up();
      await page.waitForFunction(() => !document.getElementById('download-selection').disabled);
      selectionMs = Date.now() - started;
      const download = page.waitForEvent('download');
      await page.locator('#download-selection').click();
      const target = path.join(output, 'selection.json');
      await (await download).saveAs(target);
      selection = JSON.parse(fs.readFileSync(target));
      assert.deepEqual(new Set(selection.record_ids), ids);
      assert.equal(selection.record_ids.length, data.manifest.counts.point_count);
      const groups = new Map();
      for (const trace of data.traces) {
        const key = JSON.stringify([trace.meta.file_id, trace.meta.domain_id, trace.meta.cell, trace.meta.crnti]);
        const slots = trace.customdata.filter(Boolean).map(point => point[2]);
        const previous = groups.get(key) || [Infinity, -Infinity];
        for (const slot of slots) { previous[0] = Math.min(previous[0], slot); previous[1] = Math.max(previous[1], slot + 1); }
        groups.set(key, previous);
      }
      for (const window of selection.windows) {
        assert.deepEqual([window.start_slot, window.end_slot], groups.get(JSON.stringify([window.file_id, window.domain_id, window.cell, window.crnti])));
      }
      await page.locator('#reset').click();
      assert(await page.locator('#download-selection').isDisabled());
      await page.locator('#zoom').click();
      await page.mouse.move(coords.left + coords.width * .25, coords.top + coords.height * .25);
      await page.mouse.down();
      await page.mouse.move(coords.left + coords.width * .75, coords.top + coords.height * .75, { steps: 8 });
      await page.mouse.up();
      await page.waitForFunction(() => document.getElementById('chart')._fullLayout.xaxis.autorange === false);
      await page.locator('#reset').click();
      await page.waitForFunction(() => document.getElementById('chart')._fullLayout.xaxis.autorange === true);
    } else {
      assert(await page.locator('#empty').isVisible());
      assert(await page.locator('#copy-point').isDisabled());
      assert(await page.locator('#download-selection').isDisabled());
    }
    await page.setViewportSize({ width: 390, height: 844 });
    await page.waitForFunction(() => {
      const plot = document.getElementById('chart');
      return plot._fullLayout.width <= plot.clientWidth + 2 && plot._fullLayout.height <= plot.clientHeight + 2;
    });
    await page.screenshot({ path: path.join(output, 'mobile.png'), fullPage: true });
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
    assert.deepEqual(errors, []); assert.deepEqual(requests, []);
    const result = { browser: await browser.version(), offline: true, render_ms: render,
      selected_points: selection?.record_ids.length ?? 0, windows: selection?.windows.length ?? 0,
      selection_after_mouseup_ms: selectionMs, point_command: command, page_errors: errors, network_requests: requests, mobile_overflow: false };
    fs.writeFileSync(path.join(output, 'result.json'), JSON.stringify(result, null, 2));
    console.log(JSON.stringify(result, null, 2));
  } finally { await browser.close(); }
})().catch(error => { console.error(error); process.exit(1); });

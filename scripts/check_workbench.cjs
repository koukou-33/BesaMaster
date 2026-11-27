// node scripts/check_workbench.cjs <origin> <run> <metric> <output-directory>
// Existing Playwright/Edge may be selected with BESA_PLAYWRIGHT_MODULE/BESA_BROWSER_EXECUTABLE.
const { chromium } = require(process.env.BESA_PLAYWRIGHT_MODULE || 'playwright');
const fs = require('node:fs');
const path = require('node:path');
const assert = require('node:assert/strict');
(async () => {
  const [origin, run, metric, output] = process.argv.slice(2);
  assert(origin && run && metric && output, 'Supply origin, run, metric and QA output directory');
  fs.mkdirSync(output, { recursive: true });
  const browser = await chromium.launch({ executablePath: process.env.BESA_BROWSER_EXECUTABLE || 'C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe', headless: true });
  try {
    const page = await browser.newPage({ viewport: { width: 1500, height: 1400 } }), errors = [];
    page.on('pageerror', error => errors.push(error.message));
    await page.goto(origin);
    await page.waitForFunction(() => document.getElementById('status').textContent === '工作区已就绪');
    await page.locator('#run').selectOption(run);
    await page.locator('#metric').fill(metric);
    async function analyze(tool) {
      await page.locator('#tool').selectOption(tool);
      const response = page.waitForResponse(r => r.url() === origin + '/api/jobs' && r.request().method() === 'POST');
      await page.locator('#analyze').click();
      const accepted = await response;
      assert.equal(accepted.status(), 202);
      const id = (await accepted.json()).job_id;
      let completed = false;
      for (let attempt = 0; attempt < 200; attempt++) {
        const jobs = await (await page.request.get(origin + '/api/jobs')).json();
        const job = jobs.find(j => j.job_id === id);
        if (job && !['PLANNING', 'ANALYZING'].includes(job.status)) {
          assert.equal(job.status, 'FACTS_READY', JSON.stringify(job)); completed = true; break;
        }
        await new Promise(resolve => setTimeout(resolve, 100));
      }
      assert(completed, 'Job did not finish');
      await page.locator('#refresh').click();
      await page.waitForFunction(tool => document.querySelector('#jobs tr')?.textContent.includes(tool === 'chart' ? '离线图表' : '条目级非零占比'), tool);
      return id;
    }
    const first = await analyze('nonzero');
    await page.locator('#jobs tr').first().getByRole('button', { name: '报告', exact: true }).click();
    await page.frameLocator('#viewer').getByRole('heading', { name: 'BesaMaster · 事实分析报告' }).waitFor();
    const second = await analyze('chart');
    await page.locator('#jobs tr').first().getByRole('button', { name: '图表', exact: true }).click();
    const iframe = page.frameLocator('#viewer');
    await iframe.locator('#chart[data-ready=true]').waitFor();
    await iframe.locator('#box').click();
    const frame = page.frames().find(f => f.url().includes('/chart.html'));
    const expected = await frame.evaluate(() => {
      const data = JSON.parse(document.getElementById('chart-data').textContent);
      const values = data.traces.flatMap(t => t.y.filter(v => v !== null));
      return { count: data.manifest.counts.point_count, mean: values.reduce((a,b) => a+b, 0) / values.length };
    });
    const rect = await page.locator('#viewer').boundingBox();
    const coords = await frame.evaluate(() => {
      const plot = document.getElementById('chart'), r = plot.getBoundingClientRect(), l = plot._fullLayout;
      return { x: r.x + l.xaxis._offset + 2, y: r.y + l.yaxis._offset + 2, w: l.xaxis._length - 4, h: l.yaxis._length - 4 };
    });
    await page.mouse.move(rect.x + coords.x, rect.y + coords.y); await page.mouse.down();
    await page.mouse.move(rect.x + coords.x + coords.w, rect.y + coords.y + coords.h, { steps: 12 }); await page.mouse.up();
    await page.waitForFunction(() => !document.getElementById('summarize-selection').disabled);
    await page.locator('#summarize-selection').click();
    await page.waitForFunction(() => document.getElementById('status').textContent === '选区统计已保存为独立证据');
    const selected = JSON.parse(await page.locator('#selection-result').textContent());
    assert.equal(selected.statistics.selected_count, expected.count);
    assert(Math.abs(selected.statistics.mean - expected.mean) < 1e-9);
    await page.screenshot({ path: path.join(output, 'desktop.png'), fullPage: true });
    await page.setViewportSize({ width: 390, height: 844 });
    await page.waitForFunction(() => document.documentElement.scrollWidth <= innerWidth);
    await page.screenshot({ path: path.join(output, 'mobile.png'), fullPage: true });
    assert.deepEqual(errors, []);
    const result = { status: 'PASS', jobs: [first, second], selected_count: selected.statistics.selected_count, mean: selected.statistics.mean, page_errors: errors, mobile_overflow: false };
    fs.writeFileSync(path.join(output, 'result.json'), JSON.stringify(result, null, 2));
    console.log(JSON.stringify(result, null, 2));
  } finally { await browser.close(); }
})().catch(error => { console.error(error); process.exit(1); });

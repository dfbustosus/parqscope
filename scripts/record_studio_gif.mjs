#!/usr/bin/env node
// Reproducible headless Chrome CDP recorder for docs/studio-demo.gif.
// Usage:
//   parqscope --ui --ui-port 7895 --no-open &
//   node scripts/record_studio_gif.mjs http://127.0.0.1:7895 docs/studio-demo.gif

import { spawn, execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const STUDIO_URL = process.argv[2] || "http://127.0.0.1:7895/";
const OUT_GIF = process.argv[3] || "docs/studio-demo.gif";
const WIDTH = 1360;
const HEIGHT = 820;
const CDP_PORT = 9231;

function findChrome() {
  const candidates = [
    process.env.CHROME_BIN,
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/Applications/Chromium.app/Contents/MacOS/Chromium",
    "/opt/homebrew/bin/chromium",
    "/usr/bin/google-chrome",
    "/usr/bin/chromium-browser",
    "/usr/bin/chromium",
  ].filter(Boolean);
  for (const c of candidates) {
    if (fs.existsSync(c)) return c;
  }
  throw new Error("Could not locate Chrome/Chromium binary; set CHROME_BIN.");
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function waitForCdp(port, timeoutMs = 15000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    try {
      const res = await fetch(`http://127.0.0.1:${port}/json/list`);
      const list = await res.json();
      const page = list.find((t) => t.type === "page" && t.webSocketDebuggerUrl);
      if (page) return page.webSocketDebuggerUrl;
    } catch {}
    await sleep(150);
  }
  throw new Error("Timed out waiting for Chrome CDP endpoint");
}

class CdpClient {
  constructor(ws) {
    this.ws = ws;
    this.id = 0;
    this.pending = new Map();
    ws.addEventListener("message", (ev) => {
      const msg = JSON.parse(ev.data.toString());
      if (msg.id && this.pending.has(msg.id)) {
        const { resolve, reject } = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        if (msg.error) reject(new Error(msg.error.message));
        else resolve(msg.result);
      }
    });
  }
  send(method, params = {}) {
    const id = ++this.id;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify({ id, method, params }));
    });
  }
  async eval(expression) {
    const res = await this.send("Runtime.evaluate", {
      expression,
      awaitPromise: true,
      returnByValue: true,
    });
    if (res.exceptionDetails) {
      throw new Error(`JS error: ${JSON.stringify(res.exceptionDetails)}`);
    }
    return res.result?.value;
  }
  async screenshot(filePath) {
    const { data } = await this.send("Page.captureScreenshot", {
      format: "png",
      fromSurface: true,
    });
    fs.writeFileSync(filePath, Buffer.from(data, "base64"));
  }
}

async function main() {
  const chromeBin = findChrome();
  const userDataDir = fs.mkdtempSync(path.join(os.tmpdir(), "parqscope-chrome-"));
  const framesDir = "/tmp/parqscope-studio-frames";
  fs.rmSync(framesDir, { recursive: true, force: true });
  fs.mkdirSync(framesDir, { recursive: true });

  const chrome = spawn(
    chromeBin,
    [
      "--headless=new",
      "--disable-gpu",
      "--hide-scrollbars",
      "--no-first-run",
      "--no-default-browser-check",
      `--user-data-dir=${userDataDir}`,
      `--remote-debugging-port=${CDP_PORT}`,
      `--window-size=${WIDTH},${HEIGHT}`,
      "about:blank",
    ],
    { stdio: "ignore" }
  );

  const manifest = [];
  let frameIdx = 0;

  try {
    const wsUrl = await waitForCdp(CDP_PORT);
    const ws = new WebSocket(wsUrl);
    await new Promise((resolve, reject) => {
      ws.addEventListener("open", resolve);
      ws.addEventListener("error", reject);
    });
    const cdp = new CdpClient(ws);

    await cdp.send("Page.enable");
    await cdp.send("Runtime.enable");
    await cdp.send("Emulation.setDeviceMetricsOverride", {
      width: WIDTH,
      height: HEIGHT,
      deviceScaleFactor: 1,
      mobile: false,
    });

    await cdp.send("Page.navigate", { url: STUDIO_URL });
    await sleep(1600);

    // Wait for Studio React app to mount
    for (let i = 0; i < 30; i++) {
      const ready = await cdp.eval(`Boolean(document.querySelector('h1'))`);
      if (ready) break;
      await sleep(200);
    }
    await sleep(400);

    const capture = async (name, durationSec) => {
      frameIdx += 1;
      const fname = `${String(frameIdx).padStart(2, "0")}-${name}.png`;
      const fpath = path.join(framesDir, fname);
      await cdp.screenshot(fpath);
      manifest.push({ fpath, durationSec, name });
      console.log(`Captured ${fname} (${durationSec}s)`);
    };

    const clickButtonContaining = async (needle) => {
      const ok = await cdp.eval(`(() => {
        const btns = Array.from(document.querySelectorAll('button'));
        const b = btns.find(el => (el.textContent || '').includes(${JSON.stringify(needle)}));
        if (!b) return false;
        b.click();
        return true;
      })()`);
      if (!ok) console.warn(`Warning: button not found: ${needle}`);
      await sleep(350);
    };

    // 1. DuckDB sorted — 2D Parquet X-Ray Heatmap (93.8% pruned, 246.09 KiB)
    await capture("heatmap-sorted", 2.4);

    // 2. Click DuckDB shuffled pill — 0.0% pruned, 7.112 MiB full scan shock
    await clickButtonContaining("DuckDB 2.0.1 (shuffled)");
    await sleep(250);
    await capture("heatmap-shuffled", 2.4);

    // 3. Switch to Linear Byte-Offset Map
    await clickButtonContaining("Byte-Offset Map");
    await sleep(250);
    await capture("bytemap", 2.0);

    // 4. Switch to HTTP Waterfall
    await clickButtonContaining("HTTP Waterfall");
    await sleep(250);
    await capture("waterfall", 2.0);

    // 5. Switch to Diagnostics
    await clickButtonContaining("Diagnostics");
    await sleep(250);
    await capture("diagnostics", 2.2);

    // 6. Switch to Side-by-Side Diff (Top: Engine Ranking + Per-Column X-Ray Bitmap Diff)
    await clickButtonContaining("Side-by-Side Diff");
    await sleep(300);
    await clickButtonContaining("Compare Worst");
    await sleep(300);
    await capture("diff-top", 2.6);

    // 7. Scroll to Per-Column Row-Group X-Ray Comparison
    await cdp.eval(`window.scrollTo({ top: 520, behavior: 'instant' })`);
    await sleep(300);
    await capture("diff-xray-bars", 2.2);

    // 8. Scroll directly to Interactive Cloud Egress Cost & Savings Simulator & bump to 50k q/day
    await cdp.eval(`(() => {
      const sim = document.querySelector('.egress-sim');
      if (sim) sim.scrollIntoView({ block: 'center', behavior: 'instant' });
      else window.scrollTo({ top: document.body.scrollHeight, behavior: 'instant' });
    })()`);
    await sleep(250);
    await cdp.eval(`(() => {
      const btns = Array.from(document.querySelectorAll('.egress-sim button'));
      const b50 = btns.find(el => /50k|50,000/i.test(el.textContent || ''));
      if (b50) { b50.click(); return; }
      const range = document.querySelector('.egress-sim input[type="range"]');
      if (range) {
        const setter = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value').set;
        setter.call(range, '50000');
        range.dispatchEvent(new Event('input', { bubbles: true }));
        range.dispatchEvent(new Event('change', { bubbles: true }));
      }
    })()`);
    await sleep(350);
    await capture("diff-cost-50k", 2.6);

    // 8. Scroll back to top, bump S3 RTT slider to 80 ms, switch to Share Card Designer
    await cdp.eval(`window.scrollTo({ top: 0, behavior: 'instant' })`);
    await cdp.eval(`(() => {
      const r = document.querySelector('input[type="range"]');
      if (r) {
        const setter = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value').set;
        setter.call(r, '80');
        r.dispatchEvent(new Event('input', { bubbles: true }));
        r.dispatchEvent(new Event('change', { bubbles: true }));
      }
    })()`);
    await sleep(300);
    await clickButtonContaining("Share Card Designer");
    await sleep(350);
    await cdp.eval(`window.scrollTo({ top: 240, behavior: 'instant' })`);
    await sleep(250);
    await capture("share-card-dark", 2.2);

    // 9. Toggle Share Card to Light Theme
    await clickButtonContaining("Light");
    await sleep(350);
    await capture("share-card-light", 2.0);

    ws.close();

    // Build ffmpeg concat file (repeat last frame per ffmpeg concat demuxer rule)
    const concatPath = path.join(framesDir, "frames.txt");
    const lines = [];
    for (const item of manifest) {
      lines.push(`file '${item.fpath}'`);
      lines.push(`duration ${item.durationSec}`);
    }
    lines.push(`file '${manifest[manifest.length - 1].fpath}'`);
    fs.writeFileSync(concatPath, lines.join("\n") + "\n");

    const palettePath = path.join(framesDir, "palette.png");
    execFileSync(
      "ffmpeg",
      [
        "-y",
        "-f",
        "concat",
        "-safe",
        "0",
        "-i",
        concatPath,
        "-vf",
        "fps=10,scale=1200:-1:flags=lanczos,palettegen=max_colors=256:stats_mode=diff",
        palettePath,
      ],
      { stdio: "inherit" }
    );
    execFileSync(
      "ffmpeg",
      [
        "-y",
        "-f",
        "concat",
        "-safe",
        "0",
        "-i",
        concatPath,
        "-i",
        palettePath,
        "-lavfi",
        "fps=10,scale=1200:-1:flags=lanczos[x];[x][1:v]paletteuse=dither=bayer:bayer_scale=3:diff_mode=rectangle",
        "-loop",
        "0",
        OUT_GIF,
      ],
      { stdio: "inherit" }
    );

    const sizeKb = (fs.statSync(OUT_GIF).size / 1024).toFixed(1);
    console.log(`Wrote ${OUT_GIF} (${sizeKb} KiB)`);
  } finally {
    chrome.kill("SIGKILL");
    await sleep(200);
    try {
      fs.rmSync(userDataDir, { recursive: true, force: true });
    } catch {
      // Chrome helper process may still be releasing a temp file; ignore cleanup race
    }
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});

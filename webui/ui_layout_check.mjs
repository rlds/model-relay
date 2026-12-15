// ui_layout_check.mjs — 宽/窄视口验证表格不再溢出页面
import puppeteer from "puppeteer-core";
import { readFileSync } from "node:fs";

const ADMIN_KEY = readFileSync("/Users/wudaorui/code/chess/model-relay/data/admin.key", "utf8").trim();
const browser = await puppeteer.launch({
  executablePath: "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  headless: "new", args: ["--no-first-run"],
});
const page = await browser.newPage();
let bad = 0;
for (const width of [1440, 1100, 800]) {
  await page.setViewport({ width, height: 900 });
  await page.goto("http://127.0.0.1:8397/admin/ui/#channels", { waitUntil: "networkidle0" });
  await new Promise((r) => setTimeout(r, 500));
  const loggedIn = await page.evaluate(() => {
    const main = document.getElementById("main");
    return main && getComputedStyle(main).display !== "none";
  });
  if (!loggedIn) {
    await page.type("#key", ADMIN_KEY);
    await page.click("#login-btn");
  }
  await page.waitForSelector("#main table", { timeout: 10000 });
  await new Promise((r) => setTimeout(r, 400));
  const m = await page.evaluate(() => {
    const wrap = document.querySelector(".table-wrap");
    const card = document.querySelector(".card");
    return {
      pageOverflow: document.body.scrollWidth > window.innerWidth,
      wrapScrollable: wrap ? wrap.scrollWidth > wrap.clientWidth : null,
      wrapClientW: wrap?.clientWidth, cardClientW: card?.clientWidth,
      cardContained: card ? card.scrollWidth <= card.clientWidth + 1 : null,
    };
  });
  const pass = !m.pageOverflow && m.cardContained;
  if (!pass) bad++;
  console.log(`viewport ${width}: 页面溢出=${m.pageOverflow} 卡片内含=${m.cardContained} 表格横向滚动=${m.wrapScrollable} (wrap ${m.wrapClientW}px / card ${m.cardClientW}px) ${pass ? "✅" : "❌"}`);
  if (width === 1100) await page.screenshot({ path: "/tmp/ui_channels_1100.png", fullPage: true });
}
await browser.close();
process.exit(bad ? 1 : 0);

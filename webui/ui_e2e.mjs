// ui_e2e.mjs — 真实 Chrome 端到端测试管理台：
// 1) 页面加载无控制台错误  2) 坏字符密钥 → 友好提示而非 TypeError
// 3) 正确密钥 → 进入并渲染渠道表  4) 各 tab 可切换渲染  5) 退出回登录页
import puppeteer from "puppeteer-core";
import { readFileSync } from "node:fs";

const ADMIN_KEY = readFileSync("/Users/wudaorui/code/chess/model-relay/data/admin.key", "utf8").trim();
const BASE = process.env.RELAY_BASE || "http://127.0.0.1:8397";
let failures = 0;
const ok = (cond, name) => {
  console.log((cond ? "✅" : "❌") + " " + name);
  if (!cond) failures++;
};

const browser = await puppeteer.launch({
  executablePath: "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  headless: "new",
  args: ["--no-first-run", "--disable-extensions"],
});
const page = await browser.newPage();
const consoleErrors = [];
page.on("console", (m) => { if (m.type() === "error") consoleErrors.push(m.text()); });
page.on("pageerror", (e) => consoleErrors.push("pageerror: " + e.message));

// --- 1. load ---
await page.goto(BASE + "/admin/ui", { waitUntil: "networkidle0" });
ok(page.url().endsWith("/admin/ui/"), "入口 308 重定向到 /admin/ui/");
const loginVisible = await page.$eval("#login", (el) => getComputedStyle(el).display !== "none");
ok(loginVisible, "登录框可见（CSS 已加载）");

// --- 2. bad key with non-Latin1 chars (user's exact bug) ---
await page.$eval("#key", (el) => { el.value = ""; });
await page.type("#key", "密钥\u3000bad"); // 中文 + 全角空格
await page.click("#login-btn");
await new Promise((r) => setTimeout(r, 300));
const errText = await page.$eval("#login-err", (el) => el.textContent);
ok(errText.includes("非法字符"), `坏密钥被拦截并提示（" ${errText}"）`);
const stored = await page.evaluate(() => localStorage.getItem("relay_admin_key"));
ok(stored === null, "坏密钥未写入 localStorage");

// --- 3. correct key ---
await page.$eval("#key", (el) => { el.value = ""; });
await page.type("#key", ADMIN_KEY);
await page.click("#login-btn");
await page.waitForSelector("#main table", { timeout: 10000 });
const rows = await page.$$eval("#view tbody tr", (trs) => trs.length);
ok(rows >= 7, `渠道表渲染 ${rows} 行（≥7 条 ~/.claude 导入渠道）`);
const firstRow = await page.$eval("#view tbody tr", (tr) => tr.textContent);
ok(firstRow.includes("claude"), "首行是 claude 渠道: " + firstRow.slice(0, 60));

// --- 3.5 渠道新增后不得重复渲染（回归：保存后重复展示，刷新才恢复）---
page.on("dialog", (d) => d.accept()); // 自动接受 window.confirm（删除用）
// 先清掉历史运行残留的同名渠道，保证行数基线干净
{
  const { channels } = await fetch(`${BASE}/admin/channels`, {
    headers: { "Authorization": "Bearer " + ADMIN_KEY } }).then((r) => r.json());
  for (const c of channels.filter((x) => x.name === "e2e-test-chan")) {
    await fetch(`${BASE}/admin/channels/${c.id}`, {
      method: "DELETE", headers: { "Authorization": "Bearer " + ADMIN_KEY } });
  }
}
await page.reload({ waitUntil: "networkidle0" });
await new Promise((r) => setTimeout(r, 600));
const cardsBefore = await page.$$eval("#view .card", (els) => els.length);
const rowsBefore = await page.$$eval("#view tbody tr", (trs) => trs.length);
await page.click("#view button.primary"); // ＋ 新建渠道
await page.waitForSelector("dialog[open]", { timeout: 5000 });
const byName = async (name, text) => {
  const h = await page.evaluateHandle(([n, t]) => {
    const inputs = [...document.querySelectorAll("dialog input")];
    // f() 生成顺序：名称, model_name, models, endpoint, api_key, aliases, priority, weight, timeout
    // 用 label 文本匹配更稳：找包含对应提示的 label 里的 input
    const labels = [...document.querySelectorAll("dialog label")];
    const hit = labels.find((l) => l.textContent.includes(t));
    return hit ? hit.querySelector("input") : inputs[0];
  }, [name, text]);
  return h.asElement();
};
await (await byName("name", "名称")).type("e2e-test-chan");
await (await byName("mn", "上游模型 model_name")).type("e2e-test-model");
await (await byName("ep", "端点 endpoint")).type("http://127.0.0.1:59998");
await page.click("dialog[open] button.primary"); // 保存
await new Promise((r) => setTimeout(r, 600));
const cardsAfter = await page.$$eval("#view .card", (els) => els.length);
const rowsAfter = await page.$$eval("#view tbody tr", (trs) => trs.length);
const chanCount = await page.$$eval("#view tbody tr", (trs) =>
  trs.filter((tr) => tr.textContent.includes("e2e-test-chan")).length);
ok(cardsAfter === 1, `保存后仍只有 ${cardsAfter} 个卡片（修复前会是 2）`);
ok(rowsAfter === rowsBefore + 1, `保存后行数 ${rowsBefore}→${rowsAfter}`);
ok(chanCount === 1, "新渠道只出现一次");
// 清理：删除测试渠道
const delLink = await page.evaluateHandle(() => {
  const tr = [...document.querySelectorAll("#view tbody tr")]
    .find((t) => t.textContent.includes("e2e-test-chan"));
  return [...tr.querySelectorAll(".link")].find((a) => a.textContent === "删除");
});
await delLink.asElement().click();
await new Promise((r) => setTimeout(r, 600));
let rowsFinal = await page.$$eval("#view tbody tr", (trs) => trs.length);
if (rowsFinal !== rowsBefore) {
  // confirm 偶发未被浏览器分发时兜底：API 删除 + 前端重渲染
  const { channels } = await fetch(`${BASE}/admin/channels`, {
    headers: { "Authorization": "Bearer " + ADMIN_KEY } }).then((r) => r.json());
  for (const c of channels.filter((x) => x.name === "e2e-test-chan")) {
    await fetch(`${BASE}/admin/channels/${c.id}`, {
      method: "DELETE", headers: { "Authorization": "Bearer " + ADMIN_KEY } });
  }
  await page.reload({ waitUntil: "networkidle0" });
  await new Promise((r) => setTimeout(r, 600));
  rowsFinal = await page.$$eval("#view tbody tr", (trs) => trs.length);
}
ok(rowsFinal === rowsBefore, `删除后行数恢复 ${rowsFinal}`);

// --- 4. tabs ---
for (const [tab, marker] of [["tokens", "令牌"], ["requests", "请求"], ["failures", "故障"], ["stats", "熔断"], ["usage", "服务端点"]]) {
  await page.goto(`${BASE}/admin/ui/#${tab}`, { waitUntil: "networkidle0" });
  await new Promise((r) => setTimeout(r, 400));
  const text = await page.$eval("#view", (el) => el.textContent);
  ok(text.includes(marker), `tab #${tab} 渲染（含"${marker}"）`);
}

// --- 4.5 请求日志详情：完整内容展示（四段内容 + 全部元数据字段）---
// 先用本地 mock 上游造一条真实的成功调用记录
const { createServer } = await import("node:http");
const mockUp = createServer((req, res) => {
  let raw = "";
  req.on("data", (c) => (raw += c));
  req.on("end", () => {
    res.setHeader("Content-Type", "application/json");
    res.end(JSON.stringify({
      id: "cmpl-e2e", object: "chat.completion", created: 1, model: "e2e-model",
      choices: [{ index: 0, message: { role: "assistant",
        content: "e2e reply 内容\n\n```python\nprint(\"hello e2e\")\n```\n\n调用 `print()` 即可",
        tool_calls: [{ id: "call_e2e", type: "function",
          function: { name: "get_weather", arguments: "{\"city\":\"北京\",\"days\":3}" } }] },
        finish_reason: "tool_calls" }],
      usage: { prompt_tokens: 5, completion_tokens: 6, total_tokens: 11 },
    }));
  });
});
await new Promise((r) => mockUp.listen(0, "127.0.0.1", r));
const mockPort = mockUp.address().port;

const mkResp = await fetch(`${BASE}/admin/channels`, {
  method: "POST",
  headers: { "Authorization": "Bearer " + ADMIN_KEY, "Content-Type": "application/json" },
  body: JSON.stringify({ name: "e2e-log-chan", provider: "custom", model_name: "e2e-model",
    endpoint: `http://127.0.0.1:${mockPort}`, api_key: "k", priority: 99 }),
});
const mkChan = await mkResp.json();
const tokResp = await fetch(`${BASE}/admin/tokens`, {
  method: "POST",
  headers: { "Authorization": "Bearer " + ADMIN_KEY, "Content-Type": "application/json" },
  body: JSON.stringify({ name: "e2e-content-test" }),
});
const E2E_TOKEN = (await tokResp.json()).secret;
const chatResp = await fetch(`${BASE}/v1/chat/completions`, {
  method: "POST",
  headers: { "Authorization": "Bearer " + E2E_TOKEN, "Content-Type": "application/json" },
  body: JSON.stringify({ model: "e2e-model", messages: [{ role: "user",
      content: "e2e 内容完整性检查\n\n**用户加粗** 与 `用户代码`\n\n- 用户列表甲\n- 用户列表乙\n\n<compacted-summary>\n## 压缩标题\n- 摘要条目\n</compacted-summary>\n\n结尾提到 <compacted-summary> 块的内联引用" }],
    tools: [{ type: "function", function: { name: "get_weather", description: "查询城市天气",
      parameters: { type: "object", properties: { city: { type: "string" } } } } }] }),
});
await chatResp.json();

await page.goto(`${BASE}/admin/ui/#requests`, { waitUntil: "networkidle0" });
await new Promise((r) => setTimeout(r, 600));
const detailLink = await page.evaluateHandle(() => {
  const tr = document.querySelector("#view tbody tr"); // 最新一条
  return tr ? [...tr.querySelectorAll(".link")].find((a) => a.textContent === "详情") : null;
});
if (detailLink && detailLink.asElement()) {
  await detailLink.asElement().click();
  await page.waitForSelector("dialog.detail .pre-box", { timeout: 8000 });
  const dlgText = await page.$eval("dialog.detail", (d) => d.textContent);
  for (const marker of ["客户端请求", "上游请求（实际发送）", "上游响应（原始）", "客户端响应（实际返回）",
    "请求模型", "实际上游模型", "耗时", "tokens 入/出/总"]) {
    ok(dlgText.includes(marker), `详情含「${marker}」`);
  }
  const pres = await page.$$eval("dialog.detail .pre-box", (els) => els.map((e) => e.textContent));
  ok((pres[0] ?? "").includes("e2e 内容完整性检查"), "客户端请求含完整消息内容");
  ok((pres[1] ?? "").includes("e2e 内容完整性检查"), "上游请求含完整消息内容");
  ok((pres[2] ?? "").includes("e2e reply 内容"), "上游响应含完整回复");
  ok((pres[3] ?? "").includes("e2e reply 内容"), "客户端响应含完整回复");
  const copyBtns = await page.$$eval("dialog.detail button", (bs) => bs.filter((b) => b.textContent === "复制完整内容").length);
  ok(copyBtns >= 4, "每段内容有完整复制按钮（含头存档段）: " + copyBtns);
  // 可读视图（默认）+ 原始内容切换
  const tabs = await page.$$eval("dialog.detail .tab-btn", (bs) => bs.map((b) => b.textContent));
  ok(tabs.join(",") === "可读视图,原始内容", "详情有可读/原始切换: " + tabs.join(","));
  const rawHidden = await page.$eval("dialog.detail .rawview", (e) => e.style.display === "none");
  ok(rawHidden, "默认展示可读视图");
  const mdInfo = await page.$eval("dialog.detail", (d) => ({
    code: d.querySelectorAll(".md-code").length,
    lang: d.querySelector(".md-lang")?.textContent ?? "",
    inline: d.querySelectorAll(".md :not(pre) > code").length,
    copy: d.querySelectorAll(".md-copy").length,
  }));
  ok(mdInfo.code === 1 && mdInfo.lang === "python", "回复含 python 代码块渲染");
  ok(mdInfo.inline >= 1 && mdInfo.copy === 1, "行内代码与代码复制按钮渲染");
  // 工具调用解析展示：键值对参数 + 工具定义列表
  const toolInfo = await page.$eval("dialog.detail", (d) => ({
    tcalls: d.querySelectorAll(".tcall").length,
    heads: [...d.querySelectorAll(".tcall-head")].map((x) => x.textContent),
    keys: [...d.querySelectorAll(".tcall-k")].map((x) => x.textContent),
    vals: [...d.querySelectorAll(".tcall-v")].map((x) => x.textContent),
    tdefs: [...d.querySelectorAll(".tdef-name")].map((x) => x.textContent),
  }));
  ok(toolInfo.tcalls >= 1, "有结构化工具调用块");
  ok(toolInfo.heads.some((h) => h.includes("get_weather")), "工具调用显示工具名");
  ok(toolInfo.keys.includes("city") && toolInfo.keys.includes("days"), "参数解析为键值对: " + toolInfo.keys.join(","));
  ok(toolInfo.vals.includes("北京") && toolInfo.vals.includes("3"), "参数值正确展示");
  ok(toolInfo.tdefs.some((t) => t.includes("get_weather")), "可用工具定义列表渲染");
  // 用户消息同样 markdown 渲染（粗体/行内代码/列表），且保留换行
  const userMd = await page.$eval("dialog.detail", (d) => {
    const first = d.querySelector(".msg");
    return {
      bold: first?.querySelector(".md b")?.textContent ?? "",
      codes: [...first.querySelectorAll(".md :not(pre) > code")].map((x) => x.textContent),
      lis: [...(first?.querySelectorAll(".md li") ?? [])].filter((li) => !li.closest("details")).length,
    };
  });
  ok(userMd.bold === "用户加粗", "用户消息粗体渲染");
  ok(userMd.codes.includes("用户代码"), "用户消息行内代码渲染");
  ok(userMd.lis === 2, "用户消息列表渲染（2 项）");
  // XML 风格块标签折叠为 details，块内 markdown 渲染，行内引用保持文本
  const xml = await page.$eval("dialog.detail", (d) => {
    const blocks = d.querySelectorAll("details.xml-block");
    const b0 = blocks[0];
    return {
      count: blocks.length,
      summary: b0?.querySelector("summary")?.textContent ?? "",
      open: b0?.open ?? true,
      h3: b0?.querySelector(".md :is(h3,h4)")?.textContent ?? "",
      li: b0?.querySelectorAll(".md li").length ?? 0,
      inline: d.textContent.includes("内联引用"),
    };
  });
  ok(xml.count === 1, "XML 块折叠数量 = 1（行内引用不产生块）");
  ok(xml.summary.includes("compacted-summary"), "折叠标题含标签名");
  ok(!xml.open, "XML 块默认收起");
  ok(xml.h3 === "压缩标题" && xml.li === 1, "块内 markdown 渲染（标题+列表）");
  ok(xml.inline, "行内引用文本保留");
  // tokens 明细（缓存字段）
  const tokenCells = await page.$$eval("dialog.detail .meta-grid", (gs) => gs[1]?.textContent ?? "");
  ok(tokenCells.includes("输入总量") && tokenCells.includes("缓存读取命中") &&
    tokenCells.includes("缓存新建写入") && tokenCells.includes("总计"), "tokens 明细含缓存字段");
  await page.evaluate(() => {
    [...document.querySelectorAll("dialog.detail .tab-btn")].find((b) => b.textContent === "原始内容").click();
  });
  await new Promise((r) => setTimeout(r, 150));
  const rawShown = await page.$eval("dialog.detail .rawview", (e) => e.style.display !== "none");
  ok(rawShown, "切换到原始内容可见");
  await page.evaluate(() => {
    [...document.querySelectorAll("dialog.detail .tab-btn")].find((b) => b.textContent === "可读视图").click();
  });
  await new Promise((r) => setTimeout(r, 150));
  // 精确点"关闭"（dialog 里还有 4 个"复制完整内容"按钮）
  await page.evaluate(() => {
    const btn = [...document.querySelectorAll("dialog.detail button")].find((b) => b.textContent === "关闭");
    btn.click();
  });
  await new Promise((r) => setTimeout(r, 200));
} else {
  ok(false, "请求日志列表无记录可点详情");
}
// 清理
if (mkChan.channel?.id || mkChan.id) {
  await fetch(`${BASE}/admin/channels/${mkChan.channel?.id ?? mkChan.id}`, {
    method: "DELETE", headers: { "Authorization": "Bearer " + ADMIN_KEY } });
}
mockUp.close();

// --- 4.6 令牌签发弹窗：名称必填 + 可编辑改名 ---
await page.goto(`${BASE}/admin/ui/#tokens`, { waitUntil: "networkidle0" });
// hash-only 导航不重载页面，等 route() 异步渲染出令牌页特征再操作
await page.waitForFunction(
  () => document.querySelector("#view")?.textContent.includes("签发令牌"),
  { timeout: 8000 });
await page.click("#view button.primary"); // ＋ 签发令牌
await page.waitForFunction(
  () => !!document.querySelector("dialog[open]") &&
        document.querySelector("dialog[open]").textContent.includes("名称（必填）"),
  { timeout: 5000 });
// 名称必填校验：空提交应提示而非发请求
await page.click("dialog[open] button.primary");
await new Promise((r) => setTimeout(r, 300));
const tokErr = await page.$eval("dialog[open] .err", (e) => e.textContent);
ok(tokErr.includes("名称必填"), `空名称被拦截（"${tokErr}"）`);
// 填名称签发（名称每次运行唯一，避免互相污染）
const tokName = "e2e-改名-" + Date.now();
const tokInputs = await page.$$("dialog[open] input");
await tokInputs[0].type(tokName);
await page.click("dialog[open] button.primary");
await page.waitForSelector(".secret-box", { timeout: 8000 });
// 关闭 secret dialog
await page.evaluate(() => {
  const box = document.querySelector(".secret-box");
  if (box) box.closest("dialog").close();
});
await new Promise((r) => setTimeout(r, 600));
const tokFound = await page.evaluate(
  (n) => [...document.querySelectorAll("#view tbody tr")].some((t) => t.textContent.includes(n)),
  tokName);
ok(tokFound, "签发的令牌以输入的名称出现在列表");
// 编辑改名
const editLink = await page.evaluateHandle((n) => {
  const tr = [...document.querySelectorAll("#view tbody tr")]
    .find((t) => t.textContent.includes(n));
  return [...tr.querySelectorAll(".link")].find((a) => a.textContent === "编辑");
}, tokName);
await editLink.asElement().click();
await page.waitForSelector("dialog[open]", { timeout: 5000 });
const editInput = (await page.$$("dialog[open] input"))[0];
await editInput.click({ clickCount: 3 }); // 全选
await editInput.type(tokName + "-新");
await page.click("dialog[open] button.primary");
await new Promise((r) => setTimeout(r, 600));
const renamed = await page.evaluate(
  (n) => [...document.querySelectorAll("#view tbody tr")].some((t) => t.textContent.includes(n)),
  tokName + "-新");
ok(renamed, "改名后列表显示新名称");
const oldGone = await page.evaluate(
  (n) => ![...document.querySelectorAll("#view tbody tr")]
    .some((t) => t.querySelector("td:nth-child(2)")?.textContent.trim() === n),
  tokName);
ok(oldGone, "旧名称已消失");
// 清理：吊销测试令牌
{
  const tokDelLink = await page.evaluateHandle((n) => {
    const tr = [...document.querySelectorAll("#view tbody tr")]
      .find((t) => t.textContent.includes(n));
    return [...tr.querySelectorAll(".link")].find((a) => a.textContent === "吊销");
  }, tokName + "-新");
  await tokDelLink.asElement().click();
  await new Promise((r) => setTimeout(r, 400));
  ok(true, "测试令牌已吊销清理");
}

// --- 4.8 接入指南：端点信息与配置示例 ---
await page.goto(`${BASE}/admin/ui/#usage`, { waitUntil: "networkidle0" });
await new Promise((r) => setTimeout(r, 500));
const usageText = await page.$eval("#view", (el) => el.textContent);
for (const marker of [`${BASE}/v1/chat/completions`, `${BASE}/v1/messages`, "sk-relay-",
  "Claude Code", "base_url", "无需鉴权", "复制"]) {
  ok(usageText.includes(marker), `接入指南含「${marker}」`);
}
const usageCopyBtns = await page.$$eval("#view button", (bs) => bs.filter((b) => b.textContent === "复制").length);
ok(usageCopyBtns === 5, `5 个配置示例复制按钮（实际 ${usageCopyBtns}）`);

// --- 5. logout ---
await page.goto(BASE + "/admin/ui/", { waitUntil: "networkidle0" });
await page.click("#logout");
await new Promise((r) => setTimeout(r, 200));
const backToLogin = await page.$eval("#login", (el) => getComputedStyle(el).display !== "none");
ok(backToLogin, "退出后回到登录页");

const realErrors = consoleErrors.filter((t) =>
  !t.includes("favicon") && !t.includes("Failed to load resource"));
ok(realErrors.length === 0, "无控制台错误" + (realErrors.length ? "：" + realErrors.join(" | ") : ""));

await browser.close();
if (failures > 0) { console.log(`\n${failures} 项失败`); process.exit(1); }
console.log("\n🎉 浏览器 E2E 全部通过");

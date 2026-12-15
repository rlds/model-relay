// main.ts — model-relay 管理台（TypeScript 单页应用）。
// 页面：模型配置 / 令牌 / 请求日志 / 故障记录 / 统计·熔断；支持从 ~/.claude 导入。
import { api, ApiError, clearKey, getKey, isValidKey, normalizeKey, setKey,
  type BreakerStatus, type Channel, type FailureLog,
  type ImportReport, type Pool, type PoolStatus, type RequestLog, type SchedulerSnapshot, type SlotStatus, type StatsRow, type TimePoint, type Token,
  type StorageStats, type UsageStat, type UsageStatsResponse } from "./api";
import { clear, el, fmtTime, toast } from "./dom";

const loginBox = document.getElementById("login") as HTMLElement;
const mainBox = document.getElementById("main") as HTMLElement;
const view = document.getElementById("view") as HTMLElement;

// ---------- login ----------

async function tryLogin(key: string): Promise<boolean> {
  setKey(key);
  try {
    await api.get("/admin/stats");
    return true;
  } catch (e) {
    if (e instanceof ApiError && (e.status === 401 || e.status === 0)) {
      clearKey();
      return false;
    }
    return true; // server reachable with another hiccup → accept key
  }
}

function initLogin(): void {
  const form = document.getElementById("login") as HTMLFormElement;
  const input = document.getElementById("key") as HTMLInputElement;
  const err = document.getElementById("login-err") as HTMLElement;
  const submit = async (ev: Event): Promise<void> => {
    ev.preventDefault();
    err.textContent = "";
    const key = normalizeKey(input.value);
    if (key === "") {
      err.textContent = "请输入管理密钥";
      return;
    }
    if (!isValidKey(key)) {
      err.textContent = "密钥包含非法字符（仅允许可打印 ASCII），请重新复制";
      return;
    }
    if (await tryLogin(key)) {
      enter();
    } else {
      err.textContent = "密钥无效（401），请检查 data/admin.key";
    }
  };
  form.addEventListener("submit", (ev) => void submit(ev));
}

function enter(): void {
  loginBox.style.display = "none";
  mainBox.style.display = "";
  route();
}

function logout(): void {
  clearKey();
  mainBox.style.display = "none";
  loginBox.style.display = "";
}

// ---------- tabs / routing ----------

// 页面整合：同类功能合并到同一页（配置 / 日志 / 用量统计 / 运行状态 / 说明）
const TABS = ["logs", "config", "usage", "status", "docs"] as const;
type Tab = (typeof TABS)[number];

/** 自动刷新句柄：切页/重渲染前统一清理，避免定时器泄漏。 */
let autoRefreshTimers: number[] = [];
function clearAutoRefresh(): void {
  for (const t of autoRefreshTimers) window.clearInterval(t);
  autoRefreshTimers = [];
}
/** 注册自动刷新（仅在页面可见时执行，切走即清理）。 */
function autoRefresh(fn: () => void, sec = 10): void {
  const t = window.setInterval(() => {
    if (document.visibilityState === "visible") fn();
  }, sec * 1000);
  autoRefreshTimers.push(t);
}

/** 子页签选中状态（跨重渲染/自动刷新保持）。 */
const subTabState: Record<string, string> = {};

function currentTab(): Tab {
  const h = location.hash.replace("#", "");
  // 页面已按功能整合，旧地址（#requests/#stats/...）不再保留，
  // 未知 hash 一律回到「配置」页
  // 默认落地页：日志（最常用于分析请求与排查问题）
  return (TABS as readonly string[]).includes(h) ? (h as Tab) : "logs";
}

function route(): void {
  const tab = currentTab();
  document.querySelectorAll<HTMLAnchorElement>("#tabs a").forEach((a) => {
    a.classList.toggle("active", a.dataset.tab === tab);
  });
  // 顶栏页面标题（参考 mole 的 page-header）
  const titles: Record<Tab, [string, string]> = {
    config: ["配置", "模型配置与 API 令牌"],
    logs: ["日志", "请求记录与故障记录"],
    usage: ["用量统计", "令牌 / 模型配置 / 模型 维度"],
    status: ["运行状态", "配置统计 · 并发调度 · 熔断 · 存储"],
    docs: ["说明", "接入指南与路由调度说明"],
  };
  const [t1, t2] = titles[tab];
  const pt = document.getElementById("page-title");
  const ps = document.getElementById("page-sub");
  if (pt) pt.textContent = t1;
  if (ps) ps.textContent = t2;
  clearAutoRefresh();
  clear(view);
  const render: Record<Tab, () => Promise<void>> = {
    logs: renderLogsPage,
    config: renderConfigPage,
    usage: renderTokenStats,
    status: renderStatusPage,
    docs: renderDocsPage,
  };
  void render[tab]().catch((e: unknown) => {
    if (e instanceof ApiError && e.status === 401) { logout(); return; }
    view.append(el("p", { class: "err" }, String(e)));
  });
}

// ---------------- 整合后的页面 ----------------

/** 配置：模型配置 + 令牌（同类 CRUD 数据集中一页）。 */
async function renderConfigPage(): Promise<void> {
  const tabs = subTabs<string>([
    { id: "channels", label: "模型配置", render: paneTarget(() => renderChannels) },
    { id: "tokens", label: "API 令牌", render: paneTarget(() => renderTokens) },
    { id: "pools", label: "模型池", render: paneTarget(() => renderPools) },
  ], subTabState.config ?? "channels");
  subTabState.config = tabs.current();
  tabs.onChange((id) => { subTabState.config = id; });
  view.append(tabs.bar, tabs.panel);
}

/** 当前活动页的数据刷新器（自动刷新只重载数据，不重建筛选条件）。 */
let activeReloader: (() => void) | null = null;

/** 模型池筛选状态（页内保持；切页后回到全部）。 */
const poolFilterState = { channels: 0, tokens: 0 };

/** 日志：请求记录 + 故障记录（同类日志集中一页；新日志实时自动刷新）。 */
async function renderLogsPage(): Promise<void> {
  const pane = (render: (target: HTMLElement) => Promise<void>): (() => Node) => {
    const box = el("div", {});
    void render(box).catch((e) => {
      clear(box);
      box.append(el("p", { class: "err" }, String(e)));
    });
    return () => box;
  };
  const tabs = subTabs<string>([
    { id: "requests", label: "请求记录", render: pane((b) => renderRequests(b)) },
    { id: "volume", label: "分时请求量", render: pane((b) => renderRequestVolume(b)) },
    { id: "trend", label: "请求/失败趋势", render: pane((b) => renderTrend(b)) },
    { id: "failures", label: "故障记录", render: pane((b) => renderFailures(b)) },
  ], subTabState.logs ?? "requests");
  subTabState.logs = tabs.current();
  tabs.onChange((id) => { subTabState.logs = id; });
  view.append(tabs.bar, tabs.panel);
  // 实时：每 10s 重新加载当前列表（保持筛选条件与页码）
  autoRefresh(() => { activeReloader?.(); }, 10);
}

/** 运行状态：renderStats 自带「模型配置统计/并发调度/熔断器/存储去重」页签，
 *  实时自动刷新（保留当前页签）。 */
async function renderStatusPage(): Promise<void> {
  const box = el("div", {});
  view.append(box);
  await renderStats(box);
  autoRefresh(() => { void renderStats(box).catch(() => {}); }, 10);
}

/** 说明：接入指南 + 路由说明（同类文档集中一页）。 */
async function renderDocsPage(): Promise<void> {
  const tabs = subTabs<string>([
    { id: "usage", label: "接入指南", render: paneTarget(() => renderUsage) },
    { id: "routing", label: "路由与调度说明", render: paneTarget(() => renderRouting) },
  ], subTabState.docs ?? "usage");
  subTabState.docs = tabs.current();
  tabs.onChange((id) => { subTabState.docs = id; });
  view.append(tabs.bar, tabs.panel);
}

/** 把带 target 参数的页面渲染器包成子页签面板。 */
function paneTarget(getRenderer: () => (target?: HTMLElement) => Promise<void>): () => Node {
  const box = el("div", {});
  void getRenderer()(box).catch((e) => {
    clear(box);
    box.append(el("p", { class: "err" }, String(e)));
  });
  return () => box;
}

window.addEventListener("hashchange", () => { if (getKey()) route(); });

// ---------- shared widgets ----------

function card(title: string, ...children: Node[]): HTMLElement {
  return el("div", { class: "card" }, el("h3", {}, title), ...children);
}

function table(headers: string[], rows: HTMLElement[][]): HTMLElement {
  const thead = el("thead", {}, el("tr", {}, ...headers.map((h) => el("th", {}, h))));
  const tbody = el("tbody", {}, ...rows.map((cells) => el("tr", {}, ...cells)));
  // 宽表（配置/日志列多）在窄窗口下超出容器，包一层可横向滚动的外壳
  return el("div", { class: "table-wrap" }, el("table", {}, thead, tbody));
}

function pill(text: string, cls = ""): HTMLElement {
  return el("span", { class: `pill ${cls}` }, text);
}

/** 故障类型中文标签（未收录的原样显示）。 */
const KIND_LABELS: Record<string, string> = {
  connection: "连接失败",
  timeout: "超时",
  rate_limited: "限流",
  rate_limited_cloud: "云端限流",
  rate_limited_channel: "网关限流",
  spend_limit: "当日费用超额",
  http_5xx: "HTTP 5xx",
  auth: "认证失败",
  bad_request: "参数错误",
  http_error: "HTTP 错误",
  stream_error: "流中断",
  client_canceled: "客户端取消",
  convert_error: "转换失败",
  congested: "并发排队超时",
  circuit_opened: "熔断打开",
  circuit_recovered: "熔断恢复",
  circuit_probe_failed: "探测失败",
};

/** 并发槽位状态中文标签。 */
const SLOT_STATE_LABELS: Record<string, string> = {
  idle: "空闲",
  active: "有占用",
  busy: "满载",
  cooling: "限流冷却",
  tpm_wait: "TPM 配额等待",
};

/** 冷却原因 → 细化标签（限流冷却/限费冷却/故障退避）。 */
const COOL_REASON_LABELS: Record<string, string> = {
  rate_limited: "限流冷却",
  rate_limited_cloud: "云端限流冷却",
  rate_limited_channel: "网关限流冷却",
  spend_limit: "限费冷却",
  transient: "故障退避",
  cooldown: "冷却",
};

function slotStatePill(state: string, coolReason?: string): HTMLElement {
  const cls = { idle: "on", active: "src", busy: "off", cooling: "off", tpm_wait: "off" }[state] ?? "";
  const label = state === "cooling" && coolReason
    ? COOL_REASON_LABELS[coolReason] ?? SLOT_STATE_LABELS.cooling
    : SLOT_STATE_LABELS[state] ?? state;
  return pill(label, cls);
}

function kindLabel(kind: string): string {
  return KIND_LABELS[kind] ?? kind;
}

/** 「结果」列失败时的简短描述（限流/限费/超时…），无类型时回退"失败"。 */
const FAIL_BRIEF: Record<string, string> = {
  rate_limited: "限流",
  rate_limited_cloud: "云端限流",
  rate_limited_channel: "网关限流",
  spend_limit: "限费",
  congested: "排队超时",
  timeout: "超时",
  connection: "连接失败",
  auth: "认证失败",
  bad_request: "参数错误",
  http_5xx: "上游 5xx",
  http_error: "上游错误",
  stream_error: "流中断",
  client_canceled: "客户端取消",
  convert_error: "转换失败",
  circuit_open: "熔断全开",
  unauthorized: "鉴权失败",
};

/** 请求记录结果列：成功=成功；失败=简短原因（title 里是完整错误原文）。 */
function resultPill(l: RequestLog): HTMLElement {
  if (l.status === "success") return pill("成功", "on");
  const brief = l.failure_kind ? FAIL_BRIEF[l.failure_kind] ?? l.failure_kind : "";
  return pill(brief ? "失败·" + brief : "失败", "off");
}

/** 用一批节点原子替换容器内容（先构建 fragment 再一次性替换，
 * 避免"先清空后填充"造成的空白闪烁）。 */
function replaceContent(el: HTMLElement, nodes: Node[]): void {
  const frag = document.createDocumentFragment();
  for (const n of nodes) frag.append(n);
  el.replaceChildren(frag);
}

/** 原子替换并保持滚动位置（自动刷新不跳位、不闪动）。 */
function replaceContentKeepScroll(el: HTMLElement, nodes: Node[]): void {
  const y = window.scrollY;
  replaceContent(el, nodes);
  if (window.scrollY !== y) window.scrollTo({ top: y });
}

/** 内容签名缓存：自动刷新时若数据未变化则跳过重建（消除闪烁）。 */
const contentSig = new WeakMap<HTMLElement, string>();
function unchanged(el: HTMLElement, sig: string): boolean {
  if (contentSig.get(el) === sig) return true;
  contentSig.set(el, sig);
  return false;
}

/** 页面内子 tab：一次只渲染一个面板，避免所有表格平铺。
 *  items = [{id, label, render}]；切换时只重建面板容器。 */
function subTabs<T extends string>(items: { id: T; label: string; render: () => Node }[],
  initial: T): {
  bar: HTMLElement; panel: HTMLElement;
  current: () => T;
  onChange: (cb: (id: T) => void) => void;
  redraw: () => void;
} {
  let current: T = initial;
  const listeners: ((id: T) => void)[] = [];
  const bar = el("div", { class: "sub-tabs" });
  const panel = el("div", { class: "sub-panel" });
  const draw = (): void => {
    clear(bar);
    for (const it of items) {
      bar.append(el("a", {
        class: it.id === current ? "active" : "",
        href: "javascript:void(0)",
        onclick: () => {
          if (current === it.id) return;
          current = it.id; draw();
          for (const cb of listeners) cb(current);
        },
      }, it.label));
    }
    clear(panel);
    const it = items.find((x) => x.id === current) ?? items[0];
    panel.append(it.render());
  };
  draw();
  return {
    bar, panel,
    current: () => current,
    onChange: (cb) => { listeners.push(cb); },
    /** 只重绘当前面板（数据刷新用）——不重建页签，避免选中态跳回第一项。 */
    redraw: () => {
      const it = items.find((x) => x.id === current) ?? items[0];
      replaceContent(panel, [it.render()]);
    },
  };
}

function enabledPill(on: boolean): HTMLElement {
  return on ? pill("启用", "on") : pill("停用", "off");
}

// ---------- channels ----------

async function renderChannels(target: HTMLElement = view): Promise<void> {
  const [{ channels }, { pools }] = await Promise.all([
    api.get<{ channels: Channel[] }>("/admin/channels"),
    api.get<{ pools: Pool[] }>("/admin/pools"),
  ]);
  const poolNames = new Map(pools.map((p) => [p.id, p.name]));
  const defaults = pools.find((p) => p.is_default);
  const matchPool = (c: Channel): boolean => {
    if (poolFilterState.channels <= 0) return true;
    const pid = c.pool_id || defaults?.id || 0;
    return pid === poolFilterState.channels;
  };
  const shown = channels.filter(matchPool);
  clear(target); // render 函数可能被 route() 之外直接调用（保存/导入/启停后刷新），必须自清理

  const importBtn = el("button", {
    class: "mini",
    onclick: () => void doImport(),
  }, "从 ~/.claude 导入");
  const newBtn = el("button", {
    class: "mini primary",
    onclick: () => void channelDialog(null, renderChannels, pools),
  }, "＋ 新建模型配置");
  const poolSel = el("select", { class: "cfg-input pool-filter", title: "按模型池筛选" },
    el("option", { value: "0" }, "全部模型池"),
    ...pools.map((p) => el("option", { value: String(p.id) }, p.is_default ? `${p.name}（默认）` : p.name)),
  ) as HTMLSelectElement;
  poolSel.value = String(poolFilterState.channels);
  poolSel.addEventListener("change", () => {
    poolFilterState.channels = Number(poolSel.value || 0);
    void renderChannels(target);
  });

  target.append(card("模型配置",
    el("div", { class: "row" },
      el("span", { class: "muted" }, "模型配置 = 供应商 + 接口地址 + 密钥 + 一组等价模型；同一模型可配多个配置互为故障切换"),
      el("span", { class: "spacer" }), poolSel, importBtn, newBtn),
    table(
      ["ID", "名称", "模型池", "供应商", "模型（同配置内等价）", "接口地址", "优先级", "权重", "密钥", "来源", "状态", "操作"],
      shown.map((c) => {
        const models = c.models.length ? c.models : (c.model_name ? [c.model_name] : []);
        return [
          el("td", { class: "num dim" }, String(c.id)),
          el("td", { class: "primary" }, c.name),
          el("td", {}, poolNames.get(c.pool_id || defaults?.id || 0) ?? "—"),
          el("td", {}, c.provider),
          el("td", { class: "cell-models" },
            models.length
              ? el("div", { class: "model-chips" }, ...models.map((m) => el("span", { class: "model-chip" }, m)))
              : el("span", { class: "muted" }, "—"),
            c.aliases.length ? el("div", { class: "cell-note" }, "别名: " + c.aliases.join(", ")) : null),
          el("td", { class: "cell-endpoint", title: c.endpoint }, c.endpoint || "—"),
          el("td", { class: "num" }, String(c.priority)),
          el("td", { class: "num" }, String(c.weight)),
          el("td", {}, c.api_key_set ? pill("已设") : pill("未设", "off")),
          el("td", {}, c.source.startsWith("claude") ? pill(c.source, "src") : c.source),
          el("td", {}, enabledPill(c.enabled)),
          el("td", { class: "actions" },
            el("span", { class: "link", onclick: () => void testChannel(c) }, "测试"),
            el("span", { class: "link", onclick: () => void toggleChannel(c) }, c.enabled ? "停用" : "启用"),
            el("span", { class: "link", onclick: () => void channelDialog(c, renderChannels, pools) }, "编辑"),
            el("span", { class: "link", onclick: () => void deleteChannel(c) }, "删除")),
        ];
      }),
    )));
}

async function doImport(): Promise<void> {
  if (!confirm("手动单次导入：扫描 ~/.claude/settings*.json，按配置名创建/更新记录入库。\n同名配置的端点/密钥/模型以配置文件为准，手工补充的模型会保留（并集）。\n\n继续导入？")) return;
  try {
    const rep = await api.post<ImportReport>("/admin/import/claude");
    toast(`导入完成：新建 ${rep.created.length}，更新 ${rep.updated.length}，跳过 ${rep.skipped.length}`, "ok");
    void renderChannels();
  } catch (e) {
    toast(String(e), "err");
  }
}

async function testChannel(c: Channel): Promise<void> {
  toast(`测试 ${c.name} …`);
  try {
    const r = await api.post<{ ok: boolean; kind?: string; detail?: string; duration_ms: number }>(
      `/admin/channels/${c.id}/test`);
    if (r.ok) toast(`${c.name} 连通正常（${r.duration_ms}ms）`, "ok");
    else toast(`${c.name} 失败：${r.kind} ${r.detail ?? ""}`, "err");
  } catch (e) {
    toast(String(e), "err");
  }
}

async function toggleChannel(c: Channel): Promise<void> {
  try {
    await api.put(`/admin/channels/${c.id}`, { enabled: !c.enabled });
    void renderChannels();
  } catch (e) { toast(String(e), "err"); }
}

async function deleteChannel(c: Channel): Promise<void> {
  if (!window.confirm(`删除模型配置「${c.name}」？`)) return;
  try {
    await api.del(`/admin/channels/${c.id}`);
    toast(`已删除 ${c.name}`, "ok");
    void renderChannels();
  } catch (e) { toast(String(e), "err"); }
}

function channelDialog(existing: Channel | null, refresh: () => Promise<void>, pools: Pool[] = []): void {
  const dlg = el("dialog", { class: "cfg-dialog" });

  // —— 表单字段构造（dsh 供应商编辑卡风格：分组 + 标签在左/上，说明为辅助文字）
  const field = (label: string, control: HTMLElement, hint?: string): HTMLElement =>
    el("div", { class: "cfg-field" },
      el("div", { class: "cfg-field-label" }, label),
      control,
      hint ? el("div", { class: "cfg-field-hint" }, hint) : null);

  const textInput = (name: string, value: string, placeholder = "", type = "text"): HTMLInputElement =>
    el("input", { name, value, placeholder, type, class: "cfg-input" } as Record<string, string>) as HTMLInputElement;
  const numInput = (name: string, value: number, hintTitle = ""): HTMLInputElement =>
    el("input", { name, type: "number", value: String(value), title: hintTitle, class: "cfg-input num" } as Record<string, string>) as HTMLInputElement;

  const providerSel = el("select", { name: "provider", class: "cfg-input" },
    el("option", { value: "custom" }, "custom（OpenAI 兼容网关，需填地址）"),
    el("option", { value: "openai" }, "openai（官方，默认地址）"),
    el("option", { value: "anthropic" }, "anthropic（官方/兼容，默认地址）"),
    el("option", { value: "local" }, "local（本地 OpenAI 兼容服务）"),
  ) as HTMLSelectElement;
  providerSel.value = existing?.provider ?? "custom";

  const enabledChk = el("input", { type: "checkbox", name: "enabled" } as Record<string, string>) as HTMLInputElement;
  enabledChk.checked = existing ? existing.enabled : true;

  // —— 模型池：配置归属池；令牌只能路由到所属池内的配置
  const defaultPool = pools.find((p) => p.is_default);
  const poolSel = el("select", { name: "pool_id", class: "cfg-input" },
    ...pools.map((p) => el("option", { value: String(p.id) }, p.is_default ? `${p.name}（默认）` : p.name)),
  ) as HTMLSelectElement;
  poolSel.value = String(existing?.pool_id || defaultPool?.id || pools[0]?.id || 0);

  // —— 模型容量（可选 JSON）：按模型登记上下文窗口/最大输出
  const capIn = el("textarea", {
    name: "model_capacities", class: "cfg-input", rows: "3",
    placeholder: '{"model-name":{"context_window":200000,"max_tokens":8192}}',
  } as Record<string, string>) as HTMLTextAreaElement;
  capIn.value = existing?.model_capacities && Object.keys(existing.model_capacities).length
    ? JSON.stringify(existing.model_capacities)
    : "";

  // —— 模型列表编辑器（所有模型等价；首个模型即兼容字段 model_name）
  const models: string[] = existing
    ? (existing.models.length ? [...existing.models] : (existing.model_name ? [existing.model_name] : []))
    : [];
  const modelList = el("div", { class: "cfg-models" });
  const renderModels = (): void => {
    clear(modelList);
    if (models.length === 0) {
      modelList.append(el("div", { class: "cfg-models-empty muted" }, "还没有模型，点击下方「添加模型」"));
    }
    models.forEach((m, i) => {
      const inp = textInput("", m, "模型名，如 deepseek-v4.1-flash", "text");
      inp.addEventListener("input", () => { models[i] = inp.value.trim(); });
      modelList.append(el("div", { class: "cfg-model-row" },
        el("span", { class: "cfg-model-idx" }, String(i + 1)),
        inp,
        el("button", {
          type: "button", class: "mini", title: "移除该模型",
          onclick: () => { models.splice(i, 1); renderModels(); },
        }, "移除")));
    });
  };
  renderModels();

  // —— 密钥输入（已设置时显示状态点；留空=保留）
  const keyStatus = existing?.api_key_set
    ? el("span", { class: "cred-dot ok", title: "已配置密钥" })
    : el("span", { class: "cred-dot missing", title: "未配置密钥" });

  const form = el("div", { class: "cfg-form" },
    // 基本信息
    el("section", { class: "cfg-sec" },
      el("h4", { class: "cfg-sec-title" }, "基本信息"),
      field("配置名称", textInput("name", existing?.name ?? "", "e.g. ddmc-airouter-admin")),
      field("供应商类型", providerSel, "决定下游协议与默认接口地址；custom/local 需填写接口地址"),
      field("模型池", poolSel, "令牌只能路由到所属池内的配置；不同池的配置/令牌互不串源"),
      field("启用", el("label", { class: "cfg-switch" }, enabledChk, el("span", {}, "启用后参与请求路由")))),
    // 连接
    el("section", { class: "cfg-sec" },
      el("h4", { class: "cfg-sec-title" }, "连接与认证"),
      field("接口地址", textInput("endpoint", existing?.endpoint ?? "", "https://host/v1（官方供应商可留空）"),
        "请求实际发送到该地址；openai/anthropic 留空使用官方默认"),
      field("API 密钥",
        el("div", { class: "cfg-key-row" }, keyStatus,
          (() => {
            const k = textInput("api_key", "", existing?.api_key_set ? "留空=保留原密钥，输入 - 可清除" : "sk-…", "password");
            return k;
          })()),
        "密钥只保存在本机 SQLite；日志与详情中完整保留（用于排查）"),
      field("超时（秒）", numInput("timeout_sec", existing?.timeout_sec ?? 0), "0 = 使用服务端默认超时")),
    // 模型
    el("section", { class: "cfg-sec" },
      el("h4", { class: "cfg-sec-title" }, "模型"),
      el("p", { class: "cfg-sec-desc" },
        "这是该配置下可访问的模型集合。", el("b", {}, "同一配置内的模型彼此等价"),
        "：请求哪个模型就原样发送哪个，不存在「主模型 / 上游模型」之分。"),
      modelList,
      el("button", { type: "button", class: "mini", onclick: () => { models.push(""); renderModels(); } }, "＋ 添加模型")),
    // 高级
    el("section", { class: "cfg-sec" },
      el("h4", { class: "cfg-sec-title" }, "高级（可选）"),
      el("div", { class: "cfg-grid-2" },
        field("优先级", numInput("priority", existing?.priority ?? 0), "越大越优先；同层按权重分摊"),
        field("权重", numInput("weight", existing?.weight ?? 1), "同优先级内的负载权重（≥1）"),
        field("TPM/分钟", numInput("tpm_limit", existing?.tpm_limit ?? 0), "该配置该模型每分钟请求上限；0=按服务端 default_tpm 自动升降"),
        field("输出上限", numInput("max_tokens", existing?.max_tokens ?? 0), "跨协议转换时的默认 max_tokens；0=32768"),
        field("上下文窗口", numInput("context_window", existing?.context_window ?? 0), "渠道级上下文窗口（0=未登记）；Codex 元数据端点优先用下方按模型容量")),
      field("模型容量（JSON，可选）", capIn, "按模型登记 {\"模型名\":{\"context_window\":…,\"max_tokens\":…}}；留空=未登记")),
    el("p", { class: "err cfg-err" }));

  const save = async (): Promise<void> => {
    const get = (n: string): string => {
      const i = form.querySelector<HTMLInputElement>(`[name=${n}]`);
      return i ? i.value.trim() : "";
    };
    // 收集模型（去空去重，保持顺序）
    const finalModels: string[] = [];
    for (const m of models) {
      const t = m.trim();
      if (t && !finalModels.includes(t)) finalModels.push(t);
    }
    const errBox = form.querySelector(".cfg-err") as HTMLElement;
    if (!get("name")) { errBox.textContent = "请填写配置名称"; return; }
    if (finalModels.length === 0) { errBox.textContent = "至少添加一个模型"; return; }
    let capacities: Record<string, unknown> = {};
    const capRaw = get("model_capacities");
    if (capRaw) {
      try {
        const parsed = JSON.parse(capRaw);
        if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error("not object");
        capacities = parsed as Record<string, unknown>;
      } catch {
        errBox.textContent = "模型容量 JSON 无效：应为 {\"模型名\":{\"context_window\":数字,\"max_tokens\":数字}}";
        return;
      }
    }
    const body: Record<string, unknown> = {
      name: get("name"),
      provider: providerSel.value,
      endpoint: get("endpoint"),
      models: finalModels,
      pool_id: Number(poolSel.value || 0),
      context_window: Number(get("context_window") || 0),
      model_capacities: capacities,
      // model_name 不再由界面输入：后端归一为模型列表首个（兼容字段）
      priority: Number(get("priority") || 0),
      weight: Number(get("weight") || 1),
      timeout_sec: Number(get("timeout_sec") || 0),
      tpm_limit: Number(get("tpm_limit") || 0),
      max_tokens: Number(get("max_tokens") || 0),
      enabled: enabledChk.checked,
    };
    const apiKey = get("api_key");
    if (apiKey !== "") body.api_key = apiKey;
    try {
      if (existing) await api.put(`/admin/channels/${existing.id}`, body);
      else await api.post("/admin/channels", body);
      dlg.close();
      toast("已保存模型配置", "ok");
      void refresh();
    } catch (e) {
      errBox.textContent = String(e);
    }
  };

  dlg.append(
    el("div", { class: "cfg-head" },
      el("div", {},
        el("h3", {}, existing ? `编辑模型配置 #${existing.id}` : "新建模型配置"),
        el("p", { class: "cfg-sub" },
          existing
            ? "修改供应商/地址/密钥或增减模型；所有模型等价"
            : "添加一组可访问的模型：供应商 + 接口地址 + 密钥 + 模型列表")),
      el("button", { class: "mini", onclick: () => dlg.close() }, "关闭")),
    el("div", { class: "cfg-body" }, form),
    el("div", { class: "cfg-foot" },
      el("span", { class: "muted" }, existing ? `ID #${existing.id} · ${existing.source}` : "保存后立即可用于请求路由"),
      el("span", { class: "spacer" }),
      el("button", { onclick: () => dlg.close() }, "取消"),
      el("button", { class: "primary", onclick: () => void save() }, "保存")));
  document.body.append(dlg);
  dlg.addEventListener("close", () => dlg.remove());
  dlg.showModal();
}

// ---------- tokens ----------

/** 过期时间展示：永久 / 已过期 / 剩余 N 天（悬停显示绝对时间）。 */
function fmtExpires(exp: string): { text: string; tone: string } {
  if (!exp) return { text: "永久", tone: "dim" };
  const t = new Date(exp);
  if (isNaN(t.getTime())) return { text: exp, tone: "dim" };
  const ms = t.getTime() - Date.now();
  if (ms <= 0) return { text: "已过期", tone: "t-err" };
  const days = Math.ceil(ms / 86400000);
  if (days <= 3) return { text: `剩余 ${days} 天`, tone: "t-warn" };
  if (days <= 30) return { text: `剩余 ${days} 天`, tone: "dim" };
  return { text: fmtTime(exp).slice(0, 10), tone: "dim" };
}

async function renderTokens(target: HTMLElement = view): Promise<void> {
  const [{ tokens }, { pools }] = await Promise.all([
    api.get<{ tokens: Token[] }>("/admin/tokens"),
    api.get<{ pools: Pool[] }>("/admin/pools"),
  ]);
  const poolNames = new Map(pools.map((p) => [p.id, p.name]));
  const defaults = pools.find((p) => p.is_default);
  const shown = tokens.filter((t) => {
    if (poolFilterState.tokens <= 0) return true;
    return (t.pool_id || defaults?.id || 0) === poolFilterState.tokens;
  });
  clear(target);

  const enabled = tokens.filter((t) => t.enabled).length;
  const used = tokens.filter((t) => !!t.last_used_at).length;
  const expiring = tokens.filter((t) => {
    if (!t.expires_at) return false;
    const ms = new Date(t.expires_at).getTime() - Date.now();
    return ms > 0 && ms < 7 * 86400000;
  }).length;

  const issue = el("button", {
    class: "mini primary",
    onclick: () => tokenDialog(null, pools),
  }, "＋ 签发令牌");
  const poolSel = el("select", { class: "cfg-input pool-filter", title: "按模型池筛选" },
    el("option", { value: "0" }, "全部模型池"),
    ...pools.map((p) => el("option", { value: String(p.id) }, p.is_default ? `${p.name}（默认）` : p.name)),
  ) as HTMLSelectElement;
  poolSel.value = String(poolFilterState.tokens);
  poolSel.addEventListener("change", () => {
    poolFilterState.tokens = Number(poolSel.value || 0);
    void renderTokens(target);
  });

  target.append(card("API 令牌（对外鉴权）",
    el("div", { class: "row" },
      el("span", { class: "muted" }, "令牌 = 调用方凭证：控制允许的模型、切换方式与有效期；签发后密钥仅展示一次"),
      el("span", { class: "spacer" }), poolSel, issue),
    kpiRow(
      kpi("令牌总数", String(tokens.length), "已签发", "mute"),
      kpi("启用中", String(enabled), `停用 ${tokens.length - enabled}`, enabled ? "ok" : "warn"),
      kpi("最近使用", String(used), "有调用记录的令牌", "mute"),
      kpi("7 天内过期", String(expiring), expiring ? "需续期" : "无", expiring ? "warn" : "ok"),
    ),
    el("div", { class: "table-wrap" }, table(
      ["ID", "名称", "模型池", "密钥前缀", "允许模型", "切换方式", "有效期", "最近使用", "状态", "操作"],
      shown.map((t) => {
        const exp = fmtExpires(t.expires_at);
        return [
          el("td", { class: "num dim" }, String(t.id)),
          el("td", { class: "primary" }, t.name),
          el("td", {}, poolNames.get(t.pool_id || defaults?.id || 0) ?? "—"),
          el("td", {}, el("code", { class: "key-prefix" }, (t.key_prefix || "").replace(/…+$/, "") + "…")),
          el("td", { class: "cell-models" },
            t.allowed_models.length
              ? el("div", { class: "model-chips" }, ...t.allowed_models.map((m) => el("span", { class: "model-chip" }, m)))
              : el("span", { class: "chip-all" }, "全部模型")),
          el("td", {}, routeModeLabel(t.route_mode)),
          el("td", { class: exp.tone, title: t.expires_at || "" }, exp.text),
          el("td", { class: "dim" }, t.last_used_at ? fmtTime(t.last_used_at) : "—"),
          el("td", {}, enabledPill(t.enabled)),
          el("td", { class: "actions" },
            el("span", { class: "link", onclick: () => tokenDialog(t, pools) }, "编辑"),
            el("span", { class: "link", onclick: () => void toggleToken(t) }, t.enabled ? "停用" : "启用"),
            el("span", { class: "link", onclick: () => void deleteToken(t) }, "吊销")),
        ];
      }),
    ))));
}

// routeModeLabel 模型配置/模型切换方式的展示名。
function routeModeLabel(m: string): string {
  if (m === "failover") return "配置不可用才切";
  if (m === "any") return "全配置全模型";
  return "自动切换";
}

// tokenDialog 签发/编辑令牌：卡片式布局（与模型配置编辑一致）——
// 基本信息 / 访问范围 / 有效期 三个分组，底部固定操作条。
function tokenDialog(existing: Token | null, pools: Pool[] = []): void {
  const dlg = el("dialog", { class: "cfg-dialog" });

  const field = (label: string, control: HTMLElement, hint?: string): HTMLElement =>
    el("div", { class: "cfg-field" },
      el("div", { class: "cfg-field-label" }, label),
      control,
      hint ? el("div", { class: "cfg-field-hint" }, hint) : null);

  const nameIn = el("input", {
    name: "name", value: existing?.name ?? "", placeholder: "调用方名称，如 chess-server / claude-code",
    class: "cfg-input",
  } as Record<string, string>) as HTMLInputElement;

  const defaultPool = pools.find((p) => p.is_default);
  const poolSel = el("select", { name: "pool_id", class: "cfg-input" },
    ...pools.map((p) => el("option", { value: String(p.id) }, p.is_default ? `${p.name}（默认）` : p.name)),
  ) as HTMLSelectElement;
  poolSel.value = String(existing?.pool_id || defaultPool?.id || pools[0]?.id || 0);

  const modeSel = el("select", { name: "route_mode", class: "cfg-input" },
    el("option", { value: "auto" }, "自动切换（负载分摊 + 故障切换）"),
    el("option", { value: "failover" }, "模型配置不可用时才切换（固定最高优先级）"),
    el("option", { value: "any" }, "全配置全模型（所有启用配置任意切换）"),
  ) as HTMLSelectElement;
  modeSel.value = existing?.route_mode && ["auto", "failover", "any"].includes(existing.route_mode)
    ? existing.route_mode : "auto";

  // 允许模型：空 = 全部；输入逗号分隔
  const modelsIn = el("input", {
    name: "allowed_models", value: existing?.allowed_models.join(", ") ?? "",
    placeholder: "留空 = 全部模型（逗号分隔多个）", class: "cfg-input",
  } as Record<string, string>) as HTMLInputElement;

  const forever = el("input", { type: "checkbox", name: "forever" } as Record<string, string>) as HTMLInputElement;
  const expIn = el("input", { name: "expires_at", type: "datetime-local", class: "cfg-input" } as Record<string, string>) as HTMLInputElement;
  if (existing?.expires_at) {
    const d = new Date(existing.expires_at);
    if (!isNaN(d.getTime())) {
      const pad = (n: number): string => String(n).padStart(2, "0");
      expIn.value = `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
    }
  } else {
    forever.checked = true;
  }
  const syncExp = (): void => { expIn.disabled = forever.checked; };
  forever.addEventListener("change", syncExp);
  syncExp();

  const err = el("p", { class: "err cfg-err" });

  const save = async (): Promise<void> => {
    err.textContent = "";
    const name = nameIn.value.trim();
    if (!name) {
      err.textContent = "请填写令牌名称（用于标识调用方）";
      return;
    }
    // datetime-local → RFC3339（本地时区）
    let expires = "";
    if (!forever.checked && expIn.value) {
      const d = new Date(expIn.value);
      if (!isNaN(d.getTime())) expires = d.toISOString();
    }
    const body: Record<string, unknown> = {
      name,
      allowed_models: modelsIn.value.split(",").map((s) => s.trim()).filter(Boolean),
      route_mode: modeSel.value,
      expires_at: expires,
      pool_id: Number(poolSel.value || 0),
    };
    try {
      if (existing) {
        await api.put(`/admin/tokens/${existing.id}`, body);
        dlg.close();
        toast("令牌已更新", "ok");
        void renderTokens();
      } else {
        const r = await api.post<{ secret: string }>("/admin/tokens", body);
        dlg.close();
        secretDialog(r.secret);
        void renderTokens();
      }
    } catch (e) {
      err.textContent = String(e);
    }
  };

  const form = el("div", { class: "cfg-form" },
    el("section", { class: "cfg-sec" },
      el("h4", { class: "cfg-sec-title" }, "基本信息"),
      field("令牌名称", nameIn, "标识调用方（如 chess-server / claude-code / dsh）"),
      field("模型池", poolSel, "令牌只能路由到该池内的模型配置；不同池互不串源"),
      field("切换方式", modeSel, "auto = 同优先级按权重分摊、故障切换；failover = 固定最高优先级；any = 全配置全模型")),
    el("section", { class: "cfg-sec" },
      el("h4", { class: "cfg-sec-title" }, "访问范围"),
      field("允许模型", modelsIn, "留空 = 允许全部模型；填写后仅这些模型可通过该令牌访问")),
    el("section", { class: "cfg-sec" },
      el("h4", { class: "cfg-sec-title" }, "有效期"),
      field("过期时间",
        el("div", { class: "cfg-exp-row" },
          el("label", { class: "cfg-switch" }, forever, el("span", {}, "永久有效")),
          expIn),
        "到期后令牌自动失效；编辑时可续期")),
    err);

  dlg.append(
    el("div", { class: "cfg-head" },
      el("div", {},
        el("h3", {}, existing ? `编辑令牌 #${existing.id}` : "签发 API 令牌"),
        el("p", { class: "cfg-sub" },
          existing
            ? `密钥前缀 ${(existing.key_prefix || "").replace(/…+$/, "")}…（完整密钥不可查看）`
            : "签发后完整密钥仅展示一次，请立即保存")),
      el("button", { class: "mini", onclick: () => dlg.close() }, "关闭")),
    el("div", { class: "cfg-body" }, form),
    el("div", { class: "cfg-foot" },
      el("span", { class: "muted" }, existing ? `创建于 ${fmtTime(existing.created_at)}` : "保存后立即生效"),
      el("span", { class: "spacer" }),
      el("button", { onclick: () => dlg.close() }, "取消"),
      el("button", { class: "primary", onclick: () => void save() }, existing ? "保存" : "签发")));
  document.body.append(dlg);
  dlg.addEventListener("close", () => dlg.remove());
  dlg.showModal();
}

function secretDialog(secret: string): void {
  const dlg = el("dialog", { class: "cfg-dialog secret-dialog" });
  const copy = (): void => {
    void navigator.clipboard.writeText(secret).then(
      () => toast("已复制到剪贴板", "ok"),
      () => toast("复制失败，请手动选择复制", "err"));
  };
  dlg.append(
    el("div", { class: "cfg-head" },
      el("div", {},
        el("h3", {}, "令牌已签发"),
        el("p", { class: "cfg-sub" }, "完整密钥仅显示这一次，请立即复制保存")),
      el("span", { class: "secret-warn" }, "仅显示一次")),
    el("div", { class: "cfg-body" },
      el("div", { class: "secret-box" }, el("code", {}, secret)),
      el("p", { class: "cfg-field-hint" },
        "使用方式：请求头 ", el("code", {}, "Authorization: Bearer " + secret.slice(0, 12) + "…"),
        "（Anthropic 入口也支持 ", el("code", {}, "x-api-key"), "）")),
    el("div", { class: "cfg-foot" },
      el("span", { class: "spacer" }),
      el("button", { onclick: () => dlg.close() }, "关闭"),
      el("button", { class: "primary", onclick: copy }, "复制密钥")));
  document.body.append(dlg);
  dlg.addEventListener("close", () => dlg.remove());
  dlg.showModal();
}

async function toggleToken(t: Token): Promise<void> {
  try {
    await api.put(`/admin/tokens/${t.id}`, { enabled: !t.enabled });
    void renderTokens();
  } catch (e) { toast(String(e), "err"); }
}

async function deleteToken(t: Token): Promise<void> {
  if (!window.confirm(`吊销令牌「${t.name}」？调用方将立即失效。`)) return;
  try {
    await api.del(`/admin/tokens/${t.id}`);
    void renderTokens();
  } catch (e) { toast(String(e), "err"); }
}

// ---------- 模型池 ----------

async function renderPools(target: HTMLElement = view): Promise<void> {
  const { pools } = await api.get<{ pools: Pool[] }>("/admin/pools");
  clear(target);
  const createBtn = el("button", { class: "mini primary", onclick: () => void createPool() }, "＋ 新建模型池");
  target.append(card("模型池（隔离集合）",
    el("div", { class: "row" },
      el("span", { class: "muted" },
        "模型池 = 一组模型配置 + API 令牌的隔离集合；令牌只能路由到所属池内的配置。",
        "默认池兼容全部历史数据，不可删除；仍被配置/令牌引用的池不可删除。"),
      el("span", { class: "spacer" }), createBtn),
    table(["ID", "名称", "说明", "模型配置", "令牌", "类型", "创建时间", "操作"],
      pools.map((p) => [
        el("td", { class: "num dim" }, String(p.id)),
        el("td", { class: "primary" }, p.name),
        el("td", { class: "dim" }, p.description || "—"),
        el("td", { class: "num" }, String(p.channel_count)),
        el("td", { class: "num" }, String(p.token_count)),
        el("td", {}, p.is_default ? pill("默认池", "on") : pill("自定义", "off")),
        el("td", { class: "dim" }, fmtTime(p.created_at)),
        el("td", { class: "actions" },
          el("span", { class: "link", onclick: () => void renamePool(p) }, "编辑"),
          p.is_default ? null : el("span", { class: "link", onclick: () => void deletePool(p) }, "删除")),
      ]))));
}

async function createPool(): Promise<void> {
  const name = window.prompt("模型池名称（唯一）")?.trim();
  if (!name) return;
  const description = window.prompt("说明（可选，直接确定即可）") ?? "";
  try {
    await api.post("/admin/pools", { name, description });
    toast(`已创建模型池 ${name}`, "ok");
    void renderPools();
  } catch (e) { toast(String(e), "err"); }
}

async function renamePool(p: Pool): Promise<void> {
  const name = window.prompt("模型池名称", p.name)?.trim();
  if (!name || name === p.name) return;
  const description = window.prompt("说明", p.description) ?? p.description;
  try {
    await api.put(`/admin/pools/${p.id}`, { name, description });
    toast("模型池已更新", "ok");
    void renderPools();
  } catch (e) { toast(String(e), "err"); }
}

async function deletePool(p: Pool): Promise<void> {
  if (!window.confirm(`删除模型池「${p.name}」？（仍被模型配置/令牌引用时会被拒绝）`)) return;
  try {
    await api.del(`/admin/pools/${p.id}`);
    toast(`已删除 ${p.name}`, "ok");
    void renderPools();
  } catch (e) { toast(String(e), "err"); }
}

// ---------- request logs ----------

// pagerRow 分页条：总数 + 页码 + 首页/上一页/下一页/末页（onGo 传新行偏移）。
function pagerRow(total: number, offset: number, pageSize: number, onGo: (off: number) => void): HTMLElement {
  const size = Math.max(1, pageSize);
  const page = Math.floor(offset / size) + 1;
  const pages = Math.max(1, Math.ceil(total / size));
  const btn = (label: string, target: number, disabled: boolean): HTMLElement =>
    el("button", { class: "mini", disabled, onclick: () => onGo((target - 1) * size) }, label);
  return el("div", { class: "pager" },
    el("span", { class: "pager-info" }, `共 ${fmtNum(total)} 条 · 第 ${page}/${pages} 页`),
    el("span", { class: "spacer" }),
    btn("首页", 1, page <= 1),
    btn("上一页", page - 1, page <= 1),
    el("span", { class: "page-no" }, String(page)),
    btn("下一页", page + 1, page >= pages),
    btn("末页", pages, page >= pages));
}

/** 打开记录详情（前向声明）。 */
let openLogDetail: (id: number) => void = () => {};

// ---------- 统计曲线（自绘 SVG，无第三方图表库） ----------

const pad2 = (n: number): string => String(n).padStart(2, "0");

interface CurveSeries {
  label: string;
  color: string;
  values: number[];
  axis?: "left" | "right";
  type?: "line" | "bar";
}

/** SVG 命名空间元素构造：el() 走 HTML 文档，直接建 svg 子节点会失败。 */
function svgEl<K extends keyof SVGElementTagNameMap>(
  tag: K,
  attrs: Record<string, string | number> = {},
  ...children: (Node | string)[]
): SVGElementTagNameMap[K] {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, String(v));
  for (const c of children) node.append(c instanceof Node ? c : document.createTextNode(String(c)));
  return node;
}

/** 取「好看」的坐标轴上限（1/2/2.5/5/10 × 10^n）。 */
function niceMax(v: number): number {
  if (!Number.isFinite(v) || v <= 0) return 1;
  const mag = Math.pow(10, Math.floor(Math.log10(v)));
  for (const m of [1, 2, 2.5, 5, 10]) {
    if (m * mag >= v) return m * mag;
  }
  return 10 * mag;
}

/** 把 timeseries 点按池展开成曲线序列（与服务端 pool 维度一致）。 */
function curveSeriesFromPoints(
  points: TimePoint[],
  field: "requests" | "successes" | "failures" | "avg_ms" | "total_tokens",
): CurveSeries[] {
  const buckets = Array.from(new Set(points.map((p) => p.bucket))).sort();
  const pools = Array.from(new Set(points.map((p) => p.pool_id)));
  const colors = ["#2f81f7", "#3fb950", "#d29922", "#a371f7", "#39c5cf", "#f85149"];
  return pools.map((pid, idx) => ({
    label: points.find((p) => p.pool_id === pid)?.pool_name || `池 ${pid}`,
    color: colors[idx % colors.length],
    values: buckets.map((b) => points.find((p) => p.bucket === b && p.pool_id === pid)?.[field] ?? 0),
  }));
}

/** 服务端 bucket 为 UTC 小时（YYYY-MM-DDTHH，无时区）；转为本地时间标签。 */
function bucketLocalDate(bucket: string): Date | null {
  const m = /^(\d{4})-(\d{2})-(\d{2})T(\d{2})/.exec(bucket);
  if (!m) return null;
  return new Date(Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3]), Number(m[4])));
}

function formatBucketLabel(bucket: string, hours: number): string {
  const d = bucketLocalDate(bucket);
  if (!d) return bucket;
  const md = `${pad2(d.getMonth() + 1)}-${pad2(d.getDate())}`;
  const hm = `${pad2(d.getHours())}:00`;
  if (hours <= 24) return d.getHours() === 0 ? `${md} 00:00` : hm;
  if (hours <= 72) return `${md} ${hm}`;
  return md;
}

/** 轻量折线/柱状图：多序列、左右双轴、图例、网格、悬停数值、随容器自适应。 */
function curveChart(labels: string[], series: CurveSeries[], height = 240, labelInterval?: number): HTMLElement {
  const wrap = el("div", { class: "curve-wrap" });
  const legend = el("div", { class: "curve-legend" },
    ...series.map((s) => el("span", {},
      el("i", { style: `background:${s.color}` }), s.label,
      s.axis === "right" ? el("span", { class: "curve-axis-hint" }, "（右轴）") : null)));
  const box = el("div", { class: "curve-chart" });
  wrap.append(legend, box);

  const draw = (): void => {
    const width = Math.max(320, Math.floor(box.clientWidth || wrap.clientWidth || 900));
    const H = height;
    const hasRight = series.some((s) => s.axis === "right");
    const padL = 46, padR = hasRight ? 54 : 18, padT = 12, padB = 30;
    const plotW = Math.max(10, width - padL - padR);
    const plotH = Math.max(10, H - padT - padB);
    const leftSeries = series.filter((s) => (s.axis ?? "left") === "left");
    const rightSeries = series.filter((s) => s.axis === "right");
    const maxL = niceMax(Math.max(0, ...leftSeries.flatMap((s) => s.values)));
    const maxR = niceMax(Math.max(0, ...rightSeries.flatMap((s) => s.values)));
    const n = labels.length;
    const xAt = (i: number): number => (n <= 1 ? padL + plotW / 2 : padL + (i * plotW) / (n - 1));
    const yAt = (v: number, max: number): number =>
      padT + plotH - (max <= 0 ? 0 : Math.min(1, Math.max(0, v / max)) * plotH);

    const svg = svgEl("svg", {
      viewBox: `0 0 ${width} ${H}`,
      width: "100%",
      height: String(H),
      role: "img",
      "aria-label": "统计曲线",
    });

    // 横向网格 + 左右轴刻度
    const ticks = 4;
    for (let t = 0; t <= ticks; t++) {
      const y = padT + plotH - (t / ticks) * plotH;
      svg.append(svgEl("line", { x1: padL, x2: width - padR, y1: y, y2: y, class: "curve-grid" }));
      svg.append(svgEl("text", {
        x: padL - 6, y: y + 3, "text-anchor": "end", class: "curve-axis-text",
      }, fmtNum(Math.round((maxL * t) / ticks))));
      if (hasRight) {
        svg.append(svgEl("text", {
          x: width - padR + 6, y: y + 3, "text-anchor": "start", class: "curve-axis-text curve-axis-right",
        }, fmtNum(Math.round((maxR * t) / ticks))));
      }
    }

    // 时间轴标签（按像素密度抽稀，避免重叠）
    const step = Math.max(1, labelInterval ?? Math.ceil(n / Math.max(2, Math.floor(plotW / 78))));
    for (let i = 0; i < n; i += step) {
      svg.append(svgEl("text", {
        x: xAt(i), y: H - 10, "text-anchor": "middle", class: "curve-axis-text",
      }, labels[i]));
    }
    if (n > 1 && (n - 1) % step !== 0) {
      svg.append(svgEl("text", {
        x: xAt(n - 1), y: H - 10, "text-anchor": "end", class: "curve-axis-text",
      }, labels[n - 1]));
    }

    // 右轴柱状（失败数）
    const groupW = n > 0 ? plotW / n : plotW;
    const barW = Math.max(2, Math.min(18, groupW * 0.55));
    for (const s of rightSeries) {
      s.values.forEach((v, i) => {
        if (v <= 0) return;
        const y = yAt(v, maxR);
        const rect = svgEl("rect", {
          x: xAt(i) - barW / 2, y, width: barW,
          height: Math.max(1, padT + plotH - y),
          fill: s.color, opacity: 0.85, rx: 2,
        });
        rect.append(svgEl("title", {}, `${labels[i] ?? ""} · ${s.label}: ${fmtNum(v)}`));
        svg.append(rect);
      });
    }

    // 左轴折线（请求/成功等）
    for (const s of leftSeries) {
      if (n > 0) {
        const points = s.values.map((v, i) => `${xAt(i)},${yAt(v, maxL)}`).join(" ");
        if (n > 1) {
          const area = `${padL},${padT + plotH} ${points} ${xAt(n - 1)},${padT + plotH}`;
          svg.append(svgEl("polygon", { points: area, fill: s.color, opacity: "0.08" }));
        }
        svg.append(svgEl("polyline", {
          points, fill: "none", stroke: s.color, "stroke-width": "2",
          "stroke-linejoin": "round", "stroke-linecap": "round",
        }));
      }
      if (n <= 48) {
        s.values.forEach((v, i) => {
          const dot = svgEl("circle", { cx: xAt(i), cy: yAt(v, maxL), r: "3", fill: s.color });
          dot.append(svgEl("title", {}, `${labels[i] ?? ""} · ${s.label}: ${fmtNum(v)}`));
          svg.append(dot);
        });
      }
    }

    svg.append(svgEl("line", {
      x1: padL, x2: width - padR, y1: padT + plotH, y2: padT + plotH, class: "curve-axis",
    }));
    replaceContent(box, [svg]);
  };

  let lastWidth = -1;
  const observer = new ResizeObserver(() => {
    if (!wrap.isConnected) return;
    const w = Math.floor(wrap.clientWidth);
    if (w > 0 && Math.abs(w - lastWidth) > 2) {
      lastWidth = w;
      draw();
    }
  });
  observer.observe(wrap);
  requestAnimationFrame(() => {
    if (!wrap.isConnected) return;
    lastWidth = Math.floor(wrap.clientWidth);
    draw();
  });
  return wrap;
}

/** 分时请求量：按池分时聚合请求量曲线，时间范围 24h/3d/7d 可选。 */
async function renderRequestVolume(target: HTMLElement = view): Promise<void> {
  const range = el("select", { class: "cfg-input chart-range", style: "width:130px" },
    el("option", { value: "24" }, "最近 24 小时"),
    el("option", { value: "72" }, "最近 3 天"),
    el("option", { value: "168" }, "最近 7 天"),
  ) as HTMLSelectElement;
  const box = el("div", {});
  const load = async (): Promise<void> => {
    const hours = Number(range.value);
    const { points } = await api.get<{ points: TimePoint[] }>(`/admin/stats/timeseries?hours=${hours}`);
    const buckets = Array.from(new Set(points.map((p) => p.bucket))).sort();
    const labels = buckets.map((b) => formatBucketLabel(b, hours));
    const byPool = new Map<number, { name: string; values: number[] }>();
    for (const p of points) {
      if (!byPool.has(p.pool_id)) {
        byPool.set(p.pool_id, { name: p.pool_name || `池 ${p.pool_id}`, values: new Array(buckets.length).fill(0) });
      }
      const idx = buckets.indexOf(p.bucket);
      if (idx >= 0) byPool.get(p.pool_id)!.values[idx] += p.requests || 0;
    }
    const colors = ["#2f81f7", "#3fb950", "#d29922", "#a371f7", "#39c5cf", "#f85149"];
    const series: CurveSeries[] = Array.from(byPool.values()).map((item, idx) => ({
      label: item.name, color: colors[idx % colors.length], values: item.values,
    }));
    const total = series.reduce((n, s) => n + s.values.reduce((a, b) => a + b, 0), 0);
    const peak = series.reduce((best, s) => {
      const max = Math.max(0, ...s.values);
      return max > best.value ? { label: s.label, value: max } : best;
    }, { label: "—", value: 0 });
    // 24h 约每 3h、3d 约每 6h、7d 每天一个时间标签，避免密集重叠。
    const interval = buckets.length <= 24 ? 2 : buckets.length <= 72 ? 5 : 23;
    const chart = buckets.length
      ? curveChart(labels, series, 300, interval)
      : el("p", { class: "muted" }, "暂无请求量曲线数据");
    replaceContent(box, [card("分时请求量",
      el("p", { class: "muted" }, "按池分时聚合请求量；时间轴为本地时间，按所选范围自动调整间隔。"),
      kpiRow(
        kpi("总请求", fmtNum(total), `${buckets.length} 个时间桶`, "mute"),
        kpi("模型池", String(series.length), "多条曲线", "mute"),
        kpi("峰值池", peak.label, `峰值 ${fmtNum(peak.value)}`, "mute"),
      ),
      chart)]);
    activeReloader = () => { void load().catch(() => {}); };
  };
  range.addEventListener("change", () => {
    void load().catch((e) => { clear(box); box.append(el("p", { class: "err" }, String(e))); });
  });
  target.append(el("div", { class: "chart-toolbar" }, el("label", {}, "时间范围"), range), box);
  await load();
}

/** 请求/失败趋势：请求数（左轴折线）+ 失败数（右轴柱状）同图展示。 */
async function renderTrend(target: HTMLElement = view): Promise<void> {
  const range = el("select", { class: "cfg-input chart-range", style: "width:130px" },
    el("option", { value: "24" }, "最近 24 小时"),
    el("option", { value: "72" }, "最近 3 天"),
    el("option", { value: "168" }, "最近 7 天"),
  ) as HTMLSelectElement;
  const box = el("div", {});
  const load = async (): Promise<void> => {
    const hours = Number(range.value);
    const { points } = await api.get<{ points: TimePoint[] }>(`/admin/stats/timeseries?hours=${hours}`);
    const buckets = Array.from(new Set(points.map((p) => p.bucket))).sort();
    const labels = buckets.map((b) => formatBucketLabel(b, hours));
    const totalAt = (field: "requests" | "successes" | "failures"): number[] =>
      buckets.map((b) => points.filter((p) => p.bucket === b).reduce((n, p) => n + (p[field] || 0), 0));
    const requests = totalAt("requests");
    const failures = totalAt("failures");
    const successes = totalAt("successes");
    const total = requests.reduce((n, v) => n + v, 0);
    const failed = failures.reduce((n, v) => n + v, 0);
    const ok = successes.reduce((n, v) => n + v, 0);
    const peakIdx = requests.reduce((best, v, i) => (v > (requests[best] ?? 0) ? i : best), 0);
    const rate = total > 0 ? ((ok / total) * 100).toFixed(2) : "0.00";
    const chart = buckets.length
      ? curveChart(labels, [
          { label: "请求数（左轴）", color: "#2f81f7", values: requests, axis: "left", type: "line" },
          { label: "失败数（右轴）", color: "#f85149", values: failures, axis: "right", type: "bar" },
        ], 300)
      : el("p", { class: "muted" }, "暂无趋势数据");
    replaceContent(box, [card("请求趋势",
      el("p", { class: "muted" }, "按小时聚合（本地时间），请求量使用左轴折线、失败量使用右轴柱状；自动刷新 10s。"),
      kpiRow(
        kpi("总请求", fmtNum(total), `${buckets.length} 个时间桶`, "mute"),
        kpi("成功", fmtNum(ok), `成功率 ${rate}%`, "ok"),
        kpi("失败", fmtNum(failed), "含限流/超时/HTTP 错误", failed ? "err" : "mute"),
        kpi("峰值时段", labels[peakIdx] || "—", `峰值 ${fmtNum(requests[peakIdx] || 0)}`, "mute"),
      ),
      chart)]);
    activeReloader = () => { void load().catch(() => {}); };
  };
  range.addEventListener("change", () => {
    void load().catch((e) => { clear(box); box.append(el("p", { class: "err" }, String(e))); });
  });
  target.append(el("div", { class: "chart-toolbar" }, el("label", {}, "时间范围"), range), box);
  await load();
}

async function renderRequests(target: HTMLElement = view): Promise<void> {
  clear(target);
  const model = el("input", { placeholder: "按模型过滤", style: "width:160px" });
  const status = el("select", {},
    el("option", { value: "" }, "全部状态"),
    el("option", { value: "success" }, "success"),
    el("option", { value: "error" }, "error"));
  const limit = el("input", { type: "number", value: "100", style: "width:80px" });
  const box = el("div", {});
  // 调用方下拉：选项来自令牌列表（服务端按 token_id 过滤）
  const caller = el("select", { style: "width:150px" },
    el("option", { value: "" }, "全部调用方"));
  void api.get<{ tokens: { id: number; name: string }[] }>("/admin/tokens").then(({ tokens }) => {
    for (const t of tokens) {
      caller.append(el("option", { value: String(t.id) }, t.name));
    }
  }).catch(() => {});
  // 会话下拉：选项在首次 load 后按返回记录回填
  const sessionSel = el("select", { style: "width:170px" },
    el("option", { value: "" }, "全部会话"));
  // 日期筛选：选某天只看当天记录（空 = 全部）
  const dateSel = el("input", { type: "date", style: "width:150px" }) as HTMLInputElement;
  // 分页：offset 为行偏移，limit 输入为页大小；改筛选条件回到第 1 页
  let offset = 0;
  const pageSize = (): number => Math.max(1, parseInt((limit as HTMLInputElement).value || "100", 10) || 100);

  const load = async (): Promise<void> => {
    const q = new URLSearchParams({
      limit: String(pageSize()),
      model: (model as HTMLInputElement).value.trim(),
      status: (status as HTMLSelectElement).value,
      token_id: (caller as HTMLSelectElement).value,
      session_id: (sessionSel as unknown as { value: string }).value,
      date: dateSel.value,
      offset: String(offset),
    });
    const { logs, total } = await api.get<{ logs: RequestLog[]; total: number }>(`/admin/logs/requests?${q}`);
    // 数据未变化（自动刷新时常见）→ 跳过重建，避免闪烁与滚动跳动
    if (unchanged(box, JSON.stringify([total, logs]))) return;
    // 回填会话下拉（保留当前选中）
    const cur = (sessionSel as unknown as { value: string }).value;
    const seen = new Map<string, string>();
    for (const l of logs) {
      if (!l.session_id) continue;
      if (!seen.has(l.session_id)) {
        seen.set(l.session_id, l.session_name || l.session_id.slice(0, 8));
      } else if (l.session_name) {
        // logs 按时间倒序：更早的非空名覆盖 → 会话显示名 = 会话首个真实任务名
        seen.set(l.session_id, l.session_name);
      }
    }
    while (sessionSel.childNodes.length > 1) sessionSel.removeChild(sessionSel.lastChild!);
    for (const [sid, name] of seen) {
      sessionSel.append(el("option", { value: sid, ...(sid === cur ? { selected: true } : {}) }, name));
    }
    // 表格展示：单元格多行（固定列宽，长内容换行不截断，无横向滚动）
    const onSession = (sid: string): void => {
      offset = 0;
      (sessionSel as unknown as { value: string }).value = sid;
      void load();
    };
    const rows = logs.map((l) => {
      const cached = l.cache_read_tokens ?? 0;
      const created = l.cache_creation_tokens ?? 0;
      const hit = l.prompt_tokens ? Math.round((cached / l.prompt_tokens) * 100) : 0;
      const kindBrief = l.failure_kind ? (FAIL_BRIEF[l.failure_kind] ?? l.failure_kind) : "";
      return [
        el("td", { class: "cell-time", title: fmtTime(l.ts) },
          el("div", {}, fmtTimeOnly(l.ts)),
          el("div", { class: "cell-note" }, `#${l.id}`)),
        el("td", { class: "cell-model" },
          el("div", { class: "model-line" },
            el("span", { class: "model-tag" }, "请求"),
            el("code", { class: "clamp2", title: l.requested_model }, l.requested_model || "—")),
          el("div", { class: "model-line" },
            el("span", { class: "model-tag up" }, "上游"),
            el("code", { class: "clamp2", title: l.upstream_model || "" }, l.upstream_model || "—"))),
        el("td", { class: "cell-chan" },
          el("div", { class: "clamp2", title: l.channel_name || "" }, l.channel_name || "—"),
          el("div", { class: "cell-note" }, `${l.token_name || "—"} · ${l.entry === "anthropic" ? "Anthropic" : "OpenAI"}`)),
        el("td", { class: "cell-result" },
          el("div", {}, resultPill(l), kindBrief ? el("span", { class: "kind-brief" }, kindBrief) : null),
          el("div", { class: "cell-note" },
            `HTTP ${l.http_status} · ${fmtNum(l.duration_ms)}ms · 尝试 ${l.attempts}${l.stream ? " · 流式" : ""}`)),
        el("td", { class: "cell-tokens" },
          el("div", { class: "tok-main" },
            el("span", {}, `入 ${fmtNum(l.prompt_tokens)}`),
            el("span", { class: "tok-sep" }, "/"),
            el("span", {}, `出 ${fmtNum(l.completion_tokens)}`)),
          el("div", { class: "cell-note" },
            `总 ${fmtNum(l.total_tokens)} · 缓存命中 ${fmtNum(cached)}${hit ? ` (${hit}%)` : ""} · 写 ${fmtNum(created)}`)),
        el("td", { class: "cell-session" },
          l.session_id
            ? el("span", { class: "link clamp2", title: (l.session_name || l.session_id) + "\n" + l.session_id,
                onclick: () => onSession(l.session_id || "") },
                l.session_name || l.session_id.slice(0, 8))
            : el("span", { class: "muted" }, "—")),
        el("td", { class: "cell-err" },
          l.error ? el("span", { class: "err clamp2", title: l.error }, l.error) : el("span", { class: "muted" }, "—")),
        el("td", { class: "cell-op" },
          el("span", { class: "link", onclick: () => openLogDetail(l.id) }, "详情")),
      ];
    });
    const headers = ["时间", "模型（请求 → 上游实际）", "模型配置 / 调用方", "结果 / 耗时", "tokens（入 / 出 · 缓存）", "会话", "错误", "操作"];
    const widths = ["96px", "230px", "160px", "150px", "230px", "220px", "auto", "60px"];
    const colgroup = el("colgroup", {}, ...widths.map((w) => el("col", { style: w === "auto" ? "" : `width:${w}` })));
    const thead = el("thead", {}, el("tr", {}, ...headers.map((h) => el("th", {}, h))));
    const tbody = el("tbody", {}, ...rows.map((cells) => el("tr", {}, ...cells)));

    replaceContentKeepScroll(box, [
      el("div", { class: "table-wrap logs" }, el("table", { class: "log-table" }, colgroup, thead, tbody)),
      pagerRow(total, offset, pageSize(), (off) => { offset = off; void load(); }),
    ]);
    activeReloader = () => { void load().catch(() => {}); };
}

// logDetailDialog 拉取并展示一条调用记录：可读视图（对话渲染）为默认，
// 可切换到原始内容（四段完整字节 + 复制按钮）。
openLogDetail = (id: number): void => { void logDetailDialog(id); };

async function logDetailDialog(id: number): Promise<void> {
  const dlg = el("dialog", { class: "detail" });
  dlg.append(el("h3", {}, "调用记录 #" + id + "（加载中…）"));
  document.body.append(dlg);
  dlg.addEventListener("close", () => dlg.remove());
  dlg.showModal();
  try {
    const l = await api.get<RequestLog>(`/admin/logs/requests/${id}`);
    clear(dlg);

    // —— 头部：标题 + 结果 + 关闭 ——
    const head = el("div", { class: "dlg-head" },
      el("div", { class: "dlg-title" },
        el("h3", {}, "调用记录 #" + l.id),
        el("span", { class: "dlg-sub" },
          `${fmtTime(l.ts)} · ${l.entry === "anthropic" ? "Anthropic" : "OpenAI"} 入口 · ${l.token_name || "未知调用方"} · ${l.channel_name || "无配置"}`)),
      el("span", { class: "spacer" }),
      resultPill(l),
      el("button", { class: "mini", onclick: () => dlg.close() }, "关闭"));

    // —— ① 概览 ——
    const paneOverview = el("div", { class: "dlg-pane" },
      el("div", { class: "ov-row" },
        ovItem("HTTP 状态", String(l.http_status),
          l.http_status >= 400 ? "t-err" : l.http_status >= 200 && l.http_status < 300 ? "t-ok" : ""),
        ovItem("耗时", `${fmtNum(l.duration_ms)} ms`, ""),
        ovItem("尝试次数", String(l.attempts), ""),
        ovItem("流式", l.stream ? "是" : "否", ""),
        ovItem("模型配置", l.channel_name || "—", ""),
        ovItem("Provider", l.provider || "—", "")),
      kvGrid([
        ["请求模型", el("code", {}, l.requested_model || "—")],
        ["实际上游模型", el("code", {}, l.upstream_model || "—")],
        ["调用方", l.token_name || "—"],
        ["请求 ID", el("code", { class: "copyable", title: "点击复制", onclick: () => copyText(l.request_id) }, l.request_id)],
        ["会话名称", l.session_name || "—"],
        ["会话 ID", l.session_id
          ? el("code", { class: "copyable", title: "点击复制", onclick: () => copyText(l.session_id || "") }, l.session_id)
          : "—"],
      ]),
      l.error ? el("div", { class: "sub-sec" },
        el("div", { class: "sub-sec-head" }, el("b", { class: "t-err" }, "错误信息"),
          el("span", { class: "spacer" }),
          el("button", { class: "mini", onclick: () => copyText(l.error) }, "复制")),
        el("pre", { class: "code-block err-block" }, l.error)) : null,
      tokenUsageTable(l));

    // —— ② 请求头 ——
    const paneHeaders = el("div", { class: "dlg-pane" },
      headerBlock("客户端请求头", l.request_headers),
      headerBlock("上游请求头（实际发送）", l.upstream_headers));

    // —— ③ 对话内容 ——
    const readable = el("div", { class: "readable dlg-pane" });
    readable.append(...renderReadable(l.entry, l.request_body, l.response_body, l.error || ""));

    // —— ④ 原始内容（四段分块） ——
    const paneRaw = el("div", { class: "dlg-pane" },
      contentSection("① 客户端请求", l.request_body),
      contentSection("② 上游请求（实际发送）", l.upstream_request_body),
      contentSection("③ 上游响应（模型配置返回）", l.upstream_response_body),
      contentSection("④ 客户端响应（最终返回）", l.response_body));

    // —— 摘要条（tab 上方）：一眼看到分析所需的关键信息 ——
    const cachedTok = l.cache_read_tokens ?? 0;
    const hitRate = l.prompt_tokens ? ((cachedTok / l.prompt_tokens) * 100).toFixed(0) + "%" : "—";
    const chip = (label: string, value: string, tone = ""): HTMLElement =>
      el("span", { class: "sum-chip" },
        el("span", { class: "sum-k" }, label),
        el("b", { class: `sum-v ${tone}` }, value));
    const summary = el("div", { class: "dlg-summary" },
      el("div", { class: "sum-row" },
        chip("HTTP", String(l.http_status),
          l.http_status >= 400 ? "t-err" : l.http_status >= 200 && l.http_status < 300 ? "t-ok" : ""),
        chip("耗时", `${fmtNum(l.duration_ms)} ms`),
        chip("尝试", `${l.attempts} 次`),
        chip("流式", l.stream ? "是" : "否"),
        chip("模型配置", l.channel_name || "—"),
        chip("入口", l.entry === "anthropic" ? "Anthropic" : "OpenAI"),
        chip("调用方", l.token_name || "—")),
      el("div", { class: "sum-row" },
        chip("请求模型", l.requested_model || "—"),
        el("span", { class: "sum-arrow" }, "→"),
        chip("上游模型", l.upstream_model || "—", "t-ok"),
        el("span", { class: "sum-sep" }),
        chip("tokens", `入 ${fmtNum(l.prompt_tokens)} / 出 ${fmtNum(l.completion_tokens)} / 总 ${fmtNum(l.total_tokens)}`),
        chip("缓存命中", `${fmtNum(cachedTok)}（${hitRate}）`, "t-ok"),
        chip("缓存写入", fmtNum(l.cache_creation_tokens ?? 0))),
      l.session_name || l.error
        ? el("div", { class: "sum-row" },
            l.session_name ? chip("会话", l.session_name) : null,
            l.error ? el("span", { class: "sum-err", title: l.error }, l.error) : null)
        : null);

    // —— 顶部 tab 切换（对话内容优先）——
    const PANES: Array<{ id: string; label: string; pane: HTMLElement }> = [
      { id: "dialogue", label: "对话内容", pane: readable },
      { id: "overview", label: "概览", pane: paneOverview },
      { id: "headers", label: "请求头", pane: paneHeaders },
      { id: "raw", label: "原始内容（4 段）", pane: paneRaw },
    ];
    const bar = el("div", { class: "dlg-tabs" });
    const panesBox = el("div", { class: "dlg-panes" });
    let cur = "dialogue";
    const draw = (): void => {
      clear(bar);
      for (const p of PANES) {
        bar.append(el("a", {
          class: p.id === cur ? "active" : "",
          href: "javascript:void(0)",
          onclick: () => { if (cur !== p.id) { cur = p.id; draw(); } },
        }, p.label));
      }
      clear(panesBox);
      const active = PANES.find((p) => p.id === cur) ?? PANES[0];
      panesBox.append(active.pane);
    };
    draw();

    dlg.append(head, summary, el("div", { class: "detail-body" }, bar, panesBox));

  } catch (e) {
    clear(dlg);
    dlg.append(el("h3", {}, "加载失败"), el("p", { class: "err" }, String(e)),
      el("button", { onclick: () => dlg.close() }, "关闭"));
  }
}

// ---- 可读视图：把请求/响应解析成对话 ----

interface RtToolCall { name: string; args: string; id?: string }
interface RtMsg { role: string; text: string; toolCalls?: RtToolCall[]; toolCallId?: string; toolName?: string }

// splitSSEFrames 按空行切 SSE 帧，取 event/data 行。
function splitSSEFrames(text: string): { event: string; data: string }[] {
  const out: { event: string; data: string }[] = [];
  for (const frame of text.split(/\n\n+/)) {
    let event = "", data = "";
    for (const line of frame.split("\n")) {
      if (line.startsWith("event:")) event = line.slice(6).trim();
      else if (line.startsWith("data:")) data += (data ? "\n" : "") + line.slice(5).trim();
    }
    if (event || data) out.push({ event, data });
  }
  return out;
}

// prettyJSON 尽量美化；失败原样返回。
function prettyJSON(s: string): string {
  try { return JSON.stringify(JSON.parse(s), null, 2); } catch { return s; }
}

// extractRequestMessages 把请求体解析成可读消息序列（兼容两种入口协议）。
function extractRequestMessages(entry: string, raw: string | undefined): RtMsg[] {
  if (!raw) return [];
  let req: any;
  try { req = JSON.parse(raw); } catch { return [{ role: "info", text: raw }]; }
  const msgs: RtMsg[] = [];
  const blockText = (c: any): string => {
    if (c == null) return "";
    if (typeof c === "string") return c;
    if (Array.isArray(c)) return c.map((b: any) =>
      b.type === "text" ? b.text : b.type === "image" ? "[图片]" : "").join("");
    return String(c);
  };
  if (req.system) msgs.push({ role: "system", text: blockText(req.system) });
  const useNames: Record<string, string> = {}; // tool_use/tool_call id → 工具名
  for (const m of req.messages ?? []) {
    if (entry === "anthropic") {
      const blocks = Array.isArray(m.content) ? m.content
        : typeof m.content === "string" ? [{ type: "text", text: m.content }] : [];
      let text = "";
      const calls: RtToolCall[] = [];
      const results: RtMsg[] = [];
      for (const b of blocks) {
        if (b.type === "text") text += b.text;
        else if (b.type === "tool_use") {
          calls.push({ name: b.name, args: prettyJSON(JSON.stringify(b.input ?? {})), id: b.id });
          if (b.id) useNames[b.id] = b.name;
        } else if (b.type === "tool_result") {
          results.push({ role: "tool", toolCallId: b.tool_use_id,
            text: blockText(b.content), toolName: useNames[b.tool_use_id] ?? b.tool_use_id });
        }
      }
      if (text || calls.length) msgs.push({ role: m.role, text, toolCalls: calls.length ? calls : undefined });
      msgs.push(...results);
    } else {
      if (m.role === "tool") {
        msgs.push({ role: "tool", toolCallId: m.tool_call_id,
          text: blockText(m.content), toolName: useNames[m.tool_call_id] ?? m.tool_call_id });
        continue;
      }
      const calls: RtToolCall[] = (m.tool_calls ?? []).map((tc: any) => ({
        name: tc.function?.name ?? "", args: prettyJSON(tc.function?.arguments ?? "{}"), id: tc.id,
      }));
      for (const tc of m.tool_calls ?? []) {
        if (tc.id && tc.function?.name) useNames[tc.id] = tc.function.name;
      }
      msgs.push({ role: m.role, text: blockText(m.content), toolCalls: calls.length ? calls : undefined });
    }
  }
  return msgs;
}

// extractResponse 把响应体（JSON 或 SSE 流）解析成回复文本 + 工具调用。
function extractResponse(entry: string, raw: string | undefined): { text: string; calls: RtToolCall[]; finish: string } {
  if (!raw) return { text: "", calls: [], finish: "" };
  const trimmed = raw.trimStart();
  if (trimmed.startsWith("{")) {
    try {
      const d = JSON.parse(trimmed);
      if (entry === "anthropic") {
        let text = "";
        const calls: RtToolCall[] = [];
        for (const b of d.content ?? []) {
          if (b.type === "text") text += b.text;
          else if (b.type === "tool_use") calls.push({ name: b.name, args: prettyJSON(JSON.stringify(b.input ?? {})), id: b.id });
        }
        return { text, calls, finish: d.stop_reason ?? "" };
      }
      const c = d.choices?.[0] ?? {};
      const calls: RtToolCall[] = (c.message?.tool_calls ?? []).map((tc: any) => ({
        name: tc.function?.name ?? "", args: prettyJSON(tc.function?.arguments ?? "{}"), id: tc.id,
      }));
      return { text: c.message?.content ?? "", calls, finish: c.finish_reason ?? "" };
    } catch { /* 落到 SSE 解析 */ }
  }
  // SSE：流式拼装
  let text = "";
  const calls: RtToolCall[] = [];
  const argBuf: Record<number, string> = {};
  let finish = "";
  const openai = entry !== "anthropic";
  for (const { data } of splitSSEFrames(raw)) {
    if (data === "[DONE]") { finish = finish || "done"; continue; }
    let ev: any;
    try { ev = JSON.parse(data); } catch { continue; }
    if (openai) {
      const ch = ev.choices?.[0] ?? {};
      text += ch.delta?.content ?? "";
      for (const tc of ch.delta?.tool_calls ?? []) {
        const idx = tc.index ?? 0;
        if (tc.id) calls[idx] = { name: tc.function?.name ?? "", args: "" };
        if (tc.function?.arguments) argBuf[idx] = (argBuf[idx] ?? "") + tc.function.arguments;
      }
      if (ch.finish_reason) finish = ch.finish_reason;
    } else {
      const t = ev.type ?? "";
      if (t === "content_block_delta") {
        if (ev.delta?.type === "text_delta") text += ev.delta.text ?? "";
        else if (ev.delta?.type === "input_json_delta") {
          const i = Math.max(0, calls.length - 1);
          argBuf[i] = (argBuf[i] ?? "") + (ev.delta.partial_json ?? "");
        }
      } else if (t === "content_block_start" && ev.content_block?.type === "tool_use") {
        calls[calls.length] = { name: ev.content_block.name ?? "", args: "" };
      } else if (t === "message_delta" && ev.delta?.stop_reason) {
        finish = ev.delta.stop_reason;
      }
    }
  }
  for (const k of Object.keys(argBuf)) {
    const i = Number(k);
    if (calls[i]) calls[i].args = prettyJSON(argBuf[i]);
  }
  return { text, calls: calls.filter(Boolean), finish };
}


// ---- 受限 Markdown 渲染（纯 DOM 构建，不使用 innerHTML，防注入） ----

// inlineMD 解析行内格式：`code`、**粗体**、*斜体*、[文本](http链接)。
function inlineMD(text: string): Node[] {
  const out: Node[] = [];
  const re = /(`[^`\n]+`|\*\*[^*\n]+\*\*|\*[^*\n]+\*|\[[^\]\n]+\]\(https?:\/\/[^)\s]+\))/;
  let rest = text;
  while (rest) {
    const m = rest.match(re);
    if (!m || m.index === undefined) {
      out.push(document.createTextNode(rest));
      break;
    }
    if (m.index > 0) out.push(document.createTextNode(rest.slice(0, m.index)));
    const tok = m[0];
    if (tok.startsWith("`")) {
      out.push(el("code", {}, tok.slice(1, -1)));
    } else if (tok.startsWith("**")) {
      out.push(el("b", {}, ...inlineMD(tok.slice(2, -2))));
    } else if (tok.startsWith("*")) {
      out.push(el("i", {}, ...inlineMD(tok.slice(1, -1))));
    } else {
      const lm = tok.match(/^\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)$/);
      if (lm) {
        const a = el("a", { href: lm[2], target: "_blank", rel: "noopener noreferrer" }, lm[1]);
        out.push(a);
      } else {
        out.push(document.createTextNode(tok));
      }
    }
    rest = rest.slice(m.index + tok.length);
  }
  return out;
}


// renderRichText 消息文本渲染：识别行首 XML 风格块标签（如 Claude Code 的
// <compacted-summary>、<system-reminder>），折叠为可展开区块，块内递归
// markdown 渲染；无闭合标签的行内提及保持普通文本。
function renderRichText(text: string): HTMLElement {
  const root = el("div", { class: "md" });
  const lines = text.split("\n");
  let i = 0;
  let plain: string[] = [];
  const flushPlain = (): void => {
    if (plain.length) {
      root.append(renderMarkdown(plain.join("\n")));
      plain = [];
    }
  };
  while (i < lines.length) {
    const m = lines[i].match(/^<([a-zA-Z][\w-]*)[^>]*>/);
    if (!m) {
      plain.push(lines[i]);
      i++;
      continue;
    }
    const tag = m[1];
    let close = -1;
    for (let j = i + 1; j < lines.length; j++) {
      if (lines[j].includes("</" + tag + ">")) {
        close = j;
        break;
      }
    }
    if (close < 0) {
      // 无配对闭合（行内引用等）：按普通文本处理
      plain.push(lines[i]);
      i++;
      continue;
    }
    flushPlain();
    // 开标签同行剩余内容 + 中间各行 + 闭合行剩余内容
    const openRest = lines[i].slice(lines[i].indexOf(">") + 1);
    const closeIdx = lines[close].indexOf("</" + tag + ">");
    const closeRest = lines[close].slice(closeIdx + tag.length + 3);
    const inner = [openRest, ...lines.slice(i + 1, close), closeRest]
      .filter((seg, k, arr) => !(k === arr.length - 1 && seg === "")).join("\n");
    const details = el("details", { class: "xml-block" });
    const n = inner.split("\n").filter((l) => l.trim() !== "").length;
    details.append(el("summary", {}, tag + "（" + n + " 行内容，点击展开）"));
    details.append(renderRichText(inner));
    root.append(details);
    i = close + 1;
  }
  flushPlain();
  return root;
}

// renderMarkdown 把助手回复等渲染为格式化 DOM：围栏代码块（语言标签+复制）、
// 标题、列表、引用、段落与行内格式。
function renderMarkdown(text: string): HTMLElement {
  const root = el("div", { class: "md" });
  const lines = text.split("\n");
  let i = 0;
  let para: string[] = [];
  const flush = (): void => {
    if (para.length) {
      root.append(el("p", {}, ...inlineMD(para.join("\n"))));
      para = [];
    }
  };
  while (i < lines.length) {
    const line = lines[i];
    const fence = line.match(/^```\s*(\w*)/);
    if (fence) {
      flush();
      const lang = fence[1];
      const code: string[] = [];
      i++;
      while (i < lines.length && !/^```/.test(lines[i])) {
        code.push(lines[i]);
        i++;
      }
      i++; // 跳过收尾 ```
      const pre = el("pre", { class: "md-code" });
      if (lang) pre.append(el("span", { class: "md-lang" }, lang));
      const copy = el("span", { class: "link md-copy" }, "复制");
      const body = code.join("\n");
      copy.addEventListener("click", () => {
        navigator.clipboard.writeText(body).then(() => toast("代码已复制", "ok"),
          () => toast("复制失败", "err"));
      });
      pre.append(copy, el("code", {}, body));
      root.append(pre);
      continue;
    }
    const h = line.match(/^(#{1,4})\s+(.*)/);
    if (h) {
      flush();
      const lvl = Math.min(3 + h[1].length - 1, 6);
      const tag = ("h" + lvl) as "h3" | "h4" | "h5" | "h6";
      root.append(el(tag, {}, ...inlineMD(h[2])));
      i++;
      continue;
    }
    const ul = line.match(/^[-*]\s+(.*)/);
    if (ul) {
      flush();
      let list = root.lastElementChild;
      if (!(list instanceof HTMLUListElement)) {
        list = el("ul", {});
        root.append(list);
      }
      list.append(el("li", {}, ...inlineMD(ul[1])));
      i++;
      continue;
    }
    const ol = line.match(/^\d+\.\s+(.*)/);
    if (ol) {
      flush();
      let list = root.lastElementChild;
      if (!(list instanceof HTMLOListElement)) {
        list = el("ol", {});
        root.append(list);
      }
      list.append(el("li", {}, ...inlineMD(ol[1])));
      i++;
      continue;
    }
    const quote = line.match(/^>\s?(.*)/);
    if (quote) {
      flush();
      let bq = root.lastElementChild;
      if (!(bq instanceof HTMLQuoteElement)) {
        bq = el("blockquote", {});
        root.append(bq);
      }
      bq.append(el("p", {}, ...inlineMD(quote[1])));
      i++;
      continue;
    }
    if (line.trim() === "") {
      flush();
      i++;
      continue;
    }
    para.push(line);
    i++;
  }
  flush();
  return root;
}


// renderToolCallBody 把工具调用参数解析成可读键值对；嵌套值保留 pretty JSON，
// 非法 JSON 原样展示（不筛选）。
// toolCallPreview 折叠态的一行摘要（取前两个参数键值，超长省略）。
function toolCallPreview(args: string): string {
  try {
    const obj = JSON.parse(args);
    if (obj && typeof obj === "object" && !Array.isArray(obj)) {
      const parts: string[] = [];
      for (const [k, v] of Object.entries(obj as Record<string, unknown>)) {
        const val = typeof v === "string" ? v.replace(/\s+/g, " ") : JSON.stringify(v);
        parts.push(`${k}: ${val ?? ""}`);
        if (parts.join(" · ").length > 120) break;
      }
      const s2 = parts.join(" · ");
      return s2.length > 140 ? s2.slice(0, 140) + "…" : s2;
    }
  } catch { /* 非 JSON，原样截断 */ }
  const s2 = (args || "").replace(/\s+/g, " ").trim();
  return s2.length > 140 ? s2.slice(0, 140) + "…" : s2;
}

// renderToolCall dsh 风格工具调用卡：折叠时一行「工具名 · 参数摘要」，
// 展开后分「输入参数 / 输出结果」两个区块（懒构建：首次展开才创建 DOM，
// 避免一条请求几百次工具调用时一次性构建上万节点）。
function renderToolCall(name: string, args: string, output?: string, open = false): HTMLElement {
  const buildBody = (): HTMLElement => {
    const body = el("div", { class: "tcall-body" },
      el("div", { class: "tcall-sec" },
        el("div", { class: "tcall-label" }, "输入参数",
          el("span", { class: "tcall-count" }, charCount(args))),
        jsonTableView(args) ?? el("pre", { class: "code-block" }, prettyMaybeJSON(args))));
    if (output !== undefined && output !== null) {
      body.append(el("div", { class: "tcall-sec" },
        el("div", { class: "tcall-label" }, "输出结果",
          el("span", { class: "tcall-count" }, charCount(output))),
        output === ""
          ? el("pre", { class: "code-block out" }, "（空）")
          : (jsonTableView(output) ?? el("pre", { class: "code-block out" }, output))));
    }
    return body;
  };
  const details = el("details", { class: "tcall" },
    el("summary", { class: "tcall-head" },
      el("span", { class: "tcall-name" }, "🔧 " + (name || "(未命名工具)")),
      el("span", { class: "tcall-preview" }, toolCallPreview(args))));
  let built = false;
  const ensure = (): void => {
    if (built) return;
    built = true;
    details.append(buildBody());
  };
  details.addEventListener("toggle", () => { if (details.open) ensure(); });
  if (open) {
    ensure();
    details.open = true;
  }
  return details;
}

/** 字符数标注（大文本折叠提示用）。 */
function charCount(t: string | undefined): string {
  const n = (t ?? "").length;
  if (n >= 10000) return (n / 1000).toFixed(1) + "k 字符";
  return n + " 字符";
}

/** JSON 表格视图：对象→「字段/值」两列表格；对象数组→按键展开成多列
 *  数据表；嵌套对象/数组在单元格内以可展开小结形式呈现。
 *  非 JSON 返回 null（调用方回落为普通代码块）。 */
function jsonTableView(text: string): HTMLElement | null {
  const raw = (text ?? "").trim();
  if (!raw) return null;
  let data: unknown;
  try { data = JSON.parse(raw); } catch { return null; }

  const isObj = (v: unknown): v is Record<string, unknown> =>
    v !== null && typeof v === "object" && !Array.isArray(v);
  const isScalar = (v: unknown): boolean => v === null || typeof v !== "object";
  const plain = (v: unknown): string => {
    if (typeof v === "string") return v;
    return String(v);
  };

  // 单元格：标量直接显示；对象/数组显示为可展开小结（点开看嵌套表格）
  const cell = (v: unknown): Node => {
    if (isScalar(v)) {
      const txt = plain(v);
      return el("span", { class: typeof v === "string" ? "" : "json-scalar" }, txt === "" ? "（空）" : txt);
    }
    const nestedTable = jsonTableNode(v);
    const label = Array.isArray(v) ? `[${v.length} 项]` : `{${Object.keys(v as object).length} 字段}`;
    return el("details", { class: "json-nested" },
      el("summary", {}, el("span", { class: "json-nested-label" }, label),
        el("span", { class: "json-nested-hint" }, "展开")),
      nestedTable);
  };

  const countNodes = (v: unknown): number => {
    if (isScalar(v)) return 1;
    if (Array.isArray(v)) return v.reduce((n, x) => n + countNodes(x), 0);
    return Object.values(v as Record<string, unknown>).reduce((n: number, x) => n + countNodes(x), 0);
  };

  // 主体：根据顶层结构选择表格形态
  let table: HTMLElement;
  if (Array.isArray(data) && data.length > 0 && data.every((x) => isObj(x))) {
    // 对象数组 → 多列数据表（列 = 各对象键的并集）
    const cols: string[] = [];
    for (const item of data as Array<Record<string, unknown>>) {
      for (const k of Object.keys(item)) if (!cols.includes(k)) cols.push(k);
    }
    const head = el("thead", {}, el("tr", {}, el("th", { class: "num" }, "#"),
      ...cols.map((c) => el("th", {}, c))));
    const rows = (data as Array<Record<string, unknown>>).map((item, i) =>
      el("tr", {}, el("td", { class: "num dim" }, String(i + 1)),
        ...cols.map((c) => el("td", {}, c in item ? cell(item[c]) : el("span", { class: "muted" }, "—")))));
    table = el("table", { class: "json-table" }, head, el("tbody", {}, ...rows));
  } else if (isObj(data)) {
    // 对象 → 字段 / 值 / 类型 三列表格
    const rows = Object.entries(data as Record<string, unknown>).map(([k, v]) => {
      const ty = v === null ? "null" : Array.isArray(v) ? "array" : typeof v;
      return el("tr", {},
        el("td", { class: "json-k" }, k),
        el("td", {}, cell(v)),
        el("td", { class: "json-ty muted" }, ty));
    });
    table = el("table", { class: "json-table" },
      el("thead", {}, el("tr", {}, el("th", {}, "字段"), el("th", {}, "值"), el("th", {}, "类型"))),
      el("tbody", {}, ...rows));
  } else {
    // 标量或标量数组 → 序号 / 值
    const items: unknown[] = Array.isArray(data) ? data : [data];
    const rows = items.map((v, i) => el("tr", {},
      el("td", { class: "num dim" }, String(i + 1)),
      el("td", {}, cell(v))));
    table = el("table", { class: "json-table" },
      el("thead", {}, el("tr", {}, el("th", { class: "num" }, "#"), el("th", {}, "值"))),
      el("tbody", {}, ...rows));
  }
  const fields = countNodes(data);

  const view = el("div", { class: "json-view table-wrap" }, table);
  const rawPre = el("pre", { class: "code-block json-raw", style: "display:none" }, prettyMaybeJSON(raw));
  const btn = el("button", { class: "mini" }, "查看原文");
  btn.addEventListener("click", () => {
    const showRaw = rawPre.style.display === "none";
    rawPre.style.display = showRaw ? "" : "none";
    view.style.display = showRaw ? "none" : "";
    btn.textContent = showRaw ? "按表格查看" : "查看原文";
  });
  const head = el("div", { class: "json-head" },
    el("span", { class: "json-badge" }, "JSON"),
    el("span", { class: "json-meta" }, `${fields} 个字段值`),
    el("span", { class: "spacer" }),
    btn,
    el("button", {
      class: "mini",
      onclick: () => { void navigator.clipboard.writeText(raw); toast("已复制 JSON 原文", "ok"); },
    }, "复制"));
  return el("div", { class: "json-block" }, head, view, rawPre);
}

/** 嵌套结构的小表格（单元格内展开用）。 */
function jsonTableNode(v: unknown): HTMLElement {
  const isScalar = (x: unknown): boolean => x === null || typeof x !== "object";
  const rows: HTMLElement[] = [];
  if (Array.isArray(v)) {
    v.forEach((item, i) => {
      rows.push(el("tr", {},
        el("td", { class: "num dim" }, String(i + 1)),
        el("td", {}, isScalar(item) ? String(item ?? "null") : el("span", { class: "muted" },
          Array.isArray(item) ? `[${item.length} 项]` : `{${Object.keys(item as object).length} 字段}`))));
    });
    return el("table", { class: "json-table nested" }, el("tbody", {}, ...rows));
  }
  for (const [k, vv] of Object.entries(v as Record<string, unknown>)) {
    rows.push(el("tr", {},
      el("td", { class: "json-k" }, k),
      el("td", {}, isScalar(vv) ? String(vv ?? "null") : el("span", { class: "muted" },
        Array.isArray(vv) ? `[${vv.length} 项]` : `{${Object.keys(vv as object).length} 字段}`))));
  }
  return el("table", { class: "json-table nested" }, el("tbody", {}, ...rows));
}

/** 尝试美化 JSON；非 JSON 原样返回。 */
function prettyMaybeJSON(t: string): string {
  const s = (t ?? "").trim();
  if (!s) return "（无）";
  try {
    return JSON.stringify(JSON.parse(s), null, 2);
  } catch {
    return t;
  }
}

// renderToolDefs 可用工具列表：每个工具一块（名称 / 描述多行 / 参数清单），
// 整体可折叠（工具多时默认收起，避免占满详情页）。
function renderToolDefs(entry: string, raw: string | undefined): HTMLElement | null {
  if (!raw) return null;
  let req: { tools?: Array<Record<string, any>> };
  try { req = JSON.parse(raw); } catch { return null; }
  interface Def { name: string; desc: string; params: string[] }
  const defs: Def[] = [];
  for (const t of req.tools ?? []) {
    const f = entry === "anthropic" ? t : t.function;
    if (!f?.name) continue;
    // 参数：anthropic 用 input_schema，openai 用 parameters（JSON Schema）
    const schema = entry === "anthropic" ? f.input_schema : f.parameters;
    const props = schema?.properties;
    const required: string[] = Array.isArray(schema?.required) ? schema.required : [];
    const params: string[] = [];
    if (props && typeof props === "object") {
      for (const [k, v] of Object.entries(props as Record<string, any>)) {
        const ty = v?.type ?? (v?.enum ? "enum" : "");
        params.push(required.includes(k) ? `${k}*${ty ? ":" + ty : ""}` : `${k}${ty ? ":" + ty : ""}`);
      }
    }
    defs.push({ name: f.name, desc: f.description ?? "", params });
  }
  if (!defs.length) return null;

  const body = el("div", { class: "tool-defs-body" });
  for (const d of defs) {
    // 明确的字段式布局：工具名称 / 描述 / 参数列表 各占一行（左标签右内容）
    const blk = el("div", { class: "tdef" },
      el("div", { class: "tdef-row" },
        el("span", { class: "tdef-label" }, "工具名称"),
        el("span", { class: "tdef-name" }, d.name)),
      el("div", { class: "tdef-row" },
        el("span", { class: "tdef-label" }, "描述"),
        d.desc
          ? el("div", { class: "tdef-desc" }, d.desc)
          : el("div", { class: "tdef-desc muted" }, "（无描述）")),
      el("div", { class: "tdef-row" },
        el("span", { class: "tdef-label" }, `参数（${d.params.length}）`),
        d.params.length
          ? el("div", { class: "tdef-params" }, ...d.params.map((p) => el("span", { class: "tdef-param" }, p)))
          : el("div", { class: "tdef-desc muted" }, "无参数")));
    body.append(blk);
  }

  const details = el("details", { class: "tool-defs" },
    el("summary", { class: "tool-defs-head" },
      el("b", {}, "可用工具"),
      el("span", { class: "detail-sec-meta" }, `${defs.length} 个（* 为必填参数）`)),
    body);
  if (defs.length <= 8) details.open = true;
  return details;
}

// ---------------- 消息分类：真实用户输入 vs 框架自动注入 ----------------

// 框架/客户端默认以 user 角色注入的上下文标签与通知文本（小写前缀）。
// 来源：chagent、DeepSeek Harness、Codex、Claude Code。新增标签时请与
// internal/store/injected.go 同步，保证会话名与对话分类一致。
const MACHINE_USER_PREFIXES: Array<[string, string]> = [
  // —— 通用 / checkpoint ——
  ["this is an automatically generated checkpoint", "checkpoint"],
  ["this session is being continued from a previous", "会话续接"],
  ["this is an automatically generated", "checkpoint"],
  ["the approval policy changed", "审批策略通知"],
  ["the user changed the approval policy", "审批策略通知"],
  ["current runtime context", "运行时快照"],
  ["time sampled", "运行时快照"],
  ["caveat:", "注意事项"],
  ["err on the side of blocking", "权限策略"],
  ["stage 1 does not apply", "权限策略"],
  // —— DeepSeek Harness ——
  ["<goal_round>", "目标轮次"],
  ["<goal_complete>", "目标收尾"],
  ["<goal_blocked>", "目标阻塞"],
  ["background job ", "后台任务通知"],
  ["background subagent ", "子代理通知"],
  // —— chagent ——
  ["<task_round>", "任务轮次"],
  ["<task_state>", "任务状态"],
  ["<context_pressure>", "上下文压力"],
  ["<runtime_context>", "运行时快照"],
  // —— DSH / Claude 通用 ——
  ["<system-reminder>", "系统提醒"],
  ["<compacted-summary>", "压缩摘要"],
  ["<task-notification>", "任务通知"],
  ["<transcript>", "转录历史"],
  ["<ide_opened_file>", "IDE 上下文"],
  ["<ide_selection>", "IDE 选区"],
  // —— Codex ——
  ["<environment_context>", "环境上下文"],
  ["<environments_instructions>", "环境指令"],
  ["<user_instructions>", "用户指令"],
  ["<apps_instructions>", "应用指令"],
  ["<skills_instructions>", "技能指令"],
  ["<plugins_instructions>", "插件指令"],
  ["<user_shell_command>", "用户命令"],
  ["<turn_aborted>", "轮次中断"],
  ["<subagent_notification>", "子代理通知"],
  ["<recommended_plugins>", "插件推荐"],
  ["<codex_internal_context", "内部上下文"],
  ["<goal_context>", "目标上下文"],
  ["<current_time_reminder>", "时间提醒"],
  ["<model_switch>", "模型切换"],
  ["<personality_spec>", "人格设定"],
  ["<rollout_budget>", "预算提示"],
  ["<context_window_guidance>", "上下文提示"],
  ["<context_window>", "上下文窗口"],
  ["<realtime_conversation>", "实时对话"],
  ["<multi_agent_mode>", "多代理模式"],
  ["<multi_agent_role>", "多代理角色"],
  ["<collaboration_mode>", "协作模式"],
  // —— Claude Code ——
  ["<command-name>", "斜杠命令"],
  ["<command-message>", "斜杠命令"],
  ["<command-args>", "斜杠命令参数"],
  ["<bash-input>", "终端命令"],
  ["<bash-stdout>", "终端输出"],
  ["<bash-stderr>", "终端错误"],
  ["<local-command-stdout>", "本地命令输出"],
  ["<local-command-stderr>", "本地命令错误"],
  ["<local-command-caveat>", "本地命令提示"],
  ["<user-prompt-submit-hook>", "Hook 反馈"],
  ["<session-start-hook>", "Hook 输出"],
  ["<teammate-message>", "队友消息"],
  ["<channel-message>", "频道消息"],
  ["<cross-session-message>", "跨会话消息"],
  ["<tick>", "自主心跳"],
  ["<fork-boilerplate>", "分叉说明"],
  // Claude Code 合成消息（中断/拒绝/占位）
  ["[request interrupted by user]", "用户中断"],
  ["[tool use interrupted]", "工具中断"],
  ["the user doesn't want to take this action right now.", "用户取消"],
  ["the user doesn't want to proceed with this tool use.", "工具拒绝"],
  ["no response requested.", "空响应占位"],
  ["permission to use ", "权限拒绝"],
  ["permission for this tool use was denied.", "权限拒绝"],
  ["the agent proposed a plan that was rejected by the user.", "计划被拒"],
];

/** 判断 user 消息是否为框架自动注入（返回注入类型标签；真实用户输入返回 ""）。 */
function machineUserKind(text: string): string {
  const t = (text || "").toLowerCase().trim();
  if (!t) return "";
  // <session>…</session> 包裹的是真实任务本体
  if (t.startsWith("<session>")) return "";
  for (const [prefix, label] of MACHINE_USER_PREFIXES) {
    if (t.startsWith(prefix)) return label;
  }
  return "";
}

/** 消息文本摘要（折叠态一行）。 */
function textPreview(text: string, n = 160): string {
  const s = (text || "").replace(/\s+/g, " ").trim();
  return s.length > n ? s.slice(0, n) + "…" : s;
}

// renderReadable 生成可读视图的 DOM。
function renderReadable(entry: string, reqBody: string | undefined, respBody: string | undefined, errMsg: string): HTMLElement[] {
  const out: HTMLElement[] = [];
  const msgs = extractRequestMessages(entry, reqBody);
  // 工具结果映射（toolCallId → 输出），便于把「输出结果」内联进对应工具卡片
  const resultById = new Map<string, string>();
  const consumedResults = new Set<number>();
  msgs.forEach((m, i) => {
    if (m.role === "tool" && m.toolCallId) {
      resultById.set(m.toolCallId, m.text);
      consumedResults.add(i);
    }
  });
  // 兜底：无 id 的工具结果按「工具名」顺序配给同名调用
  const byName = new Map<string, string[]>();
  msgs.forEach((m, i) => {
    if (m.role === "tool" && !m.toolCallId && m.toolName) {
      const arr = byName.get(m.toolName) ?? [];
      arr.push(m.text);
      byName.set(m.toolName, arr);
      consumedResults.add(i);
    }
  });
  const toolCount = msgs.reduce((n, m) => n + (m.toolCalls?.length ?? 0), 0);
  // 用户对话轮次：真实用户输入的消息条数（排除框架自动注入）
  const userRounds = msgs.filter((m) => m.role === "user" && !machineUserKind(m.text)).length;
  if (msgs.length) {
    out.push(el("div", { class: "detail-sec-title" },
      "对话请求",
      el("span", { class: "detail-sec-meta" },
        `${msgs.length} 条消息 · ${userRounds} 轮用户对话` + (toolCount ? ` · ${toolCount} 次工具调用` : ""))));
    let round = 0;        // 轮次：每遇到一条「真实用户输入」+1
    let seq = 0;          // 消息序号（全部消息）
    let replyInRound = 0; // 本轮内助手「文本回复」序号
    let toolInRound = 0;  // 本轮内助手「工具调用」序号（自动执行，非人类回复）
    for (let mi = 0; mi < msgs.length; mi++) {
      if (consumedResults.has(mi)) continue; // 已内联到工具卡片
      const m = msgs[mi];
      seq++;
      const roleCls = m.role === "user"
        ? (machineUserKind(m.text) ? "role-user-auto" : "role-user")
        : ({ system: "role-system", user: "role-user", assistant: "role-assistant", tool: "role-tool" }[m.role] ?? "role-system");
      let roleLabel: string;
      if (m.role === "user") {
        const autoKind = machineUserKind(m.text);
        if (autoKind) {
          roleLabel = `自动注入 · ${autoKind}`;
        } else {
          round++;
          replyInRound = 0; // 新一轮：助手计数重置
          toolInRound = 0;
          roleLabel = `用户 · 第 ${round} 轮`;
        }
      } else if (m.role === "assistant") {
        // 带工具调用的助手消息 = 自动执行步骤（工具调用），不是面向用户的回复
        const isToolTurn = (m.toolCalls?.length ?? 0) > 0;
        if (isToolTurn) {
          toolInRound++;
          roleLabel = round
            ? `助手 · 第 ${round} 轮 · 工具调用 ${toolInRound}`
            : `助手 · 工具调用 ${toolInRound}`;
        } else {
          replyInRound++;
          roleLabel = round
            ? `助手 · 第 ${round} 轮 · 回复 ${replyInRound}`
            : `助手 · 回复 ${replyInRound}`;
        }
      } else if (m.role === "tool") {
        roleLabel = "工具结果" + (m.toolName && m.toolName !== m.toolCallId ? ` · ${m.toolName}` : "");
      } else {
        roleLabel = { system: "系统提示", info: "信息" }[m.role] ?? m.role;
      }
      // 系统消息：默认折叠（超长系统提示不占满页面），点击展开
      if (m.role === "system" && m.text && m.text.length > 400) {
        const sum = el("summary", { class: "msg-summary" },
          el("span", { class: "msg-seq" }, `#${seq}`),
          el("span", { class: "role role-system" }, roleLabel),
          el("span", { class: "msg-preview" }, m.text.replace(/\s+/g, " ").slice(0, 160) + "…"),
          el("span", { class: "tcall-count" }, charCount(m.text)));
        const d = el("details", { class: "msg msg-collapsible" }, sum,
          el("div", { class: "msg-body" }, renderRichText(m.text)));
        out.push(d);
        continue;
      }
      const autoKind = m.role === "user" ? machineUserKind(m.text) : "";
      // 自动注入的上下文消息：默认折叠成一行（避免淹没真实对话）
      if (autoKind && m.text) {
        const d = el("details", { class: "msg msg-collapsible msg-auto" },
          el("summary", { class: "msg-summary" },
            el("span", { class: "msg-seq" }, `#${seq}`),
            el("span", { class: "role role-user-auto" }, roleLabel),
            el("span", { class: "msg-preview" }, textPreview(m.text)),
            el("span", { class: "tcall-count" }, charCount(m.text))),
          el("div", { class: "msg-body" }, el("div", { class: "auto-body" }, m.text)));
        for (const tc of m.toolCalls ?? []) {
          let output: string | undefined;
          if (tc.id && resultById.has(tc.id)) output = resultById.get(tc.id);
          d.append(renderToolCall(tc.name, tc.args, output, false));
        }
        out.push(d);
        continue;
      }
      const box = el("div", { class: `msg role-${m.role}${m.role === "user" ? " msg-user" : ""}` },
        el("div", { class: "msg-head" },
          el("span", { class: "msg-seq" }, `#${seq}`),
          el("span", { class: "role " + roleCls }, roleLabel)));
      if (m.text) {
        // 用户/助手/系统内容富文本渲染（markdown + XML 块折叠）——
        // 系统提示通常是大段 markdown + XML 标签，折叠后可读性最好；
        // 工具结果保持原文（多为日志/JSON）
        box.append(m.role === "assistant" || m.role === "user" || m.role === "system"
          ? renderRichText(m.text) : el("div", {}, m.text));
      }
      for (const tc of m.toolCalls ?? []) {
        let output: string | undefined;
        if (tc.id && resultById.has(tc.id)) {
          output = resultById.get(tc.id);
        } else if (!tc.id && byName.has(tc.name) && byName.get(tc.name)!.length) {
          output = byName.get(tc.name)!.shift();
        }
        box.append(renderToolCall(tc.name, tc.args, output, false));
      }
      if (m.toolCallId) box.append(el("div", { class: "muted", style: "font-size:11px" }, "id: " + m.toolCallId));
      out.push(box);
    }
  } else if (reqBody) {
    out.push(el("b", {}, "对话请求"), el("pre", { class: "pre-box" }, prettyJSON(reqBody)));
  }
  const defs = renderToolDefs(entry, reqBody);
  if (defs) out.push(defs);
  const r = extractResponse(entry, respBody);
  if (r.text || r.calls.length || r.finish) {
    out.push(el("b", { style: "display:block;margin-top:12px" }, "响应"));
    const roleText = r.calls.length > 0
      ? `助手 · 工具调用${r.text ? "（含说明）" : ""}`
      : "助手 · 回复";
    const box = el("div", { class: "msg role-assistant" },
      el("div", { class: "msg-head" }, el("span", { class: "role role-assistant" }, roleText)));
    if (r.text) box.append(renderRichText(r.text));
    for (const tc of r.calls) {
      box.append(renderToolCall(tc.name, tc.args));
    }
    if (r.finish) box.append(el("div", { class: "muted", style: "font-size:11px;margin-top:4px" },
      "结束原因: " + r.finish + (entry === "anthropic" && r.finish === "tool_use" ? " (tool_calls)" : "")));
    out.push(box);
  } else if (!respBody && errMsg) {
    out.push(el("b", { style: "display:block;margin-top:12px" }, "助手回复"),
      el("div", { class: "msg" }, el("span", { class: "role role-system" }, "无响应"),
        el("div", { class: "err" }, errMsg)));
  } else if (respBody) {
    out.push(el("b", { style: "display:block;margin-top:12px" }, "助手回复"),
      el("pre", { class: "pre-box" }, prettyJSON(respBody)));
  }
  if (!out.length) out.push(el("p", { class: "muted" }, "（无内容）"));
  return out;
}

/** 概览指标小项。 */
function ovItem(label: string, value: string, tone: string): HTMLElement {
  return el("div", { class: "ov-item" },
    el("span", { class: "ov-k" }, label),
    el("b", { class: `ov-v ${tone}` }, value));
}

/** 请求头区块：标题 + 复制 + JSON 表格（原文切换）。 */
function headerBlock(title: string, raw: string | undefined): HTMLElement {
  if (!raw) return el("div", { class: "sub-sec" }, el("div", { class: "sub-sec-head" }, el("b", {}, title),
    el("span", { class: "muted" }, "（无记录）")));
  const pretty = prettyJSON(raw);
  return el("div", { class: "sub-sec" },
    el("div", { class: "sub-sec-head" }, el("b", {}, title),
      el("span", { class: "spacer" }),
      el("button", { class: "mini", onclick: () => copyText(raw) }, "复制")),
    jsonTableView(pretty) ?? el("pre", { class: "code-block" }, pretty));
}

/** Token 用量表。 */
function tokenUsageTable(l: RequestLog): HTMLElement {
  const cached = l.cache_read_tokens ?? 0;
  const created = l.cache_creation_tokens ?? 0;
  const uncached = Math.max(0, l.prompt_tokens - cached - created);
  const hitRate = l.prompt_tokens ? ((cached / l.prompt_tokens) * 100).toFixed(1) + "%" : "—";
  return el("div", { class: "sub-sec" },
    el("div", { class: "sub-sec-head" }, el("b", {}, "Token 用量"),
      el("span", { class: "muted" }, "输入含缓存读取/写入（计费口径）")),
    el("div", { class: "table-wrap" }, el("table", { class: "kv-table" },
      el("thead", {}, el("tr", {},
        el("th", {}, "项目"), el("th", { class: "numeric" }, "tokens"), el("th", {}, "说明"))),
      el("tbody", {},
        el("tr", {}, el("td", {}, "未缓存输入"), el("td", { class: "numeric" }, fmtNum(uncached)), el("td", { class: "dim" }, "直接发送的输入")),
        el("tr", {}, el("td", {}, "缓存命中（读取）"), el("td", { class: "numeric t-ok" }, fmtNum(cached)), el("td", { class: "dim" }, `命中率 ${hitRate}`)),
        el("tr", {}, el("td", {}, "缓存写入（新建）"), el("td", { class: "numeric" }, fmtNum(created)), el("td", { class: "dim" }, "写入缓存的部分")),
        el("tr", {}, el("td", {}, "输入总量"), el("td", { class: "numeric" }, fmtNum(l.prompt_tokens)), el("td", { class: "dim" }, "未缓存 + 命中 + 写入")),
        el("tr", {}, el("td", {}, "输出"), el("td", { class: "numeric" }, fmtNum(l.completion_tokens)), el("td", { class: "dim" }, "")),
        el("tr", { class: "kv-total" }, el("td", {}, "总计"), el("td", { class: "numeric" }, fmtNum(l.total_tokens)), el("td", { class: "dim" }, ""))))));
}

/** 复制文本并提示。 */
function copyText(text: string): void {
  void navigator.clipboard.writeText(text).then(
    () => toast("已复制", "ok"),
    () => toast("复制失败", "err"),
  );
}

/** 键值对网格（详情概要区）。 */
function kvGrid(items: Array<[string, Node | string]>): HTMLElement {
  return el("div", { class: "kv-grid" }, ...items.map(([k, v]) =>
    el("div", { class: "kv" },
      el("span", { class: "kv-k" }, k),
      el("div", { class: "kv-v" }, typeof v === "string" ? v : v))));
}


function contentSection(title: string, content: string | undefined): HTMLElement {
  const text = content && content !== "" ? content : "（无）";
  let shown: string;
  try {
    shown = JSON.stringify(JSON.parse(text), null, 2); // JSON 美化；SSE 等原样展示
  } catch {
    shown = text;
  }
  // JSON 内容：默认按字段逐行展示，可切换为原文
  const jsonView = (() => {
    try { JSON.parse(text); return jsonTableView(text); } catch { return null; }
  })();
  const pre = jsonView ? null : el("pre", { class: "pre-box" }, shown);
  return el("div", { class: "section" },
    el("div", { class: "row" },
      el("b", {}, title),
      el("span", { class: "muted" }, `${text.length.toLocaleString()} 字符`),
      el("span", { class: "spacer" }),
      el("button", {
        class: "mini",
        onclick: () => { void navigator.clipboard.writeText(text); toast("已复制完整内容", "ok"); },
      }, "复制完整内容")),
    jsonView ?? pre);
}

  target.append(card("请求记录",
    el("div", { class: "row" },
      el("label", {}, "模型", model),
      el("label", {}, "状态", status),
      el("label", {}, "调用方", caller),
      el("label", {}, "会话", sessionSel),
      el("label", {}, "日期", dateSel),
      el("label", {}, "每页", limit),
      el("button", { class: "mini primary", onclick: () => { offset = 0; void load(); } }, "查询"),
      el("button", { class: "mini", onclick: () => { offset = 0; dateSel.value = new Date().toISOString().slice(0, 10); void load(); } }, "今天"),
      el("span", { class: "spacer" }),
      el("button", {
        class: "mini",
        onclick: async () => {
          if (!confirm("确定清空全部请求记录？此操作不可恢复。")) return;
          try {
            await api.del("/admin/logs/requests");
            toast("请求记录已清空", "ok");
            void renderRequests();
          } catch (e) { toast(String(e), "err"); }
        },
      }, "清空记录")),
    box));
  void load();
}

// ---------- failure logs ----------

async function renderFailures(target: HTMLElement = view): Promise<void> {
  clear(target);
  const channel = el("select", { style: "width:170px" },
    el("option", { value: "" }, "全部模型配置"));
  const limit = el("input", { type: "number", value: "100", style: "width:80px" });
  // 分页：offset 为行偏移，limit 输入为页大小；改筛选条件回到第 1 页
  let offset = 0;
  const pageSize = (): number => Math.max(1, parseInt((limit as HTMLInputElement).value || "100", 10) || 100);
  void api.get<{ channels: { id: number; name: string }[] }>("/admin/channels").then(({ channels }) => {
    for (const c of channels) {
      channel.append(el("option", { value: String(c.id) }, c.name));
    }
  }).catch(() => {});
  const box = el("div", {});

  const load = async (): Promise<void> => {
    const q = new URLSearchParams({
      limit: String(pageSize()),
      channel_id: (channel as HTMLSelectElement).value,
      offset: String(offset),
    });
    const { failures, total } = await api.get<{ failures: FailureLog[]; total: number }>(`/admin/logs/failures?${q}`);
    if (unchanged(box, JSON.stringify([total, failures]))) return;
    clear(box);
    box.append(table(
      ["时间", "模型配置", "Provider", "上游模型", "类型", "HTTP", "详情"],
      failures.map((fl) => [
        el("td", { class: "muted" }, fmtTime(fl.ts)),
        el("td", {}, fl.channel_name),
        el("td", {}, fl.provider),
        el("td", {}, fl.upstream_model),
        el("td", {}, pill(kindLabel(fl.kind), fl.kind.startsWith("circuit") ? "src" : "off"),
          el("div", { class: "muted", style: "font-size:11px" }, fl.kind)),
        el("td", {}, fl.http_status ? String(fl.http_status) : "—"),
        el("td", { class: "muted", title: fl.detail }, fl.detail),
      ])));
    box.append(pagerRow(total, offset, pageSize(), (off) => { offset = off; void load(); }));
    activeReloader = () => { void load().catch(() => {}); };
  };
  void load();

  target.append(card("故障记录（上游失败 / 熔断状态变迁）",
    el("div", { class: "row" },
      el("span", { class: "muted" }, "熔断状态变迁一并记录于此"),
      channel,
      limit,
      el("button", { class: "mini primary", onclick: () => { offset = 0; void load(); } }, "查询"),
      el("span", { class: "spacer" }),
      el("button", {
        class: "mini",
        onclick: async () => {
          if (!confirm("确定清空全部故障记录？此操作不可恢复。")) return;
          try {
            await api.del("/admin/logs/failures");
            toast("故障记录已清空", "ok");
            offset = 0;
            void load();
          } catch (e) { toast(String(e), "err"); }
        },
      }, "清空故障")),
    box));
}

// ---------- stats & breakers ----------

async function renderStats(target: HTMLElement = view): Promise<void> {
  // 先取数再渲染：不在等待期间清空容器（避免自动刷新时页面闪烁/塌陷）
  const [{ stats }, { breakers }, sched, storage, poolStatus, ts] = await Promise.all([
    api.get<{ stats: StatsRow[] }>("/admin/stats?hours=24"),
    api.get<{ breakers: BreakerStatus[] }>("/admin/breakers"),
    api.get<SchedulerSnapshot>("/admin/scheduler"),
    api.get<StorageStats>("/admin/stats/storage"),
    api.get<{ pools: PoolStatus[]; waiting: number }>("/admin/pools/status?hours=24"),
    api.get<{ points: TimePoint[] }>("/admin/stats/timeseries?hours=24"),
  ]);
  const channelNames = await loadChannelNames();

  // 各维度一个 tab，避免长表格平铺；自动刷新保留当前页签
  const statsTabs = subTabs([
    {
      id: "sched", label: `并发调度（${sched.slots.length} 槽位${sched.waiting ? ` · 排队 ${sched.waiting}` : ""}）`,
      render: () => card("并发调度（模型配置 × 模型）",
        el("p", { class: "muted" },
          `每配置×模型独立限并发：初始上限 ${sched.config.initial_concurrency}、自适应封顶 ${sched.config.max_concurrency}；`,
          `上游 429 → 上限 -1 并冷却 ${sched.config.rate_limit_cooldown_sec}s；成功且饱和 → 上限 +1。`,
          el("br"),
          `限流按上游文案细分：云端限流（云厂商配额）、网关限流（中转网关自身限流）；两者都只冷却不熔断。`,
          el("br"),
          `TPM/分钟：配置×模型维度的额度（未显式配置时从 default_tpm=${sched.config.default_tpm} 起步自动升降），`,
          `由该配置该模型的所有 API 令牌共享——令牌再多也不放大额度；同配置不同模型各自独立。`,
          el("br"),
          sched.config.queue_wait_sec > 0
            ? `全部候选满载/配额用尽时排队等待（最长 ${sched.config.queue_wait_sec}s）而非硬打上游。当前排队：${sched.waiting} 个请求。`
            : `全部候选满载/配额用尽时不强制排队（queue_wait_sec=0），立即返回 429 congested。当前排队：${sched.waiting} 个请求。`,
          el("br"),
          el("b", {}, `仅展示最近 ${Math.round(sched.config.scheduler_recent_sec / 60)} 分钟内被请求过的 模型配置×模型 槽位`),
          "（长期没有请求的不在列表占位；在途/冷却/TPM 等待中的槽位始终保留）。"),
        (() => {
          if (sched.slots.length === 0) {
            return el("p", { class: "muted" },
              `最近 ${Math.round(sched.config.scheduler_recent_sec / 60)} 分钟内没有请求经过调度器（无活跃槽位）。`,
              el("br"), "发起请求后即会出现对应 模型配置×模型 的实时状态。");
          }
          const rank = (st: string): number =>
            ({ busy: 0, active: 1, cooling: 2, tpm_wait: 3, idle: 4 } as Record<string, number>)[st] ?? 5;
          const rows = sched.slots.slice().sort((a, b) => {
            if (rank(a.state) !== rank(b.state)) return rank(a.state) - rank(b.state);
            if (a.channel_id !== b.channel_id) return a.channel_id - b.channel_id;
            return a.model.localeCompare(b.model);
          });
          const loaded = rows.filter((x) => x.state === "busy" || x.state === "active").length;
          const cooling = rows.filter((x) => x.state === "cooling" || x.state === "tpm_wait").length;
          const idle = rows.filter((x) => x.state === "idle").length;
          return el("div", {},
            kpiRow(
              kpi("配置×模型槽位", String(rows.length), "全部启用的模型配置（含从未使用）", "mute"),
              kpi("有负载", String(loaded), "active / busy", loaded ? "warn" : "ok"),
              kpi("冷却/配额等待", String(cooling), "cooling / tpm_wait", cooling ? "err" : "ok"),
              kpi("空闲可接单", String(idle), "idle", "ok"),
            ),
            table(["模型配置", "模型", "状态", "最近请求", "在途", "TPM（学习/上限）", "成功", "失败", "限流"],
              rows.map(slotRow(channelNames))));
        })()),
    },
    {
      id: "pools", label: `模型池（${poolStatus.pools.length}）`,
      render: () => {
        let req = 0, ok = 0, fail = 0;
        for (const p of poolStatus.pools) { req += p.requests; ok += p.recent_successes; fail += p.recent_failures; }
        const rows = poolStatus.pools.map((p) => [
          el("td", { class: "primary" }, p.pool_name),
          el("td", {}, p.is_default ? pill("默认池", "on") : pill("自定义", "off")),
          el("td", { class: "num" }, String(p.channel_count)),
          el("td", { class: "num" }, String(p.slots)),
          el("td", { class: "num" }, String(p.in_flight)),
          el("td", { class: "num" }, String(p.capacity)),
          el("td", { class: "num t-ok" }, fmtNum(p.recent_successes)),
          el("td", { class: `num ${p.recent_failures ? "t-err" : "t-mute"}` }, fmtNum(p.recent_failures)),
          el("td", { class: "num dim" }, `${fmtNum(p.avg_ms)} ms`),
        ]);
        return card("模型池状态（近 24h）",
          el("p", { class: "muted" },
            "池维度只读汇总：槽位/容量来自并发调度器，成功/失败取近 24h 请求口径；",
            `全局排队中请求：${poolStatus.waiting} 个。`),
          kpiRow(
            kpi("模型池", String(poolStatus.pools.length), "隔离集合", "mute"),
            kpi("近 24h 请求", fmtNum(req), "所有池合计", "mute"),
            kpi("成功", fmtNum(ok), "最终成功请求", "ok"),
            kpi("失败", fmtNum(fail), fail ? "需关注" : "无失败", fail ? "err" : "ok"),
          ),
          table(["模型池", "类型", "配置数", "槽位", "在途", "容量", "近24h成功", "近24h失败", "平均耗时"], rows),
          (() => {
            const buckets = Array.from(new Set(ts.points.map((p) => p.bucket))).sort();
            if (!buckets.length) return el("p", { class: "muted" }, "暂无请求曲线数据");
            const labels = buckets.map((b) => formatBucketLabel(b, 24));
            return el("div", { class: "chart-block" },
              el("div", { class: "chart-title" }, "近 24h 各池请求数"),
              curveChart(labels, curveSeriesFromPoints(ts.points, "requests")),
              el("div", { class: "chart-title" }, "近 24h 各池失败数"),
              curveChart(labels, curveSeriesFromPoints(ts.points, "failures")));
          })());
      },
    },
    {
      id: "channels", label: "模型配置统计（近 24h）",
      render: () => {
        // 关键指标提炼：总请求 / 成功率 / 失败数 / 平均耗时（KPI 优先展示）
        let req = 0, ok = 0, fail = 0, msWeighted = 0;
        for (const s of stats) {
          req += s.requests; ok += s.successes; fail += s.failures;
          msWeighted += s.avg_ms * s.requests;
        }
        const rt = rateTone(req, ok);
        const avgMs = req ? Math.round(msWeighted / req) : 0;
        const children: Node[] = [];
        if (stats.length === 0) {
          children.push(el("p", { class: "muted" }, "暂无请求"));
        } else {
          children.push(kpiRow(
            kpi("总请求", fmtNum(req), "近 24 小时", "mute"),
            kpi("成功率", rt.text, `成功 ${fmtNum(ok)} · 失败 ${fmtNum(fail)}`,
              rt.cls === "t-ok" ? "ok" : rt.cls === "t-warn" ? "warn" : "err"),
            kpi("失败请求", fmtNum(fail), fail ? "需关注" : "无失败", fail ? "err" : "ok"),
            kpi("平均耗时", `${fmtNum(avgMs)} ms`, "按请求数加权", avgMs > 20000 ? "warn" : "mute"),
          ));
          children.push(table(["模型配置", "请求", "成功", "失败", "成功率", "平均耗时"],
            [...stats].sort((a, b) => b.requests - a.requests).map((s) => {
              const t = rateTone(s.requests, s.successes);
              return [
                el("td", { class: "primary" }, s.channel_name),
                el("td", { class: "numeric" }, fmtNum(s.requests)),
                el("td", { class: "numeric t-ok" }, fmtNum(s.successes)),
                el("td", { class: `numeric ${s.failures ? "t-err" : "t-mute"}` }, fmtNum(s.failures)),
                el("td", { class: t.cls }, t.text),
                el("td", { class: `numeric ${s.avg_ms > 20000 ? "t-warn" : "dim"}` }, `${fmtNum(s.avg_ms)} ms`),
              ];
            })));
        }
        return card("模型配置统计（近 24h）", ...children);
      },
    },
    {
      id: "breaker", label: `熔断器（${breakers.length}）`,
      render: () => card("熔断器状态（模型配置 × 模型 · 仅 token 失效）",
        el("p", { class: "muted" },
          "熔断只针对「模型配置真实不可用」：token 失效（401/403，需换密钥/修配置才能恢复）。",
          el("br"),
          "限流（429）、限费（402/420）、超时/连接失败/5xx 都属于「暂时不可用但会自动或外部恢复」，",
          "只做短暂冷却与指数退避，不会把配置打成不可用。"),
        breakers.length === 0
          ? el("p", { class: "muted" }, "所有模型配置正常（closed）")
          : table(["模型配置", "模型", "状态", "连续失败", "原因", "恢复倒计时"],
              breakers.map((b) => [
                el("td", {}, channelNames.get(b.channel_id) ?? `#${b.channel_id}`),
                el("td", {}, b.model || "—"),
                el("td", {}, pill(b.state, b.state === "closed" ? "on" : "off")),
                el("td", {}, String(b.consecutive_failures)),
                el("td", {}, b.reason === "auth" ? "token 失效" : (b.reason || "—")),
                el("td", {}, b.recover_in_ms !== undefined ? Math.ceil(b.recover_in_ms / 1000) + "s" : "—"),
              ]))),
    },
    {
      id: "storage", label: "存储去重",
      render: () => card("请求内容存储（全局内容寻址去重）",
        el("p", { class: "muted" },
          "请求/响应的四段内容按 CDC 分块、sha256 内容寻址存储：",
          el("b", {}, "相同文本全局只存一份"),
          "——不区分令牌、用户、模型配置、会话；不同请求的清单（manifest）指向同一批单元。"),
        kpiRow(
          kpi("去重节省", `${storage.saved_percent.toFixed(1)}%`, "相同文本全局只存一份", "ok"),
          kpi("去重比", `${storage.dedup_ratio.toFixed(1)}x`, "逻辑体积 / 实际存储", "ok"),
          kpi("实际存储", fmtBytes(storage.stored_bytes), `未去重需 ${fmtBytes(storage.logical_bytes)}`, "mute"),
          kpi("唯一数据单元", fmtNum(storage.unique_units), `清单引用 ${fmtNum(storage.manifest_refs)} 次`, "mute"),
        )),
    },
  ], subTabState.status ?? "sched");
  subTabState.status = statsTabs.current();
  statsTabs.onChange((id) => { subTabState.status = id; });
  // 数据未变化则不重建 DOM（自动刷新零闪烁）
  const sig = JSON.stringify([stats, breakers, sched.slots, sched.waiting, storage, poolStatus, ts]);
  if (unchanged(target, sig) && target.childElementCount > 0) return;
  replaceContent(target, [statsTabs.bar, statsTabs.panel]);
}

/** 模型配置名缓存（并发/熔断表按 channel_id 显示名称）。 */
async function loadChannelNames(): Promise<Map<number, string>> {
  try {
    const { channels } = await api.get<{ channels: { id: number; name: string }[] }>("/admin/channels");
    return new Map(channels.map((c) => [c.id, c.name]));
  } catch {
    return new Map();
  }
}

function slotRow(channelNames: Map<number, string>): (s: SlotStatus) => HTMLElement[] {
  return (s: SlotStatus) => [
    el("td", {}, channelNames.get(s.channel_id) ?? `#${s.channel_id}`),
    el("td", {}, s.model),
    el("td", {}, slotStatePill(s.state, s.cool_reason),
      (s.state === "cooling" || s.state === "tpm_wait") && s.recover_in_ms !== undefined
        ? el("span", { class: "muted", style: "font-size:11px;margin-left:6px" }, Math.ceil(s.recover_in_ms / 1000) + "s")
        : null),
    el("td", { class: "dim", title: s.last_used_at || "" }, s.last_used_ago_ms !== undefined
      ? (s.last_used_ago_ms < 60_000
          ? `${Math.max(1, Math.round(s.last_used_ago_ms / 1000))}s 前`
          : `${Math.round(s.last_used_ago_ms / 60_000)}m 前`)
      : "—"),
    el("td", {}, ratioCell(s.in_flight, s.limit)),
    el("td", { class: "cell-tpm" },
      s.tpm > 0
        ? el("div", {}, ratioCell(s.tpm_used, Math.max(1, s.learned_rpm ?? s.tpm)),
            el("div", { class: "cell-note" }, `学习 ${s.learned_rpm ?? "—"}/min · 上限 ${s.tpm}`))
        : el("span", { class: "t-mute" }, "不限")),
    el("td", { class: "ok" }, String(s.successes)),
    el("td", { class: "err" }, String(s.failures)),
    el("td", {}, s.rate_limited ? String(s.rate_limited) : "—"),
  ];
}

// ---------- usage stats（按目标分组展示：模型 / 令牌 / 模型配置 / 日）----------

// ---------------- 信息层级组件 ----------------

/** 仅时间（HH:mm:ss）：请求日志时间列不展示日期，完整时间放 title 悬停查看。 */
function fmtTimeOnly(ts: string): string {
  const d = new Date(ts);
  if (isNaN(d.getTime())) return ts;
  const p = (n: number): string => String(n).padStart(2, "0");
  return `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

/** KPI 卡：突出页面最关键的数字（一屏可见）。tone: ok/warn/err/mute。 */
function kpi(label: string, value: string, sub?: string, tone?: "ok" | "warn" | "err" | "mute"): HTMLElement {
  const cls = tone ? ` k-${tone}` : "";
  return el("div", { class: `kpi${cls}` },
    el("div", { class: "kpi-k" }, label),
    el("div", { class: "kpi-v" }, value),
    sub ? el("div", { class: "kpi-sub" }, sub) : null);
}

/** KPI 行容器。 */
function kpiRow(...items: Node[]): HTMLElement {
  return el("div", { class: "kpi-row" }, ...items);
}

/** 成功率着色：≥99% 绿、≥95% 黄、否则红（一眼看出健康度）。 */
function rateTone(requests: number, successes: number): { text: string; cls: string } {
  if (!requests) return { text: "—", cls: "t-mute" };
  const r = (successes / requests) * 100;
  const text = r.toFixed(1) + "%";
  if (r >= 99) return { text, cls: "t-ok" };
  if (r >= 95) return { text, cls: "t-warn" };
  return { text, cls: "t-err" };
}

/** 用量比例条（在途/上限、TPM 用量）：紧张度着色 + 数值。 */
function ratioCell(used: number, limit: number): HTMLElement {
  if (limit <= 0) return el("span", { class: "ratio-txt" }, "不限");
  const pct = Math.min(100, Math.round((used / limit) * 100));
  const cls = pct >= 100 ? "err" : pct >= 80 ? "warn" : "";
  return el("span", { class: "ratio" },
    el("span", { class: `ratio-bar ${cls}` }, el("i", { style: `width:${pct}%` })),
    el("span", { class: "ratio-txt" }, `${used} / ${limit}`));
}

function fmtNum(n: number): string {
  return Number(n || 0).toLocaleString();
}

/** 字节格式化（B/KB/MB/GB）。 */
function fmtBytes(n: number): string {
  const v = Number(n || 0);
  if (v >= 1 << 30) return (v / (1 << 30)).toFixed(2) + " GB";
  if (v >= 1 << 20) return (v / (1 << 20)).toFixed(1) + " MB";
  if (v >= 1 << 10) return (v / (1 << 10)).toFixed(0) + " KB";
  return v + " B";
}

/** 紧凑数字：≥1 亿显示为 x.xx 亿，≥1 万显示为 x.x 万，便于一眼比较。 */
function fmtShort(n: number): string {
  const v = Number(n || 0);
  if (v >= 1e8) return (v / 1e8).toFixed(2) + " 亿";
  if (v >= 1e4) return (v / 1e4).toFixed(1) + " 万";
  return v.toLocaleString();
}

/** 分组：同一目标的合计 + 该目标下的明细行。 */
interface UsageGroup {
  label: string;
  hint?: string;
  total: UsageStat;
  children: UsageStat[];
  childCols: ("token" | "channel" | "model")[];
}

const ZERO_STAT = (): UsageStat => ({
  day: "", token_id: 0, token_name: "", channel_id: 0, channel_name: "", model: "",
  requests: 0, successes: 0, failures: 0, input_tokens: 0, output_tokens: 0,
  total_tokens: 0, cache_read_tokens: 0, cache_creation_tokens: 0, updated_at: "",
});

/** 把明细行累加成合计。 */
function sumStats(rows: UsageStat[]): UsageStat {
  const t = ZERO_STAT();
  for (const r of rows) {
    t.requests += r.requests; t.successes += r.successes; t.failures += r.failures;
    t.input_tokens += r.input_tokens; t.output_tokens += r.output_tokens;
    t.total_tokens += r.total_tokens;
    t.cache_read_tokens += r.cache_read_tokens;
    t.cache_creation_tokens += r.cache_creation_tokens;
    if (r.updated_at > t.updated_at) t.updated_at = r.updated_at;
  }
  return t;
}

/** 指标摘要（块头用，一行展示核心数字）。 */
function metricLine(st: UsageStat): HTMLElement {
  const rate = st.requests ? ((st.successes / st.requests) * 100).toFixed(1) + "%" : "—";
  const cacheRate = st.input_tokens ? ((st.cache_read_tokens / st.input_tokens) * 100).toFixed(0) + "%" : "—";
  return el("div", { class: "usage-metrics" },
    metricChip("请求", fmtNum(st.requests), `成功 ${fmtNum(st.successes)} · 失败 ${fmtNum(st.failures)} · 成功率 ${rate}`),
    metricChip("总 token", fmtShort(st.total_tokens), fmtNum(st.total_tokens)),
    metricChip("缓存命中", `${fmtShort(st.cache_read_tokens)} · ${cacheRate}`, fmtNum(st.cache_read_tokens)),
    metricChip("输入", fmtShort(st.input_tokens), fmtNum(st.input_tokens)),
    metricChip("输出", fmtShort(st.output_tokens), fmtNum(st.output_tokens)),
    metricChip("缓存写入", fmtShort(st.cache_creation_tokens), fmtNum(st.cache_creation_tokens)),
  );
}

function metricChip(label: string, value: string, title: string): HTMLElement {
  return el("span", { class: "usage-chip", title },
    el("span", { class: "usage-chip-k" }, label),
    el("b", {}, value));
}

/** 明细表（分组内）。 */
function breakdownTable(rows: UsageStat[], cols: ("token" | "channel" | "model")[]): HTMLElement {
  const headLabels: Record<string, string> = { token: "令牌", channel: "模型配置", model: "实际模型" };
  const headers = [...cols.map((c) => headLabels[c]),
    "请求", "成功", "失败", "输入", "输出", "总 token", "缓存命中", "缓存写入"];
  const bodyRows = rows.map((r) => {
    const dimCells = cols.map((c) => {
      if (c === "token") return el("td", {}, r.token_name || `#${r.token_id}`);
      if (c === "channel") return el("td", {}, r.channel_name || `#${r.channel_id}`);
      return el("td", {}, el("code", {}, r.model));
    });
    return el("tr", {}, ...dimCells,
      el("td", {}, fmtNum(r.requests)),
      el("td", { class: "ok" }, fmtNum(r.successes)),
      el("td", { class: "err" }, fmtNum(r.failures)),
      el("td", {}, fmtNum(r.input_tokens)),
      el("td", {}, fmtNum(r.output_tokens)),
      el("td", {}, fmtNum(r.total_tokens)),
      el("td", {}, fmtNum(r.cache_read_tokens)),
      el("td", {}, fmtNum(r.cache_creation_tokens)));
  });
  const thead = el("thead", {}, el("tr", {}, ...headers.map((h) => el("th", {}, h))));
  const tbody = el("tbody", {}, ...bodyRows);
  return el("div", { class: "table-wrap" }, el("table", { class: "usage-sub" }, thead, tbody));
}

/** 用量统计分组块的展开状态记忆（键 = 视图|分组名）。
 *  自动刷新会重建 DOM，若每次都按"前 3 个展开"初始化，用户手动折叠的块
 *  会被重新展开——因此把用户的折叠/展开操作记下来，重建时还原。 */
const usageGroupOpen = new Map<string, boolean>();

/** 一个目标一块：块头（目标名 + 合计指标）+ 块内拆分明细。 */
function usageGroupBlock(g: UsageGroup, open: boolean): HTMLDetailsElement {
  return el("details", { class: "usage-group", ...(open ? { open: true } : {}) } as unknown as Record<string, string>,
    el("summary", { class: "usage-group-head" },
      el("span", { class: "usage-group-title" }, g.label),
      g.hint ? el("span", { class: "muted", style: "font-size:12px" }, g.hint) : null,
      metricLine(g.total)),
    g.children.length === 0
      ? el("p", { class: "muted" }, "无拆分数据")
      : breakdownTable(g.children, g.childCols)) as HTMLDetailsElement;
}

/** 由明细行按某维度分组。 */
function groupDetail(detail: UsageStat[], by: "token" | "channel"): UsageGroup[] {
  const keyOf = (r: UsageStat): string => by === "token" ? `${r.token_id}` : `${r.channel_id}`;
  const labelOf = (r: UsageStat): string => by === "token" ? (r.token_name || `#${r.token_id}`) : (r.channel_name || `#${r.channel_id}`);
  const buckets = new Map<string, UsageStat[]>();
  for (const r of detail) {
    const k = keyOf(r);
    if (!buckets.has(k)) buckets.set(k, []);
    buckets.get(k)!.push(r);
  }
  const out: UsageGroup[] = [];
  for (const [, rows] of buckets) {
    out.push({
      label: labelOf(rows[0]),
      total: sumStats(rows),
      children: [...rows].sort((a, b) => b.total_tokens - a.total_tokens),
      childCols: by === "token" ? ["model", "channel"] : ["model", "token"],
    });
  }
  return out.sort((a, b) => b.total.total_tokens - a.total.total_tokens);
}

async function renderTokenStats(target: HTMLElement = view): Promise<void> {
  clear(target); // 进入页面时初始化（后续自动刷新只更新数据区）
  const today = new Date().toISOString().slice(0, 10);
  const dateSel = el("input", { type: "date", value: today, style: "width:150px" });
  const rangeSel = el("select", { style: "width:120px" },
    el("option", { value: "day" }, "单日"),
    el("option", { value: "7" }, "近 7 天"),
    el("option", { value: "30" }, "近 30 天"),
  );
  const tokenSel = el("select", { style: "width:170px" }, el("option", { value: "" }, "全部令牌"));
  const channelSel = el("select", { style: "width:170px" }, el("option", { value: "" }, "全部模型配置"));
  void api.get<{ tokens: Token[] }>("/admin/tokens").then(({ tokens }) => {
    for (const t of tokens) tokenSel.append(el("option", { value: String(t.id) }, t.name));
  }).catch(() => {});
  void api.get<{ channels: Channel[] }>("/admin/channels").then(({ channels }) => {
    for (const c of channels) channelSel.append(el("option", { value: String(c.id) }, c.name));
  }).catch(() => {});

  const summary = el("div", {});
  const viewsBox = el("div", {});
  let latestDataRedraw = (): void => {};
  let timer: number | undefined;
  let latest: UsageStatsResponse | undefined;

  const query = (): string => {
    const q = new URLSearchParams();
    const mode = (rangeSel as HTMLSelectElement).value;
    const d = (dateSel as HTMLInputElement).value || today;
    if (mode === "day") {
      q.set("date", d);
    } else {
      const days = Number(mode);
      const from = new Date(d + "T00:00:00Z");
      from.setUTCDate(from.getUTCDate() - (days - 1));
      q.set("from", from.toISOString().slice(0, 10));
      q.set("to", d);
    }
    const tk = (tokenSel as HTMLSelectElement).value;
    if (tk) q.set("token_id", tk);
    const ch = (channelSel as HTMLSelectElement).value;
    if (ch) q.set("channel_id", ch);
    return q.toString();
  };

  /** 各视图的分组数据。 */
  const buildGroups = (d: UsageStatsResponse, view: "model" | "token" | "channel" | "day"): UsageGroup[] => {
    if (view === "model") {
      return d.by_model.map((m) => ({
        label: m.model,
        hint: `${fmtNum(m.requests)} 次请求`,
        total: m,
        children: d.detail.filter((r) => r.model === m.model).sort((a, b) => b.total_tokens - a.total_tokens),
        childCols: ["token", "channel"],
      }));
    }
    if (view === "token" || view === "channel") {
      return groupDetail(d.detail, view);
    }
    return d.daily.map((day) => ({
      label: day.day,
      hint: `${fmtNum(day.requests)} 次请求`,
      total: day,
      children: d.by_day_model.filter((r) => r.day === day.day).sort((a, b) => b.total_tokens - a.total_tokens),
      childCols: ["model"],
    }));
  };

  /** 一个视图 = 一组可折叠块（同一目标集中展示）。 */
  const viewPanel = (view: "model" | "token" | "channel" | "day"): Node => {
    const d = latest;
    if (!d) return el("p", { class: "muted" }, "加载中…");
    const groups = buildGroups(d, view);
    if (groups.length === 0) return el("p", { class: "muted" }, "该区间暂无数据");
    const box = el("div", {});
    groups.forEach((grp, i) => {
      const key = view + "|" + grp.label;
      const open = usageGroupOpen.has(key) ? usageGroupOpen.get(key)! : i < 3;
      const blk = usageGroupBlock(grp, open);
      blk.addEventListener("toggle", () => usageGroupOpen.set(key, blk.open));
      box.append(blk);
    });
    return box;
  };

  // 4 个 tab：按模型 / 按令牌 / 按模型配置 / 按日（一次只显示一个视图）
  const tabs = subTabs([
    { id: "model", label: "按模型（总模型量）", render: () => viewPanel("model") },
    { id: "token", label: "按令牌", render: () => viewPanel("token") },
    { id: "channel", label: "按模型配置", render: () => viewPanel("channel") },
    { id: "day", label: "按日", render: () => viewPanel("day") },
  ], subTabState.usage ?? "model");
  viewsBox.append(tabs.bar, tabs.panel);
  subTabState.usage = tabs.current();
  tabs.onChange((id) => { subTabState.usage = id; });
  latestDataRedraw = () => tabs.redraw();

  const load = async (): Promise<void> => {
    latest = await api.get<UsageStatsResponse>(`/admin/stats/tokens?${query()}`);
    const t = latest.totals;
    const g = latest.grand;
    // 数据未变化则跳过重建（自动刷新零闪烁、不打断阅读）
    if (unchanged(summary, JSON.stringify([latest]))) return;
    const cacheRate = t.input_tokens ? ((t.cache_read_tokens / t.input_tokens) * 100).toFixed(1) + "%" : "—";
    const summaryNodes: Node[] = [
      el("div", { class: "usage-summary-title", style: "margin:2px 0 8px" }, "当前筛选区间"),
      kpiRow(
        kpi("请求数", fmtNum(t.requests), `成功 ${fmtNum(t.successes)} · 失败 ${fmtNum(t.failures)}`, "mute"),
        kpi("总 token", fmtShort(t.total_tokens), `精确 ${fmtNum(t.total_tokens)}`),
        kpi("输入 / 输出", `${fmtShort(t.input_tokens)} / ${fmtShort(t.output_tokens)}`, "计费口径（输入含缓存）", "mute"),
        kpi("缓存命中率", cacheRate, `命中 ${fmtShort(t.cache_read_tokens)} · 写入 ${fmtShort(t.cache_creation_tokens)}`, "ok"),
      ),
      el("div", { class: "usage-summary-title", style: "margin:14px 0 8px" }, "历史总量（有史以来）"),
      kpiRow(
        kpi("历史请求数", fmtNum(g.requests), "", "mute"),
        kpi("历史总 token", fmtShort(g.total_tokens), `精确 ${fmtNum(g.total_tokens)}`),
        kpi("历史输入 / 输出", `${fmtShort(g.input_tokens)} / ${fmtShort(g.output_tokens)}`, "", "mute"),
        kpi("历史缓存命中", fmtShort(g.cache_read_tokens), `写入 ${fmtShort(g.cache_creation_tokens)}`, "ok"),
      ),
      el("p", { class: "muted", style: "font-size:12px" },
        `当前区间涉及 令牌 ${t.tokens} 个 · 模型配置 ${t.channels} 个 · 模型 ${t.models} 个；`,
        "每个目标一个块：块头是合计，点击展开该目标的拆分明细。"),
    ];
    replaceContent(summary, summaryNodes);
    // 只重绘当前页签面板：页签选中态保持，不跳回第一项
    latestDataRedraw();
  };

  const autoRefresh = el("input", {
    type: "checkbox", ...(subTabState.usageAuto === "0" ? {} : { checked: true }),
  } as unknown as Record<string, string>) as HTMLInputElement;
  const schedule = (): void => {
    if (timer !== undefined) window.clearInterval(timer);
    timer = undefined;
    subTabState.usageAuto = autoRefresh.checked ? "1" : "0";
    if (autoRefresh.checked) {
      timer = window.setInterval(() => { void load().catch(() => {}); }, 10000);
    }
  };
  window.addEventListener("hashchange", () => {
    if (timer !== undefined) window.clearInterval(timer);
    timer = undefined;
  }, { once: true });

  target.append(card("用量统计（按目标分组 · 分页签查看）",
    el("p", { class: "muted" },
      "统计按「API 令牌 × 模型配置 × 实际返回的模型」实时累加（每笔请求即写库）。",
      el("br"),
      "输入 = 未缓存输入 + 缓存读取 + 缓存写入（计费口径）；缓存命中 = 缓存读取量，缓存写入单列；日期为 UTC。"),
    el("div", { class: "row" },
      dateSel, rangeSel, tokenSel, channelSel,
      el("label", {}, autoRefresh, " 自动刷新(10s)"),
      el("button", { class: "mini primary", onclick: () => { void load().catch((e) => toast(String(e), "err")); } }, "查询")),
    summary,
    viewsBox));

  await load();
  schedule();
  const onInput = (): void => { void load().catch((e) => toast(String(e), "err")); };
  dateSel.addEventListener("change", onInput);
  rangeSel.addEventListener("change", onInput);
  tokenSel.addEventListener("change", onInput);
  channelSel.addEventListener("change", onInput);
  autoRefresh.addEventListener("change", schedule);
}

// ---------- import from ~/.claude ----------

async function importClaude(): Promise<void> {
  try {
    const rep = await api.post<ImportReport>("/admin/import/claude");
    const parts: string[] = [];
    if (rep.created.length) parts.push(`新建: ${rep.created.join(", ")}`);
    if (rep.updated.length) parts.push(`更新: ${rep.updated.join(", ")}`);
    if (rep.skipped.length) parts.push(`跳过: ${rep.skipped.join(", ")}`);
    toast(`扫描 ${rep.dir}（${rep.scanned} 个文件）—— ${parts.join("；") || "无变化"}`,
      rep.created.length || rep.updated.length ? "ok" : "info");
    route();
  } catch (e) {
    toast(String(e), "err");
  }
}

// ---------- usage / 接入指南 ----------

function codeBlock(title: string, code: string): HTMLElement {
  const pre = el("pre", { class: "pre-box" }, code);
  return el("div", { class: "section" },
    el("div", { class: "row" },
      el("b", {}, title),
      el("span", { class: "spacer" }),
      el("button", {
        class: "mini",
        onclick: () => { void navigator.clipboard.writeText(code); toast("已复制", "ok"); },
      }, "复制")),
    pre);
}

async function renderUsage(target: HTMLElement = view): Promise<void> {
  clear(target);
  const origin = location.origin; // 用浏览器当前地址，天然匹配访问方式
  let modelId = "your-model";
  try {
    const { data } = await api.get<{ data: { id: string }[] }>("/v1/models");
    if (data.length) modelId = data[0].id;
  } catch { /* 列表拉不到就占位 */ }
  // 三类信息分页签展示，避免长文档平铺
  const tabs = subTabs([
    { id: "endpoint", label: "服务端点", render: () => usageTab_endpoint(origin) },
    { id: "auth", label: "鉴权方式", render: () => usageTab_auth(origin, modelId) },
    { id: "config", label: "配置示例", render: () => usageTab_config(origin, modelId) },
  ], "endpoint");
  target.append(tabs.bar, tabs.panel);
}

function usageTab_endpoint(origin: string): Node {
  const box = el("div", {});
  box.append(card("服务端点",
      el("p", { class: "muted" },
        "当前访问地址 ", el("b", {}, origin),
        "。本机调用直接用它；其它机器请把地址换成运行 relay 的主机 IP/域名（端口不变）。"),
      table(["用途", "方法", "地址", "鉴权"], [
        [el("td", {}, "OpenAI 兼容对话"), el("td", {}, "POST"),
          el("td", {}, `${origin}/v1/chat/completions`), el("td", {}, "令牌")],
        [el("td", {}, "OpenAI base_url"), el("td", {}, "—"),
          el("td", {}, `${origin}/v1`), el("td", {}, "—")],
        [el("td", {}, "Anthropic 兼容对话"), el("td", {}, "POST"),
          el("td", {}, `${origin}/v1/messages`), el("td", {}, "令牌")],
        [el("td", {}, "Anthropic base_url"), el("td", {}, "—"),
          el("td", {}, origin), el("td", {}, "—")],
        [el("td", {}, "可用模型列表"), el("td", {}, "GET"),
          el("td", {}, `${origin}/v1/models`), el("td", {}, "无需鉴权")],
        [el("td", {}, "健康检查"), el("td", {}, "GET"),
          el("td", {}, `${origin}/healthz`), el("td", {}, "无需鉴权")],
      ])));
  return box;
}

function usageTab_auth(_origin: string, modelId: string): Node {
  const box = el("div", {});
  box.append(card("鉴权方式",
      el("p", {},
        "在「令牌」页签发 ", el("b", {}, "sk-relay-…"), " 令牌后，请求带以下任意一种头："),
      el("ul", { class: "muted" },
        el("li", {}, el("code", {}, "Authorization: Bearer sk-relay-…")),
        el("li", {}, el("code", {}, "x-api-key: sk-relay-…")),
        el("li", {}, "可为令牌限定可用模型与过期时间；吊销立即生效")),
      el("p", { class: "muted" }, "当前可用模型（示例中任选）：",
        el("b", {}, "见下方示例中的 " + modelId))));
  return box;
}

function usageTab_config(origin: string, modelId: string): Node {
  const box = el("div", {});
  box.append(card("配置示例",
      codeBlock("curl · OpenAI 协议",
  `curl ${origin}/v1/chat/completions \
    -H "Authorization: Bearer sk-relay-你的令牌" \
    -H "Content-Type: application/json" \
    -d '{"model":"${modelId}","messages":[{"role":"user","content":"你好"}]}'`),
      codeBlock("curl · Anthropic 协议",
  `curl ${origin}/v1/messages \
    -H "x-api-key: sk-relay-你的令牌" \
    -H "Content-Type: application/json" \
    -d '{"model":"${modelId}","max_tokens":1024,"messages":[{"role":"user","content":"你好"}]}'`),
      codeBlock("Python（openai SDK）",
  `from openai import OpenAI

  client = OpenAI(
      base_url="${origin}/v1",
      api_key="sk-relay-你的令牌",
  )
  resp = client.chat.completions.create(
      model="${modelId}",
      messages=[{"role": "user", "content": "你好"}],
  )
  print(resp.choices[0].message.content)`),
      codeBlock("Claude Code（~/.claude/settings.json）",
  `{
    "env": {
      "ANTHROPIC_BASE_URL": "${origin}",
      "ANTHROPIC_AUTH_TOKEN": "sk-relay-你的令牌"
    }
  }`),
      codeBlock("chess 项目（OpenAI 适配器配置）",
  `# server 端 LLM provider 配置：endpoint 指向中转、api_key 用 relay 令牌、
  # model 填中转内配置的模型名（多模型配置可任选其中一个模型）
  endpoint = "${origin}/v1"
  api_key  = "sk-relay-你的令牌"
  model    = "${modelId}"`)));
  return box;
}
function flowStep(no: string, title: string, ...body: Node[]): HTMLElement {
  return el("div", { class: "flow-step" },
    el("span", { class: "flow-no" }, no),
    el("div", { class: "flow-body" }, el("b", {}, title), ...body));
}

/** 判定表：条件 → 动作。 */
function judgeTable(headers: string[], rows: (string | HTMLElement)[][]): HTMLElement {
  return table(headers, rows.map((cells) => cells.map((c) =>
    typeof c === "string" ? el("td", {}, c) : c)));
}

async function renderRouting(target: HTMLElement = view): Promise<void> {
  clear(target);

  const tabs = subTabs([
    { id: "overview", label: "总览", render: () => routingTab_overview() },
    { id: "routing", label: "路由选择", render: () => routingTab_routing() },
    { id: "sched", label: "并发调度", render: () => routingTab_sched() },
    { id: "fail", label: "失败处理", render: () => routingTab_fail() },
  ], "overview");

  target.append(card("路由与调度说明（分页签查看）",
    el("p", { class: "muted" },
      "完整决策链路：入口校验 → 候选选择 → 并发调度 → 逐配置尝试 → 失败处理。",
      "按下方页签查看各环节的判定依据与参数。"),
    tabs.bar, tabs.panel));
}

function routingTab_overview(): Node {
  const box = el("div", {});
  box.append(card("总览：一次请求的生命周期",
      el("p", { class: "muted" },
        "模型配置与模型的全部切换决策发生在服务端，调用方无感知。整体顺序："),
      flowStep("1", "入口校验（鉴权与参数）",
        el("p", { class: "muted" }, "令牌认证 → 会话提取 → 提取 model 与 stream → 令牌模型白名单检查。")),
      flowStep("2", "候选模型配置选择（Router）",
        el("p", { class: "muted" }, "按令牌的路由模式过滤与排序，得到一条有序的候选链。")),
      flowStep("3", "并发调度（Scheduler）",
        el("p", { class: "muted" }, "候选按 模型配置×模型 负载状态重排：空闲配置优先 → 占用并发槽（满载则排队等待）。")),
      flowStep("4", "逐配置尝试（最多 MaxAttempts 次）",
        el("p", { class: "muted" }, "熔断放行检查（配置×模型）→ 发送 → 失败分类 → 决定换下一个 / 立即返回。")),
      flowStep("5", "成功返回或全部失败",
        el("p", { class: "muted" }, "成功做协议转换后返回；全部失败时把最后一个上游的真实报错（状态码+响应体）原样透传给调用方。"))));
  box.append(card("参数速查",
      table(["参数", "默认", "说明"], [
        [el("td", {}, el("code", {}, "--max-attempts")), el("td", {}, "3"), el("td", {}, "单请求最多尝试的配置数")],
        [el("td", {}, el("code", {}, "--breaker-threshold")), el("td", {}, "3"), el("td", {}, "连续可重试失败多少次后熔断（配置×模型独立计数）")],
        [el("td", {}, el("code", {}, "--breaker-cooldown-sec")), el("td", {}, "30"), el("td", {}, "熔断冷却秒数，冷却后半开探测")],
        [el("td", {}, el("code", {}, "--upstream-timeout-sec")), el("td", {}, "120"), el("td", {}, "上游请求超时")],
        [el("td", {}, el("code", {}, "--initial-concurrency")), el("td", {}, "2"), el("td", {}, "配置×模型初始并发上限（自适应起点）")],
        [el("td", {}, el("code", {}, "--max-concurrency")), el("td", {}, "16"), el("td", {}, "配置×模型并发上限自适应封顶")],
        [el("td", {}, el("code", {}, "--queue-wait-sec")), el("td", {}, "65"), el("td", {}, "全部候选满载/配额用尽时排队等待槽位的秒数（覆盖分钟级配额窗口）")],
        [el("td", {}, el("code", {}, "--rate-limit-cooldown-sec")), el("td", {}, "5"), el("td", {}, "上游 429 后该配置×模型的冷却秒数")],
        [el("td", {}, el("code", {}, "--spend-limit-cooldown-sec")), el("td", {}, "120"), el("td", {}, "限费（402/420）冷却秒数（2 分钟）：402 多为当日额度限制，冷却期内不再选中该源；0=跟随限流冷却。原始报错始终原样透传")],
        [el("td", {}, el("code", {}, "配置 tpm_limit")), el("td", {}, "0→自动"), el("td", {}, "配置×模型每分钟请求数上限（该配置该模型所有令牌共享，跨令牌不叠加）；0 = 从服务端 default_tpm 起步，由调度器按成功/429 自动升降（硬上限 max_concurrency*4）；容量大的配置按实际值单独设置")],
        [el("td", {}, el("code", {}, "default_tpm")), el("td", {}, "3"), el("td", {}, "模型配置未设置 tpm_limit 时的自动 TPM 起始值（运行中自适应升降；0=全部不限）")],
        [el("td", {}, el("code", {}, "配置 priority")), el("td", {}, "0"), el("td", {}, "越大越优先；同层内按 weight 分摊")],
        [el("td", {}, el("code", {}, "配置 weight")), el("td", {}, "1"), el("td", {}, "同优先级层内的负载权重（≥1）")],
        [el("td", {}, el("code", {}, "配置 model_priorities")), el("td", {}, "—"), el("td", {}, "模型→优先级映射；请求未被严格命中时按此择优承接并透传模型名")],
      ]),
      el("p", { class: "muted" },
        "代码位置：路由选择 internal/gateway/router.go，并发调度 internal/gateway/scheduler.go，",
        "尝试循环 internal/gateway/relay.go Relay，熔断 internal/gateway/breaker.go，",
        "失败分类 internal/gateway/relay.go classify。")));
  return box;
}

function routingTab_routing(): Node {
  const box = el("div", {});
  box.append(card("第一步：入口校验",
      judgeTable(["校验项", "不通过时的行为"], [
        ["令牌认证（Authorization / x-api-key）", "401 拒绝"],
        ["模型提取（openai=model 字段 / anthropic=model 字段）", "400 参数错误"],
        ["令牌模型白名单 AllowedModels", "403 该令牌无权使用此模型"],
      ]),
      el("p", { class: "muted" },
        "校验全部通过后，请求带着 ", el("b", {}, "令牌自己的 route_mode"),
        "（auto / failover / any，在「令牌」页签配置）进入路由选择。")));
  box.append(card("第二步：候选模型配置选择（判定依据）",
      el("p", {}, "候选选择分两级命中：严格命中的模型配置优先；无人严格命中时按配置的模型优先级次选承接。"),
      el("h4", {}, "第一级：严格命中（任一即中，首选）"),
      el("ul", { class: "muted" },
        el("li", {}, "模型列表：请求模型 ∈ 配置的 models 列表（同一配置内所有模型等价，不分主次）"),
        el("li", {}, "接口地址/密钥相同的一组模型共享同一配置，任选其一即转发该模型"),
        el("li", {}, "别名：请求模型 ∈ 配置的 aliases（如 opus5 → 配置内某模型）")),
      el("h4", {}, "第二级：模型优先级次选（无任何严格命中时）"),
      el("ul", { class: "muted" },
        el("li", {}, "配置声明了 model_priorities 且包含请求模型 → 参与次选"),
        el("li", {}, "排序：模型优先级 desc → 配置 priority desc；failover 固定顺序，auto 同层加权"),
        el("li", {}, "上游模型名：原样透传请求模型（由上游网关解析，与直连行为一致）"),
        el("li", {}, "示例：配置配 claude-haiku-4:9，请求未被任何配置声明时 → 该配置承接并发送 claude-haiku-4")),
      el("h4", {}, "三种路由模式"),
      judgeTable(["模式", "候选集", "排序 / 分摊", "适用场景"], [
        [pill("auto"), "模型匹配的启用配置",
          "按 priority 降序分层；最高优先级层内按 weight 加权随机分摊，层空了才落下一层", "多配置分担负载 + 故障兜底（默认）"],
        [pill("failover"), "模型匹配的启用配置",
          "严格按 priority 降序固定排列，不做加权分摊", "主备场景：固定主配置，故障才切换"],
        [pill("any"), "全部启用配置（跳过模型过滤）",
          "与 auto 相同（分层 + 加权）", "聚合网关：请求什么模型都尝试转发（model=auto 同效）"],
      ]),
      el("p", { class: "muted" },
        "注意：请求模型写 ", el("code", {}, "auto"),
        " 等价于跳过模型过滤；候选链超过 MaxAttempts（默认 3）时只保留前 MaxAttempts 个。")));
  box.append(card("上游模型名解析（resolveUpstreamModel）",
      judgeTable(["请求模型", "发送给上游的模型"], [
        [el("code", {},"auto"), "配置的首个模型（models[0]）"],
        ["请求模型 ∈ 配置的 models 列表", "原样发送（配置声明支持该模型，所有模型等价）"],
        ["模型优先级次选命中", "原样透传请求模型（上游网关解析，与直连一致）"],
        ["别名匹配进来", "配置的首个模型（别名翻译）"],
      ]),
      el("p", { class: "muted" },
        "响应记录中的「实际上游模型」优先取上游响应体自带的真实模型名（例如请求 opus5，",
        "上游回复 model=claude-opus-4-5-latest）。")));
  return box;
}

function routingTab_sched(): Node {
  const box = el("div", {});
  box.append(card("第三步：并发调度（模型配置 × 模型，防限流核心）",
      el("p", {},
        "多任务多用户并发时，旧版把请求随机压到同一模型配置，超出上游并发/TPM 限制 → 持续 429。",
        "调度器为每个", el("b", {}, "模型配置 × 模型"), "维护独立状态，一配置一模型一个槽位："),
      judgeTable(["槽位状态", "含义", "是否接新请求"], [
        [pill("空闲", "on"), "在途 0", "最优先承接（新请求优先找空闲槽位对应的配置）"],
        [pill("有占用", "src"), "0 < 在途 < 上限", "接（仍有余量）"],
        [pill("满载", "off"), "在途 ≥ 并发上限", "本轮跳过；全部候选满载时请求排队等待槽位释放"],
        [pill("限流冷却", "off"), "该槽位刚收到上游 429", "冷却期内跳过，把请求让给其他配置"],
        [pill("TPM 配额等待", "off"), "本分钟请求数已达配置 tpm_limit", "等窗口滑出（最早一笔 +60s），期间走其他配置"],
      ]),
      el("h4", {}, "并发上限自适应学习（AIMD）"),
      el("ul", { class: "muted" },
        el("li", {}, "初始上限 initial_concurrency（默认 2），封顶 max_concurrency（默认 16）"),
        el("li", {}, "上游 429 → 上限 -1（下限 1）+ 槽位冷却 rate_limit_cooldown_sec（默认 5s）"),
        el("li", {}, "请求成功且需求曾达到上限 → 上限 +1（两次升限至少间隔 10s，429 后 30s 内不升）"),
        el("li", {}, "全部候选满载/配额用尽：queue_wait_sec>0 时排队等待（默认 65s，覆盖分钟级配额窗口；槽位释放或窗口滑出即唤醒）；0=不排队，立即返回 429 congested 未触达上游"),
        el("li", {}, "TPM/分钟配额：配置参数 tpm_limit；0=从服务端 default_tpm（默认 3）起步自动升降，容量大的配置在编辑里改成固定实际值"),
        el("li", {}, "配额归属：按 配置×模型 计量，由该配置该模型的**所有 API 令牌共享**（多令牌用户不会各自获得一份额度）；同一配置不同模型各自独立")),
      el("p", { class: "muted" },
        "同一配置不同模型是不同的槽位状态：上游按模型限流，glm-5.3 被限不影响同配置的 deepseek-v4.1-flash。"),
      el("p", { class: "muted" },
        "实时状态在「运行状态」页签的并发调度表：每配置×模型的 在途/上限/成功/失败/限流 计数。")));
  return box;
}

function routingTab_fail(): Node {
  const box = el("div", {});
  box.append(card("第四步：逐配置尝试与失败分类",
      el("p", {}, "按候选链顺序尝试，每个配置先过熔断检查，再发送请求。失败按类型分类决定后续动作："),
      el("h4", {}, "失败分类（classify）与处理策略"),
      el("p", { class: "muted" },
        "关键原则：", el("b", {}, "熔断 = 模型配置真实不可用（只有 token 失效）"),
        "。限流/限费/超时/连接失败/5xx 都是「暂时不可用但会自动或外部恢复」，",
        "只做短暂冷却与指数退避——绝不能把它们打成不可用，否则多用户并发时",
        "多个模型配置会被逐个熔断，反而放大故障。"),
      judgeTable(["上游表现", "失败类型 kind", "处理策略", "动作"], [
        ["HTTP 401/403", el("code", {}, "auth"), el("b", {}, "喂熔断（唯一）"), "token 失效=真实不可用，需换密钥/修配置；冷却后半开探测，换好后自动恢复"],
        ["HTTP 429（云端限流）", el("code", {}, "rate_limited_cloud"), "仅冷却 5s + 并发-1", "文案含云端供应商标记（如\"云端供应商id: qianfan…云端报错信息\"）→ 云厂商配额限流，换下一个候选"],
        ["HTTP 429（网关限流）", el("code", {}, "rate_limited_channel"), "仅冷却 5s + 并发-1", "无云端标记（如 \"Rate limit exceeded\"）→ 中转网关自身限流，换下一个候选"],
        ["HTTP 402/420 额度用尽", el("code", {}, "spend_limit"), "冷却 2 分钟", "换下一个候选；402 多为当日额度限制，冷却期内不再选中该源；原始报错原样透传，不熔断、不动并发上限"],
        ["连接失败 / DNS / TLS", el("code", {}, "connection"), "指数退避 2s→30s", "换下一个候选；上游恢复后自动重新接管"],
        ["请求超时", el("code", {}, "timeout"), "指数退避 2s→30s", "换下一个候选；抖动结束自动恢复"],
        ["HTTP 5xx", el("code", {}, "http_5xx"), "指数退避 2s→30s", "换下一个候选；服务重启后自动恢复"],
        ["HTTP 404", el("code", {}, "http_error"), "指数退避 2s→30s", "换下一个候选（模型可能不在该配置）"],
        ["HTTP 400/422", el("code", {}, "bad_request"), "不计", "换下一个候选（参数问题可能配置特有）"],
        ["协议转换拒绝 payload", el("code", {}, "convert_error"), "不计", el("b", {}, "立即返回 400"), "（其他配置同样会拒绝）"],
        ["客户端主动取消", el("code", {}, "client_canceled"), "不计（中性释放）", el("b", {}, "立即返回 499")],
        ["流式响应中途异常", el("code", {}, "stream_error"), "指数退避", "本次已无法换配置，冷却后后续请求自动避让"],
      ]),
      el("p", { class: "muted" },
        "流式请求若终止事件（openai ", el("code", {}, "[DONE]"),
        " / anthropic ", el("code", {}, "message_stop"),
        "）已送达客户端，之后连接取消/写失败只算收尾噪音，不计失败。")));
  box.append(card("熔断器（每配置×模型 · 仅 token 失效）",
      el("p", {},
        "熔断只用于「模型配置真实不可用」：", el("b", {}, "token 失效（401/403）"),
        "。这类问题必须人工换密钥/修配置，标记不可用可避免每请求都白跑一次。",
        "限流/限费/超时/连接/5xx 一律不熔断（只冷却退避），见上表。"),
      el("p", {}, "连续 token 失效达到阈值后打开熔断，冷却后放一个探测请求验证恢复："),
      flowStep("①", "closed（正常）",
        el("p", { class: "muted" }, "请求正常放行；可重试失败连续 +1。")),
      flowStep("②", "open（熔断）",
        el("p", { class: "muted" },
          "连续可重试失败 ≥ BreakerThreshold（默认 3）→ 打开，冷却 BreakerCooldownSec（默认 30s）。",
          "冷却期内该配置直接跳过（不消耗尝试次数）。")),
      flowStep("③", "half-open（探测）",
        el("p", { class: "muted" },
          "冷却期满放行 ", el("b", {}, "一个"), " 探测请求，期间其余请求仍被拒。")),
      el("p", {}, "探测成功 → closed（计数清零，记 ",
        el("code", {}, "circuit_recovered"), "）；探测失败 → 重新 open（记 ",
        el("code", {}, "circuit_probe_failed"), "）。"),
      el("p", { class: "muted" }, "模型配置编辑/删除会清空其熔断状态（Forget）。"),
      el("p", { class: "muted" }, "当前熔断状态在「统计 / 熔断」页签实时可见。")));
  box.append(card("全部失败时的返回（上游报错原样透传）",
      el("p", { class: "muted" },
        "全部候选失败时，中继把", el("b", {}, "最后一个上游的真实报错"),
        "——状态码、Content-Type、完整响应体——原样返回给调用方，外部可直接看到模型配置的",
        "具体错误原因（如 429 的 tpm_rate_limit_exceeded 详情）；429 附带 Retry-After 头。"),
      judgeTable(["情况", "返回"], [
        ["候选模型配置全部处于熔断 open（一个都没试）", "503 " + "（every candidate is circuit-open）"],
        ["convert_error（payload 无法转换）", "400 + 转换错误说明"],
        ["客户端取消", "499"],
        ["全部候选并发满载且排队超时", "429 congested（未触达上游，建议稍后重试）"],
        ["尝试过但全部失败", "上游真实状态码 + 上游完整错误响应体（原样透传）"],
      ])));
  return box;
}

document.getElementById("claude-import")!.addEventListener("click", () => void importClaude());
initLogin();
if (getKey()) {
  // Auto-login; any failure (bad/expired/invalid-char key) falls back to
  // the login screen instead of leaving the page stuck.
  tryLogin(getKey())
    .then((ok) => { if (ok) enter(); else logout(); })
    .catch(() => { clearKey(); logout(); });
}

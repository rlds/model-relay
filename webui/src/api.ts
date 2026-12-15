// api.ts — admin REST client with bearer-key auth.

const KEY_STORAGE = "relay_admin_key";

// Header values must be ISO-8859-1; reject anything else up front so a
// bad paste produces a clear message instead of a fetch TypeError.
export function isValidKey(key: string): boolean {
  return /^[\x21-\x7e]+$/.test(key); // printable ASCII, no spaces
}

export function normalizeKey(raw: string): string {
  // Strip whitespace (incl. full-width U+3000) and zero-width characters
  // that sneak in when copying keys from terminals or chat windows.
  return raw.replace(/[\s\u3000\u200b\u200c\u200d\ufeff]/g, "");
}

export function getKey(): string {
  return localStorage.getItem(KEY_STORAGE) ?? "";
}
export function setKey(k: string): void {
  localStorage.setItem(KEY_STORAGE, k);
}
export function clearKey(): void {
  localStorage.removeItem(KEY_STORAGE);
}

export class ApiError extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

async function req<T>(method: string, path: string, body?: unknown): Promise<T> {
  const headers: Record<string, string> = {};
  const key = getKey();
  if (key !== "") {
    if (!isValidKey(key)) {
      // Self-heal: drop the unusable stored key and tell the user why.
      clearKey();
      throw new ApiError(0, "密钥包含非法字符（仅允许可打印 ASCII），请重新粘贴");
    }
    headers["Authorization"] = "Bearer " + key;
  }
  if (body !== undefined) headers["Content-Type"] = "application/json";

  let resp: Response;
  try {
    resp = await fetch(path, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
  } catch (e) {
    throw new ApiError(0, "网络错误：无法连接服务 (" + String(e) + ")");
  }
  const text = await resp.text();
  let parsed: unknown = undefined;
  try { parsed = text ? JSON.parse(text) : undefined; } catch { /* non-JSON */ }
  if (!resp.ok) {
    let msg = resp.statusText || String(resp.status);
    const p = parsed as { error?: { message?: string }; message?: string } | undefined;
    if (p?.error?.message) msg = p.error.message;
    else if (p?.message) msg = p.message;
    throw new ApiError(resp.status, msg);
  }
  return parsed as T;
}

export const api = {
  get: <T>(p: string) => req<T>("GET", p),
  post: <T>(p: string, b?: unknown) => req<T>("POST", p, b ?? {}),
  put: <T>(p: string, b: unknown) => req<T>("PUT", p, b),
  del: <T>(p: string) => req<T>("DELETE", p),
};

// ---- DTOs mirroring the Go structs ----

export interface Channel {
  id: number;
  name: string;
  provider: "openai" | "anthropic" | "local" | "custom";
  model_name: string;
  models: string[];
  aliases: string[];
  model_priorities?: Record<string, number>;
  model_capacities?: Record<string, ModelCapacity>;
  endpoint: string;
  api_key_set: boolean;
  priority: number;
  weight: number;
  max_tokens: number;
  context_window: number; // 渠道级上下文窗口；0 = 未登记
  timeout_sec: number;
  tpm_limit: number; // 渠道×模型每分钟请求数上限；0 = 服务端 default_tpm 自动
  enabled: boolean;
  source: string;
  pool_id: number; // 所属模型池；默认池
  created_at: string;
  updated_at: string;
}

/** 单个模型的容量登记（Codex 元数据/管理台展示用）。 */
export interface ModelCapacity {
  context_window: number;
  max_tokens: number;
}

/** 模型池：一组模型配置 + 令牌的隔离集合。 */
export interface Pool {
  id: number;
  name: string;
  description: string;
  is_default: boolean;
  created_at: string;
  updated_at: string;
  channel_count: number;
  token_count: number;
}

export interface PoolStatus {
  pool_id: number;
  pool_name: string;
  is_default: boolean;
  channel_count: number;
  active_channels: number;
  in_flight: number;
  capacity: number;
  waiting: number;
  slots: number;
  successes: number;
  failures: number;
  requests: number;
  recent_successes: number;
  recent_failures: number;
  avg_ms: number;
}

export interface Token {
  id: number;
  name: string;
  key_prefix: string;
  allowed_models: string[];
  route_mode: string; // auto | failover | any
  expires_at: string;
  enabled: boolean;
  pool_id: number; // 绑定的模型池；路由只用该池内的模型配置
  created_at: string;
  last_used_at: string;
}

export interface RequestLog {
  id: number;
  ts: string;
  request_id: string;
  token_name: string;
  entry: string;
  requested_model: string;
  channel_name: string;
  provider: string;
  upstream_model?: string;
  status: string;
  http_status: number;
  attempts: number;
  prompt_tokens: number;
  completion_tokens: number;
  total_tokens: number;
  cache_read_tokens?: number;
  cache_creation_tokens?: number;
  duration_ms: number;
  stream: boolean;
  error: string;
  failure_kind?: string; // 失败类型（限流/限费/超时…），成功为空
  session_id?: string;
  session_name?: string;
  client_meta?: string;
  request_headers?: string;
  upstream_headers?: string;
  request_body?: string;
  response_body?: string;
  upstream_request_body?: string;
  upstream_response_body?: string;
}

export interface FailureLog {
  id: number;
  ts: string;
  request_id: string;
  channel_name: string;
  provider: string;
  upstream_model: string;
  kind: string;
  http_status: number;
  detail: string;
}

/** /admin/stats/timeseries 的按小时聚合点（bucket 为 UTC 小时串）。 */
export interface TimePoint {
  bucket: string; // YYYY-MM-DDTHH（UTC）
  pool_id: number;
  pool_name: string;
  requests: number;
  successes: number;
  failures: number;
  avg_ms: number;
  total_tokens: number;
}

export interface StatsRow {
  channel_id: number;
  channel_name: string;
  pool_id: number;
  pool_name: string;
  requests: number;
  successes: number;
  failures: number;
  avg_ms: number;
}

export interface BreakerStatus {
  channel_id: number;
  model: string; // 上游模型 id（渠道×模型独立熔断）
  state: string;
  reason?: string; // 熔断原因：固定 auth（token 失效）
  consecutive_failures: number;
  opened_at?: string;
  recover_in_ms?: number;
}

export interface SlotStatus {
  channel_id: number;
  model: string;
  state: string; // idle | active | busy | cooling | tpm_wait
  in_flight: number;
  limit: number;
  successes: number;
  failures: number;
  rate_limited: number;
  tpm: number;
  tpm_used: number;
  learned_rpm?: number; // 自适应学习到的每分钟可持续请求数
  cool_reason?: string; // rate_limited | spend_limit | transient
  last_used_at?: string; // 最近一次被请求的时间
  last_used_ago_ms?: number; // 距最近一次请求的毫秒数
  recent_successes?: number; // 近 24h 日志统计
  recent_failures?: number;
  recent_rate_limited?: number;
  auto_tpm?: boolean; // 未配置 tpm_limit：运行中自适应
  health_penalty?: number; // 持续失败降权
  failure_streak?: number;
  last_failure_at?: string;
  last_failure_ago_ms?: number;
  recover_in_ms?: number;
}

export interface SchedulerSnapshot {
  slots: SlotStatus[];
  waiting: number;
  config: {
    initial_concurrency: number;
    max_concurrency: number;
    queue_wait_sec: number;
    rate_limit_cooldown_sec: number;
    default_tpm: number;
    scheduler_recent_sec: number;
  };
}

export interface StorageStats {
  unique_units: number;
  stored_bytes: number;
  manifest_refs: number;
  logical_bytes: number;
  dedup_ratio: number;
  saved_percent: number;
  request_logs: number;
  loading?: boolean;
}

export interface UsageStat {
  day: string; // YYYY-MM-DD（本地日）；day 分组行才有
  token_id: number;
  token_name: string;
  channel_id: number;
  channel_name: string;
  pool_id?: number;
  pool_name?: string;
  model: string; // 实际上游模型
  requests: number;
  successes: number;
  failures: number;
  input_tokens: number;
  output_tokens: number;
  total_tokens: number;
  cache_read_tokens: number;     // 缓存命中（读取）
  cache_creation_tokens: number; // 缓存写入
  updated_at: string;
}

export interface UsageTotals {
  requests: number;
  successes: number;
  failures: number;
  input_tokens: number;
  output_tokens: number;
  total_tokens: number;
  cache_read_tokens: number;
  cache_creation_tokens: number;
  tokens: number;
  channels: number;
  models: number;
}

export interface UsageStatsResponse {
  by_model: UsageStat[];         // 按模型汇总（总模型量）
  by_pool: UsageStat[];          // 按模型池汇总
  by_token_model: UsageStat[];   // 令牌 × 模型
  by_channel_model: UsageStat[]; // 渠道 × 模型
  by_day_model: UsageStat[];     // 天 × 模型
  detail: UsageStat[];           // 令牌 × 渠道 × 模型
  daily: UsageStat[];            // 按日合计
  totals: UsageTotals;           // 区间合计
  grand: UsageTotals;            // 历史总量
  date: string;
}

export interface ImportReport {
  dir: string;
  scanned: number;
  created: string[];
  updated: string[];
  skipped: string[];
  channels_total: number;
}

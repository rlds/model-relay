// ui_api.test.mjs — node 级测试：用假 fetch/localStorage 验证 api.ts 的
// 密钥处理（坏字符 → 友好错误，正常密钥 → 正确 header）。先 esbuild 打包
// src/api.ts 成 CJS 再在 node 里跑。
import { execSync } from "node:child_process";
import { mkdtempSync, writeFileSync, rmSync } from "node:fs";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { createRequire } from "node:module";
import assert from "node:assert/strict";

const here = dirname(fileURLToPath(import.meta.url));
const tmp = mkdtempSync("/tmp/relay-ui-test-");

// Bundle api.ts → CJS for node.
execSync(
  `${here}/node_modules/.bin/esbuild ${here}/src/api.ts --bundle --platform=node --format=cjs --outfile=${tmp}/api.cjs`,
  { stdio: "pipe" },
);

// Fake browser globals.
const store = new Map();
globalThis.localStorage = {
  getItem: (k) => (store.has(k) ? store.get(k) : null),
  setItem: (k, v) => store.set(k, String(v)),
  removeItem: (k) => store.delete(k),
};

let lastInit = null;
let fetchShouldSucceed = true;
globalThis.fetch = async (_url, init) => {
  lastInit = init;
  if (!fetchShouldSucceed) throw new TypeError("simulated network down");
  return {
    ok: true,
    status: 200,
    text: async () => JSON.stringify({ hello: "world" }),
  };
};

const require = createRequire(import.meta.url);
const { api, ApiError, isValidKey, normalizeKey, getKey, setKey, clearKey } = require(join(tmp, "api.cjs"));

// 1. normalizeKey strips whitespace + zero-width + full-width space.
assert.equal(normalizeKey("  abc\t123\n"), "abc123");
assert.equal(normalizeKey("abc\u3000"), "abc");
assert.equal(normalizeKey("a\u200bbc\ufeff"), "abc");

// 2. isValidKey accepts printable ASCII, rejects non-Latin1 and spaces.
assert.equal(isValidKey("abc123"), true);
assert.equal(isValidKey("密钥"), false);
assert.equal(isValidKey("ab c"), false);
assert.equal(isValidKey("café"), false); // é is Latin-1 but not printable-ASCII policy

// 3. Bad stored key → friendly ApiError (no raw fetch TypeError), key cleared.
setKey("密\u3000钥");
await assert.rejects(
  () => api.get("/admin/stats"),
  (e) => e instanceof ApiError && e.status === 0 && e.message.includes("非法字符"),
);
assert.equal(getKey(), "", "bad key must be self-cleared");

// 4. Good key → Authorization header present, request succeeds.
setKey("secret123");
const out = await api.get("/admin/stats");
assert.deepEqual(out, { hello: "world" });
assert.equal(lastInit.headers["Authorization"], "Bearer secret123");

// 5. Non-object JSON body → Content-Type header set only when body present.
await api.post("/admin/tokens", { name: "x" });
assert.equal(lastInit.headers["Content-Type"], "application/json");
await api.get("/admin/stats");
assert.equal(lastInit.headers["Content-Type"], undefined);

// 6. Network down → ApiError with friendly message (not raw TypeError).
fetchShouldSucceed = false;
await assert.rejects(
  () => api.get("/admin/stats"),
  (e) => e instanceof ApiError && e.status === 0 && e.message.includes("网络错误"),
);

// 7. HTTP error surfaces server message.
fetchShouldSucceed = true;
globalThis.fetch = async () => ({
  ok: false,
  status: 401,
  statusText: "Unauthorized",
  text: async () => JSON.stringify({ error: { message: "invalid admin key" } }),
});
await assert.rejects(
  () => api.get("/admin/stats"),
  (e) => e instanceof ApiError && e.status === 401 && e.message === "invalid admin key",
);

clearKey();
rmSync(tmp, { recursive: true, force: true });
console.log("✅ ui_api tests: 7/7 passed");

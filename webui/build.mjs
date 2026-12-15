// build.mjs — bundle the TypeScript UI into internal/webui/dist (embedded
// by the Go binary). Usage: npm run build [-- --watch]
import * as esbuild from "esbuild";
import { mkdirSync, copyFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const outDir = join(here, "..", "internal", "webui", "dist");
mkdirSync(outDir, { recursive: true });

const watch = process.argv.includes("--watch");

/** @type {import("esbuild").BuildOptions} */
const options = {
  entryPoints: [join(here, "src", "main.ts")],
  bundle: true,
  minify: !watch,
  sourcemap: watch,
  target: ["es2020"],
  outfile: join(outDir, "app.js"),
  logLevel: "info",
};

if (watch) {
  const ctx = await esbuild.context(options);
  await ctx.watch();
  console.log("watching…");
} else {
  await esbuild.build(options);
  copyFileSync(join(here, "src", "index.html"), join(outDir, "index.html"));
  copyFileSync(join(here, "src", "style.css"), join(outDir, "style.css"));
  console.log("built →", outDir);
}

import { spawn } from "node:child_process";
import { cp, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, basename, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createRequire } from "node:module";
import assert from "node:assert/strict";

const plugin = fileURLToPath(new URL("../../", import.meta.url));
const workspace = process.env.TAU_WORKSPACE ?? resolve(plugin, "../..");
const directory = await mkdtemp(join(tmpdir(), "tau-cloudflare-package-"));
const author = join(directory, "plugin"),
  sdk = join(directory, "sdk");
const run = (command, args, cwd) =>
  new Promise((resolve, reject) => {
    const child = spawn(command, args, {
      cwd,
      stdio: "inherit",
      env: { ...process.env, pnpm_config_verify_deps_before_run: "false" },
    });
    child.once("error", reject);
    child.once("exit", code =>
      code === 0 ? resolve() : reject(new Error(`${command} exited ${code}`))
    );
  });
try {
  await run(process.execPath, ["scripts/plugins/package-sdk.mjs", sdk], workspace);
  await cp(plugin, author, {
    recursive: true,
    filter: source =>
      ![
        "node_modules",
        "dist",
        ".git",
        ".env",
        ".dev.vars",
        "wrangler.toml",
        ".output",
        ".wrangler",
        ".tau-sync-data",
      ].includes(basename(source)),
  });
  const pkg = JSON.parse(await readFile(join(author, "package.json"), "utf8"));
  const tarball = (await readdir(sdk)).find(name => /^xiongtao.xt-tau-plugins-.*\.tgz$/.test(name));
  assert.ok(tarball, "current SDK tarball missing");
  pkg.dependencies["@tau/plugins"] = `file:${join(sdk, tarball)}`;
  await writeFile(join(author, "package.json"), JSON.stringify(pkg, null, 2));
  await rm(join(author, "pnpm-lock.yaml"));
  await run("npm", ["install", "--no-audit", "--no-fund"], author);
  await run("npm", ["run", "test"], author);
  await run("npm", ["run", "build"], author);
  const require = createRequire(join(author, "package.json"));
  const AdmZip = require("adm-zip");
  const archives = (await readdir(join(author, "dist"))).filter(name => name.endsWith(".zip"));
  assert.equal(archives.length, 1);
  const manifest = JSON.parse(await readFile(join(author, "manifest.json"), "utf8"));
  const entries = new AdmZip(join(author, "dist", archives[0]))
    .getEntries()
    .map(entry => entry.entryName)
    .sort();
  assert.deepEqual(entries, [`${manifest.id}/main.js`, `${manifest.id}/manifest.json`]);
  console.log(JSON.stringify({ result: "passed", archive: archives[0], entries }, null, 2));
} finally {
  await rm(directory, { recursive: true, force: true });
}

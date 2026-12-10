import { defineConfig } from "vitest/config";
import { fileURLToPath } from "node:url";
import { resolve } from "node:path";
import { readFileSync } from "node:fs";
const workspace = process.env.TAU_WORKSPACE ?? fileURLToPath(new URL("../../../", import.meta.url));
const manifest = JSON.parse(readFileSync(new URL("../manifest.json", import.meta.url), "utf8"));
export default defineConfig({
  define: {
    __PLUGIN_META__: JSON.stringify({
      id: manifest.id,
      name: manifest.name,
      version: manifest.version,
    }),
  },
  test: {
    environment: "node",
    include: ["e2e/engine.test.ts"],
    testTimeout: 30_000,
    hookTimeout: 60_000,
    fileParallelism: false,
  },
  resolve: {
    alias: [
      {
        find: "@tau-e2e/fixture",
        replacement: resolve(workspace, "apps/desktop/src-electron/eval/replication/fixture.ts"),
      },
      {
        find: "@tau-e2e/sessions",
        replacement: resolve(workspace, "apps/desktop/src-electron/main/services/plugin-sync.ts"),
      },
      {
        find: "@tau-e2e/sockets",
        replacement: resolve(
          workspace,
          "apps/desktop/src-electron/main/services/plugin-websocket.ts"
        ),
      },
      {
        find: /^@tau\/database-replication\/(.+)$/,
        replacement: resolve(workspace, "packages/database-replication/src") + "/$1",
      },
      {
        find: /^@tau\/plugins\/(.+)$/,
        replacement: resolve(workspace, "packages/plugins/src") + "/$1",
      },
      { find: /^@tau\/plugins$/, replacement: resolve(workspace, "packages/plugins/src/index.ts") },
    ],
  },
});

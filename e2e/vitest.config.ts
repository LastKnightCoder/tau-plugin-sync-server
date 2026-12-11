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
      { find: "electron", replacement: resolve(workspace, "apps/desktop/node_modules/electron") },
      {
        find: "better-sqlite3",
        replacement: resolve(workspace, "apps/desktop/node_modules/better-sqlite3"),
      },
      ...Object.entries({
        business: "apps/desktop/src-electron/eval/replication/table-reference-fixture.ts",
        question: "apps/desktop/src-electron/eval/replication/flashcard-fixture.ts",
        records: "apps/desktop/src-electron/eval/replication/plugin-record-sdk.ts",
        managed: "apps/desktop/src-electron/main/modules/database-replication/managed.ts",
        resources: "apps/desktop/src-electron/main/modules/database-replication/resource-files.ts",
        card: "apps/desktop/src-electron/main/modules/tables/card.ts",
        content: "apps/desktop/src-electron/main/modules/tables/content.ts",
        flashcard: "apps/desktop/src-electron/main/modules/tables/flashcard.ts",
        todo: "apps/desktop/src-electron/main/modules/tables/todo-item.ts",
        groups: "apps/desktop/src-electron/main/modules/tables/todo-group.ts",
        history: "apps/desktop/src-electron/main/modules/content-runtime/library-history.ts",
        inventory: "apps/desktop/src-electron/main/modules/content-runtime/history-resources.ts",
        cache: "apps/desktop/src-electron/main/modules/collaboration/local-store.ts",
        ebook: "apps/desktop/src-electron/main/modules/tables/ebook.ts",
      }).map(([name, path]) => ({
        find: `@tau-e2e/${name}`,
        replacement: resolve(workspace, path),
      })),
      { find: "@", replacement: resolve(workspace, "apps/desktop/src") },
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

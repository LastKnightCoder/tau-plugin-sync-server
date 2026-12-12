import { build } from "esbuild";
import AdmZip from "adm-zip";
import { readFile, mkdir, mkdtemp, writeFile, rename, rm } from "node:fs/promises";
import path from "node:path";
import { createHash, randomUUID } from "node:crypto";
import { isBuiltin } from "node:module";
import { buildPortablePluginManifest, PORTABLE_SHARED_MODULES } from "@tau/plugins/portable";

const manifest = JSON.parse(await readFile("manifest.json", "utf8"));
await mkdir("dist", { recursive: true });
const temporary = await mkdtemp(path.resolve("dist/.building-"));
try {
  const result = await build({
    entryPoints: ["src/index.tsx"],
    outfile: path.join(temporary, "main.js"),
    bundle: true,
    platform: "browser",
    format: "cjs",
    target: "es2022",
    jsx: "automatic",
    external: PORTABLE_SHARED_MODULES,
    metafile: true,
    define: {
      __PLUGIN_META__: JSON.stringify({
        id: manifest.id,
        name: manifest.name,
        version: manifest.version,
      }),
      __PLUGIN_PORTABLE__: "true",
    },
    plugins: [
      {
        name: "portable-only",
        setup(builder) {
          builder.onResolve({ filter: /.*/ }, args =>
            isBuiltin(args.path)
              ? { errors: [{ text: "Plugin cannot depend on Node builtins" }] }
              : undefined
          );
        },
      },
    ],
  });
  for (const output of Object.values(result.metafile.outputs))
    for (const dependency of output.imports)
      if (dependency.external && !PORTABLE_SHARED_MODULES.includes(dependency.path))
        throw new Error("Unsupported external module");
  const bytes = await readFile(path.join(temporary, "main.js"));
  const packaged = buildPortablePluginManifest(manifest, {
    main: "main.js",
    integrity: { "main.js": createHash("sha256").update(bytes).digest("hex") },
  });
  await writeFile(path.join(temporary, "manifest.json"), JSON.stringify(packaged, null, 2));
  const zip = new AdmZip();
  for (const file of ["main.js", "manifest.json"])
    zip.addLocalFile(path.join(temporary, file), manifest.id);
  zip.addLocalFile("docs/plugin.md", manifest.id, "README.md");
  zip.addLocalFile("CHANGELOG.md", manifest.id);
  zip.addLocalFile("LICENSE", manifest.id);
  const archive = path.resolve("dist", `${manifest.id}-${manifest.version}.zip`);
  zip.writeZip(archive);
  const directory = `${manifest.version}-${randomUUID()}`;
  await rename(temporary, path.resolve("dist", directory));
  await writeFile(
    path.resolve("dist", `tau-build-${manifest.id}.json`),
    JSON.stringify({ formatVersion: 1, id: manifest.id, buildId: directory, directory })
  );
  console.log(`Plugin package: ${archive}`);
} catch (error) {
  await rm(temporary, { recursive: true, force: true });
  throw error;
}

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { build } from "vite";

const configFile = fileURLToPath(new URL("../vite.config.js", import.meta.url));

async function buildFixture(root, version) {
  await writeFile(join(root, "index.html"), '<script type="module" src="/main.js"></script>');
  await writeFile(join(root, "main.js"), 'import "./style.css"; import("./detail.js").then(({ summary }) => console.log(summary));');
  await writeFile(join(root, "style.css"), `body { --fixture-version: ${version}; }`);
  await writeFile(join(root, "detail.js"), `export const summary = "fixture ${version}";`);
  await build({ root, configFile, publicDir: false, logLevel: "silent" });
  const dist = join(root, "dist");
  const receipt = JSON.parse(await readFile(join(dist, ".ui-build.json"), "utf8"));
  const index = await readFile(join(dist, "index.html"), "utf8");
  const manifest = await readFile(join(dist, ".vite/manifest.json"), "utf8");
  const entry = JSON.parse(manifest)["index.html"];
  assert.ok(index.includes(`/static/${receipt.entry}`));
  assert.equal(entry.file, receipt.entry);
  assert.ok(entry.dynamicImports.length > 0);
  assert.equal(receipt.index_sha256, createHash("sha256").update(index).digest("hex"));
  assert.equal(receipt.manifest_sha256, createHash("sha256").update(manifest).digest("hex"));
  assert.ok(Object.keys(receipt.assets).some(name => name !== receipt.entry && name.endsWith(".js")));
  assert.ok(Object.keys(receipt.assets).some(name => name.endsWith(".css")));
  return receipt;
}

test("default Vite rebuild preserves the prior receipt's hashed assets", async (t) => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "rabbit-frontend-build-")));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const name of ["VITE_OUT_DIR", "VITE_GRAPH_PREVIEW"]) {
    const previous = process.env[name];
    delete process.env[name];
    t.after(() => {
      if (previous !== undefined) process.env[name] = previous;
    });
  }

  const first = await buildFixture(root, 1);
  const second = await buildFixture(root, 2);
  assert.notEqual(first.entry, second.entry);
  for (const receipt of [first, second]) {
    for (const [name, digest] of Object.entries(receipt.assets)) {
      const content = await readFile(join(root, "dist", name));
      assert.equal(createHash("sha256").update(content).digest("hex"), digest);
    }
  }

  const manifestPath = join(root, "dist", ".vite", "manifest.json");
  const regularManifest = await readFile(manifestPath, "utf8");
  const receiptPath = join(root, "dist", ".ui-build.json");
  const regularReceipt = await readFile(receiptPath, "utf8");
  await mkdir(join(root, "tests"));
  await writeFile(join(root, "tests", "graph-preview.html"), '<script type="module" src="/main.js"></script>');
  process.env.VITE_GRAPH_PREVIEW = "1";
  await build({
    root, configFile, publicDir: false, logLevel: "silent",
    build: { rollupOptions: { input: join(root, "tests", "graph-preview.html") } },
  });
  assert.equal(await readFile(manifestPath, "utf8"), regularManifest);
  assert.equal(await readFile(receiptPath, "utf8"), regularReceipt);
  assert.ok(await readFile(join(root, "dist", "graph-preview", "tests", "graph-preview.html")));
});

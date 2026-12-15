import { createHash } from "node:crypto";
import { rename, writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

const graphPreview = Boolean(process.env.VITE_GRAPH_PREVIEW);
const outDir = process.env.VITE_OUT_DIR || (graphPreview ? "dist/graph-preview" : "dist");

const buildReceipt = {
  name: "frontend-build-receipt",
  apply: "build",
  async writeBundle({ dir }, bundle) {
    const index = bundle["index.html"];
    if (!index) return;
    const manifest = bundle[".vite/manifest.json"];
    const entry = Object.values(bundle).find((file) => (
      file.type === "chunk" && file.isEntry && file.fileName.startsWith("assets/") && file.fileName.endsWith(".js")
    ));
    if (!entry || !manifest) throw new Error("Frontend JS entry or manifest missing");

    const sha256 = (file) => createHash("sha256").update(file.type === "chunk" ? file.code : file.source).digest("hex");
    const assets = Object.fromEntries(
      Object.values(bundle).filter((file) => file.fileName.startsWith("assets/")).map((file) => [file.fileName, sha256(file)]),
    );
    const receipt = resolve(dir, ".ui-build.json");
    const temp = `${receipt}.${process.pid}.tmp`;
    await writeFile(temp, JSON.stringify({
      entry: entry.fileName, index_sha256: sha256(index), manifest_sha256: sha256(manifest), assets,
    }));
    await rename(temp, receipt);
  },
};

export default defineConfig({
  plugins: [react(), buildReceipt],
  base: "/static/",
  build: {
    outDir,
    emptyOutDir: false,
    assetsDir: "assets",
    manifest: true,
    rollupOptions: graphPreview ? { input: "tests/graph-preview.html" } : undefined,
  },
});

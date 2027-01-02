import path from "node:path";
import { svelte } from "@sveltejs/vite-plugin-svelte";
import { defineConfig } from "vite";

export default defineConfig({
  base: "/app/",
  plugins: [svelte()],
  resolve: {
    alias: {
      "@groeponline/orchestra-sdk": path.resolve(import.meta.dirname, "../../packages/orchestra-sdk/dist/index.js"),
    },
  },
  build: {
    outDir: "../../internal/mobileui/dist",
    emptyOutDir: true,
    target: "es2022",
    sourcemap: false,
  },
});

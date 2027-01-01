import { defineConfig } from "vite";
import { svelte } from "@sveltejs/vite-plugin-svelte";
import path from "node:path";

export default defineConfig({
  base: "/app/",
  plugins: [svelte()],
  resolve: {
    alias: {
      "@groeponline/orchestra-sdk": path.resolve(
        import.meta.dirname,
        "../../packages/orchestra-sdk/dist/index.js",
      ),
    },
  },
  build: {
    outDir: "../../internal/mobileui/dist",
    emptyOutDir: true,
    target: "es2022",
    sourcemap: false,
  },
});

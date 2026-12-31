import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

export default defineConfig({
  base: "/ui/",
  plugins: [react()],
  server: { proxy: { "/v2": "http://127.0.0.1:8000" } },
  build: {
    outDir: "../patternstudio/api/ui",
    emptyOutDir: true,
    // light-dark() and CSS nesting stay as written
    target: ["chrome123", "firefox120", "safari17.5"],
    modulePreload: { polyfill: false },
    assetsInlineLimit: 0,
    license: { fileName: "assets/licenses.md" },
    rolldownOptions: {
      output: {
        // No content hash: the server makes the browser ask before it uses a copy (ETag), and the
        // committed build changes in place.
        entryFileNames: "assets/app.js",
        chunkFileNames: "assets/[name].js",
        assetFileNames: "assets/[name][extname]",
      },
    },
  },
  test: {
    include: ["src/**/*.test.{ts,tsx}"], // e2e has the browser tests
    environment: "jsdom",
    setupFiles: "src/test-setup.ts",
    restoreMocks: true,
    unstubGlobals: true,
  },
});

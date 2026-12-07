import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    coverage: {
      enabled: true,
      provider: "v8",
      include: ["src/**"],
      reporter: ["text-summary"],
      thresholds: { branches: 90, lines: 95, functions: 95, statements: 95 },
    },
  },
});

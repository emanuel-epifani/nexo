import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    globals: true,
    testTimeout: 10000000,
    hookTimeout: 10000000,
    fileParallelism: false,
    sequence: {
      concurrent: false,
    },
    projects: [
      {
        extends: true,
        test: {
          name: 'unit',
          include: ['tests/unit/**/*.test.ts'],
        },
      },
      {
        extends: true,
        test: {
          name: 'server',
          include: ['tests/e2e/**/*.test.ts', 'tests/stress/**/*.test.ts'],
          setupFiles: ['./tests/file-setup.ts'],
          globalSetup: ['./tests/global-setup.ts'],
        },
      },
    ],
  },
});

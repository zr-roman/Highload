import react from '@vitejs/plugin-react'
import { defineConfig } from 'vitest/config'
import { loadEnv } from 'vite'

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), "VITE_")
  const apiTarget = env.VITE_API_PROXY_TARGET || "http://localhost:8080"

  return {
    plugins: [react()],
    test: {
      include: ["src/**/*.{test,spec}.{ts,tsx}"],
      environment: 'jsdom',
      setupFiles: './src/test-setup.ts',
      restoreMocks: true,
      coverage: {
        provider: 'v8',
        thresholds: { lines: 85, branches: 75, functions: 90 },
        include: ['src/**/*.{ts,tsx}'],
        exclude: ['src/**/*.{test,spec}.{ts,tsx}', 'src/**/*.d.ts', 'src/test-setup.ts', 'src/testing.ts'],
        reporter: ['text', 'html', 'lcovonly', 'json-summary'],
        reportsDirectory: '../artifacts/coverage/frontend',
      },
    },
    server: {
      strictPort: true,
      proxy: {
        "/payments": { target: apiTarget, changeOrigin: true },
        "/balances": { target: apiTarget, changeOrigin: true },
        "/invariants": { target: apiTarget, changeOrigin: true },
        "/history": { target: apiTarget, changeOrigin: true },
      },
    },
  }
})

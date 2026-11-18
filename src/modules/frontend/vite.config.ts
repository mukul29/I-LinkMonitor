import react from '@vitejs/plugin-react'
import { defineConfig, loadEnv } from 'vite'

// https://vite.dev/config/
export default defineConfig(({ mode }) => {
  // Vite runs under Node, which doesn't load .env the way Bun does for the proxy, so read it
  // here ('' loads every variable, not just VITE_ ones).
  const env = loadEnv(mode, process.cwd(), '')
  return {
    plugins: [react()],
    server: {
      // The browser only talks to Vite; /api goes on to the gRPC proxy (server/proxy.ts).
      proxy: { '/api': `http://localhost:${env.PROXY_PORT ?? 3001}` },
    },
  }
})

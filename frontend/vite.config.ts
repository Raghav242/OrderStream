/// <reference types="vitest/config" />
import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';
import tailwindcss from '@tailwindcss/vite';

// Development proxy: the same /api routes the nginx container serves (docker/nginx.conf),
// pointed at the services' published ports.
const services: Record<string, number> = { order: 8080, inventory: 8081, payment: 8082, notification: 8083 };

const proxy = Object.fromEntries(
  Object.entries(services).map(([name, port]) => [
    `/api/${name}/`,
    { target: `http://localhost:${port}`, rewrite: (path: string) => path.replace(`/api/${name}`, '') },
  ]),
);

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    port: 5173,
    strictPort: true,
    proxy: {
      ...proxy,
      '/api/prometheus/': {
        target: 'http://localhost:9090',
        rewrite: (path: string) => path.replace('/api/prometheus/', '/api/v1/'),
      },
    },
  },
  // React and Recharts make up most of the single bundle; an internal tool does not need splitting.
  build: { chunkSizeWarningLimit: 1000 },
  test: {
    environment: 'jsdom',
    include: ['src/**/*.test.{ts,tsx}'],
  },
});

import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

// https://vite.dev/config/
export default defineConfig({
  base: '/console/',
  plugins: [react()],
  server: {
    proxy: {
      '/v1': 'http://127.0.0.1:47821',
      '/health': 'http://127.0.0.1:47821',
    },
  },
})

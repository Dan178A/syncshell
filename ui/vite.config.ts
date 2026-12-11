import { defineConfig } from 'vite';
import vue from '@vitejs/plugin-vue';

// El puerto 3107 está reservado para el panel en desarrollo (tauri.conf.json usa la misma URL).
export default defineConfig({
  plugins: [vue()],
  clearScreen: false,
  server: {
    port: 3107,
    strictPort: true,
  },
  build: {
    target: 'es2021',
    outDir: 'dist',
    emptyOutDir: true,
    sourcemap: false,
  },
});

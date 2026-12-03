import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// Dev-сервер слушает все интерфейсы (контейнер публикует порт 5173) и
// проксирует /api на backend в той же сети compose — CORS не нужен.
// usePolling: inotify не работает поверх маунта gRPC-FUSE с macOS.
export default defineConfig({
  plugins: [react()],
  server: {
    host: true,
    watch: { usePolling: true, interval: 500 },
    proxy: {
      "/api": {
        target: "http://graphviz-server:8787",
        changeOrigin: true,
      },
    },
  },
});

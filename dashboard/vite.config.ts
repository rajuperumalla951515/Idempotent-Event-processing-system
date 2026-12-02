import react from "@vitejs/plugin-react";
import tailwindcss from "@tailwindcss/vite";
import { defineConfig, loadEnv } from "vite";
import { fileURLToPath } from "node:url";

const envDir = fileURLToPath(new URL("..", import.meta.url));

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, envDir, "");
  const adminToken = env.DEMO_ADMIN_TOKEN ?? process.env.DEMO_ADMIN_TOKEN;

  return {
    envDir,
    plugins: [react(), tailwindcss()],
    server: {
      host: "0.0.0.0",
      port: 5173,
      proxy: {
        "/api": {
          target: env.API_BASE_URL ?? "http://localhost:8080",
          changeOrigin: true,
          configure: (proxy) => {
            proxy.on("proxyReq", (request) => {
              if (adminToken) request.setHeader("X-Admin-Token", adminToken);
            });
          },
        },
      },
    },
  };
});

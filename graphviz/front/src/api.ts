import type { GraphResponse } from "./types";

// Роутов нет: API проксируется vite-сервером на backend (vite.config.ts),
// ошибки приходят в {"error": "..."} — нормализуем их в Error.
export async function fetchVertex(id: string): Promise<GraphResponse> {
  const res = await fetch(`/api/vertex/${encodeURIComponent(id)}`);
  const body = await res.json();
  if (!res.ok) throw new Error(body.error ?? `HTTP ${res.status}`);
  return body;
}

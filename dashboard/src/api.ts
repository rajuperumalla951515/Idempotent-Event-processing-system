import type {
  ConsoleEvent,
  ConsoleOverview,
  EventFilter,
  Order,
  OutboxEvent,
  RedisLocksSnapshot,
  WorkbenchMode,
  WorkbenchPayload,
  WorkbenchPreview,
  WorkbenchResult,
} from "./types";

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, {
    ...init,
    cache: "no-store",
    headers: {
      ...(init?.body ? { "Content-Type": "application/json" } : {}),
      ...init?.headers,
    },
  });
  const result = (await response.json().catch(() => null)) as (T & { error?: string }) | null;
  if (!response.ok) {
    throw new Error(result?.error ?? `Request failed with HTTP ${response.status}`);
  }
  if (!result) throw new Error("The API returned an empty response");
  return result;
}

export function getOverview() {
  return request<ConsoleOverview>("/api/console/overview");
}

export function getEvents(status: EventFilter, query: string) {
  const params = new URLSearchParams();
  if (status !== "all") params.set("status", status);
  if (query.trim()) params.set("q", query.trim());
  const suffix = params.size > 0 ? `?${params.toString()}` : "";
  return request<ConsoleEvent[]>(`/api/console/events${suffix}`);
}

export function getOrders() {
  return request<Order[]>("/api/console/orders");
}

export function getOutbox() {
  return request<OutboxEvent[]>("/api/console/outbox");
}

export function getRedisLocks() {
  return request<RedisLocksSnapshot>("/api/console/redis-locks");
}

export function previewPayload(payload: WorkbenchPayload) {
  return request<WorkbenchPreview>("/api/console/workbench/preview", {
    method: "POST",
    body: JSON.stringify({ payload }),
  });
}

export function fireWorkbench(mode: WorkbenchMode, payload: WorkbenchPayload, count?: number) {
  return request<WorkbenchResult>("/api/console/workbench/fire", {
    method: "POST",
    body: JSON.stringify({ mode, count, payload }),
  });
}

export function setRedisOffline(offline: boolean) {
  return request<{ offline: boolean }>("/api/console/chaos/redis", {
    method: "POST",
    body: JSON.stringify({ offline }),
  });
}

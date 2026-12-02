import { NextRequest } from "next/server";

export const dynamic = "force-dynamic";

const allowedRoutes = new Map<string, string>([
  ["state", "GET"],
  ["metrics-summary", "GET"],
  ["demo/trigger", "POST"],
  ["demo/redis-toggle", "POST"],
]);

type RouteContext = {
  params: Promise<{ path: string[] }>;
};

async function proxy(request: NextRequest, context: RouteContext) {
  const { path } = await context.params;
  const route = path.join("/");
  const expectedMethod = allowedRoutes.get(route);
  if (!expectedMethod || request.method !== expectedMethod) {
    return Response.json({ error: "Not found" }, { status: 404 });
  }

  const token = process.env.DEMO_ADMIN_TOKEN;
  if (!token) {
    return Response.json({ error: "Dashboard admin token is not configured" }, { status: 503 });
  }

  const baseURL = process.env.API_BASE_URL ?? "http://api:8080";
  const target = `${baseURL.replace(/\/+$/, "")}/api/${route}`;
  const headers = new Headers({ "X-Admin-Token": token });
  let body: string | undefined;
  if (expectedMethod === "POST") {
    body = await request.text();
    headers.set("Content-Type", "application/json");
  }

  try {
    const upstream = await fetch(target, {
      method: expectedMethod,
      headers,
      body,
      cache: "no-store",
      signal: request.signal,
    });
    const responseBody = await upstream.arrayBuffer();
    return new Response(responseBody, {
      status: upstream.status,
      headers: {
        "Content-Type": upstream.headers.get("content-type") ?? "application/json",
        "Cache-Control": "no-store",
      },
    });
  } catch {
    return Response.json({ error: "Backend API is unavailable" }, { status: 502 });
  }
}

export const GET = proxy;
export const POST = proxy;

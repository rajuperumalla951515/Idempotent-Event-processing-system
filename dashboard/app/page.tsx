"use client";

import {
  Activity,
  AlertTriangle,
  ArrowUpRight,
  Check,
  ChevronRight,
  CircleDot,
  Database,
  Fingerprint,
  Layers3,
  LoaderCircle,
  LockKeyhole,
  Radio,
  RefreshCw,
  ShieldCheck,
  Siren,
  Wifi,
  WifiOff,
  Zap,
} from "lucide-react";
import { useCallback, useEffect, useMemo, useState } from "react";

type Order = {
  order_id: string;
  payment_id: string;
  amount_paise: number;
  currency: string;
  status: string;
  last_fencing_token: number;
  created_at: string;
};

type ProcessedEvent = {
  event_id: string;
  payload_hash: string;
  fencing_token: number;
  status: string;
  created_at: string;
};

type OutboxEvent = {
  id: string;
  aggregate_id: string;
  event_type: string;
  payload: unknown;
  published: boolean;
  created_at: string;
};

type Snapshot = {
  orders: Order[];
  processed_events: ProcessedEvent[];
  outbox_events: OutboxEvent[];
};

type Metrics = {
  webhooks_received_total: number;
  idempotency_duplicates_blocked_total: number;
  idempotency_payload_mismatch_total: number;
  redis_fallback_executions_total: number;
  redis_available: boolean;
  simulate_outage: boolean;
  redis_status_error: boolean;
};

type TriggerResult = {
  scenario: string;
  event_id: string;
  payment_id: string;
  requests: number;
  accepted: number;
  rejected: number;
  transport_errors: number;
  status_counts: Record<string, number>;
};

type FeedItem = {
  id: string;
  time: string;
  scenario: string;
  eventId: string;
  status: string;
  outcome: string;
  tone: "green" | "red" | "amber";
};

type DatabaseTab = "orders" | "processed_events" | "outbox_events";

const emptySnapshot: Snapshot = { orders: [], processed_events: [], outbox_events: [] };
const emptyMetrics: Metrics = {
  webhooks_received_total: 0,
  idempotency_duplicates_blocked_total: 0,
  idempotency_payload_mismatch_total: 0,
  redis_fallback_executions_total: 0,
  redis_available: false,
  simulate_outage: false,
  redis_status_error: false,
};

function money(amountPaise: number) {
  return new Intl.NumberFormat("en-IN", {
    style: "currency",
    currency: "INR",
    maximumFractionDigits: 2,
  }).format(amountPaise / 100);
}

function shortID(value: string, start = 10) {
  return value.length > start + 7 ? `${value.slice(0, start)}...${value.slice(-5)}` : value;
}

function timestamp(value: string) {
  return new Date(value).toLocaleTimeString("en-IN", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

export default function Dashboard() {
  const [snapshot, setSnapshot] = useState<Snapshot>(emptySnapshot);
  const [metrics, setMetrics] = useState<Metrics>(emptyMetrics);
  const [feed, setFeed] = useState<FeedItem[]>([]);
  const [tab, setTab] = useState<DatabaseTab>("orders");
  const [busy, setBusy] = useState<string | null>(null);
  const [lastEvent, setLastEvent] = useState<{ eventId: string; paymentId: string } | null>(null);
  const [error, setError] = useState("");
  const [lastUpdated, setLastUpdated] = useState<Date | null>(null);

  const refresh = useCallback(async () => {
    const [stateResponse, metricsResponse] = await Promise.all([
      fetch("/api/state", { cache: "no-store" }),
      fetch("/api/metrics-summary", { cache: "no-store" }),
    ]);
    if (!stateResponse.ok || !metricsResponse.ok) {
      const failed = !stateResponse.ok ? stateResponse : metricsResponse;
      const body = (await failed.json().catch(() => null)) as { error?: string } | null;
      throw new Error(body?.error ?? `Dashboard API returned HTTP ${failed.status}`);
    }
    const [nextSnapshot, nextMetrics] = (await Promise.all([
      stateResponse.json(),
      metricsResponse.json(),
    ])) as [Snapshot, Metrics];
    setSnapshot(nextSnapshot);
    setMetrics(nextMetrics);
    setLastUpdated(new Date());
    setError("");
  }, []);

  useEffect(() => {
    let active = true;
    const poll = async () => {
      try {
        await refresh();
      } catch (reason) {
        if (active) setError(reason instanceof Error ? reason.message : "Could not load dashboard data");
      }
    };
    void poll();
    const timer = window.setInterval(() => void poll(), 1500);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, [refresh]);

  const savedPercent = useMemo(() => {
    const total = metrics.webhooks_received_total;
    if (total <= 0) return 0;
    return Math.min(100, Math.round((metrics.idempotency_duplicates_blocked_total / total) * 100));
  }, [metrics]);

  const pushFeed = (result: TriggerResult) => {
    const entries: FeedItem[] = [];
    for (const [status, count] of Object.entries(result.status_counts)) {
      for (let index = 0; index < count; index += 1) {
        const isAccepted = status === "202";
        const isTampered = result.scenario === "tampered_signature";
        const tone = isAccepted ? "green" : isTampered ? "amber" : status === "transport_error" ? "red" : "amber";
        entries.push({
          id: `${Date.now()}-${entries.length}-${Math.random()}`,
          time: new Date().toISOString(),
          scenario: result.scenario.replaceAll("_", " "),
          eventId: result.event_id,
          status: status === "transport_error" ? "ERR" : status,
          outcome: isAccepted
            ? result.scenario === "payload_drift"
              ? "Queued · worker checks fingerprint"
              : result.scenario === "duplicate_burst"
                ? "Accepted · Redis/PostgreSQL deduplication check pending"
              : "Accepted · queued for processing"
            : isTampered
              ? "Rejected · invalid signature"
              : status === "transport_error"
                ? "Request could not reach API"
                : "Rejected · backend response",
          tone,
        });
      }
    }
    setFeed((previous) => [...entries.reverse(), ...previous].slice(0, 60));
  };

  const trigger = async (scenario: string, payload: Record<string, unknown>) => {
    setBusy(scenario);
    setError("");
    try {
      const response = await fetch("/api/demo/trigger", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ scenario, ...payload }),
      });
      const result = (await response.json()) as TriggerResult & { error?: string };
      if (!response.ok) throw new Error(result.error ?? `Scenario failed with HTTP ${response.status}`);
      if (result.accepted > 0 && scenario !== "tampered_signature") {
        setLastEvent({ eventId: result.event_id, paymentId: result.payment_id });
      }
      pushFeed(result);
      void refresh().catch((reason) => {
        setError(reason instanceof Error ? reason.message : "Could not refresh dashboard");
      });
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Could not trigger scenario");
    } finally {
      setBusy(null);
    }
  };

  const toggleRedis = async () => {
    const simulateOutage = !metrics.simulate_outage;
    const tone: FeedItem["tone"] = simulateOutage ? "amber" : "green";
    setBusy("redis-toggle");
    setError("");
    try {
      const response = await fetch("/api/demo/redis-toggle", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ simulate_outage: simulateOutage }),
      });
      const result = (await response.json()) as { error?: string };
      if (!response.ok) throw new Error(result.error ?? `Redis toggle failed with HTTP ${response.status}`);
      setMetrics((current) => ({ ...current, simulate_outage: simulateOutage }));
      setFeed((previous) => [
        {
          id: `${Date.now()}-redis`,
          time: new Date().toISOString(),
          scenario: "redis toggle",
          eventId: "—",
          status: "ADMIN",
          outcome: simulateOutage ? "Fallback enabled · PostgreSQL remains authoritative" : "Redis locking restored",
          tone,
        },
        ...previous,
      ].slice(0, 60));
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Could not change Redis state");
    } finally {
      setBusy(null);
    }
  };

  const drift = () => {
    if (!lastEvent) return;
    void trigger("payload_drift", {
      event_id: lastEvent.eventId,
      payment_id: lastEvent.paymentId,
      amount_paise: 500000,
      count: 1,
    });
  };

  const redisOffline = metrics.simulate_outage || !metrics.redis_available;
  const redisLabel = metrics.redis_status_error
    ? "REDIS STATUS ERROR"
    : metrics.simulate_outage
      ? "REDIS OFFLINE · PG FALLBACK"
      : metrics.redis_available
        ? "REDIS HEALTHY"
        : "REDIS STATUS UNKNOWN";
  const tabs: { id: DatabaseTab; label: string; count: number }[] = [
    { id: "orders", label: "Orders", count: snapshot.orders.length },
    { id: "processed_events", label: "Processed events", count: snapshot.processed_events.length },
    { id: "outbox_events", label: "Outbox", count: snapshot.outbox_events.length },
  ];

  return (
    <main className="mx-auto min-h-screen max-w-[1500px] px-4 pb-10 pt-5 sm:px-7 lg:px-10">
      <header className="mb-8 flex flex-wrap items-center justify-between gap-5 border-b border-white/[0.07] pb-5">
        <div className="flex items-center gap-3">
          <div className="flex h-10 w-10 items-center justify-center rounded-xl border border-emerald-300/20 bg-emerald-300/[0.08] text-emerald-300">
            <Activity size={21} />
          </div>
          <div>
            <div className="flex items-center gap-2">
              <span className="text-[17px] font-semibold tracking-tight text-white">pulse</span>
              <span className="rounded border border-white/10 px-1.5 py-0.5 text-[9px] font-bold uppercase tracking-[0.16em] text-slate-400">
                operations
              </span>
            </div>
            <p className="mt-0.5 text-xs text-slate-500">Payment reliability console</p>
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-3">
          <span className="inline-flex items-center gap-2 rounded-full border border-white/[0.08] bg-white/[0.025] px-3 py-1.5 text-[11px] text-slate-400">
            <span className="relative flex h-2 w-2">
              <span className="absolute inline-flex h-full w-full animate-ping rounded-full bg-emerald-400 opacity-40" />
              <span className="relative inline-flex h-2 w-2 rounded-full bg-emerald-400" />
            </span>
            LIVE · auto-refresh 1.5s
          </span>
          <span className={`inline-flex items-center gap-2 rounded-full border px-3 py-1.5 text-[11px] font-semibold tracking-wide ${redisOffline ? "border-amber-400/20 bg-amber-400/[0.07] text-amber-300" : "border-emerald-400/20 bg-emerald-400/[0.06] text-emerald-300"}`}>
            {redisOffline ? <WifiOff size={13} /> : <Wifi size={13} />}
            {redisLabel}
          </span>
        </div>
      </header>

      <section className="mb-7 flex flex-wrap items-end justify-between gap-3">
        <div>
          <p className="mb-1.5 text-[10px] font-bold uppercase tracking-[0.2em] text-emerald-300/80">System overview</p>
          <h1 className="text-2xl font-semibold tracking-tight text-white sm:text-[30px]">Idempotency control room</h1>
          <p className="mt-1.5 max-w-2xl text-sm text-slate-500">Observe webhook protection, simulate failure modes, and inspect transactional outcomes.</p>
        </div>
        <div className="flex items-center gap-2 text-[11px] text-slate-500">
          <RefreshCw size={12} className={lastUpdated ? "" : "animate-spin"} />
          {lastUpdated ? `Updated ${timestamp(lastUpdated.toISOString())}` : "Connecting to services"}
        </div>
      </section>

      {error && (
        <div role="alert" className="mb-5 flex items-center gap-2 rounded-lg border border-rose-400/20 bg-rose-400/[0.06] px-4 py-3 text-sm text-rose-200">
          <AlertTriangle size={16} className="shrink-0" />
          <span>{error}</span>
        </div>
      )}

      <section aria-label="System metrics" className="mb-6 grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
        <MetricCard label="Webhooks received" value={metrics.webhooks_received_total} caption="Signed requests accepted" icon={Radio} accent="cyan" trend="API" />
        <MetricCard label="Duplicates blocked" value={metrics.idempotency_duplicates_blocked_total} caption={`${savedPercent}% of webhook volume`} icon={ShieldCheck} accent="green" trend="REDIS" />
        <MetricCard label="Payload mismatches" value={metrics.idempotency_payload_mismatch_total} caption="Critical-field drift rejected" icon={Fingerprint} accent="rose" trend="GUARDED" />
        <MetricCard label="Postgres fallbacks" value={metrics.redis_fallback_executions_total} caption="Redis bypass · ACID path" icon={Database} accent="amber" trend="RESILIENT" />
      </section>

      <section className="mb-6 grid gap-4 xl:grid-cols-[1.05fr_0.95fr]">
        <div className="overflow-hidden rounded-2xl border border-white/[0.08] bg-[#0e131a]/90">
          <PanelHeading icon={Zap} title="Webhook simulator" subtitle="Trigger signed payment events and controlled failure scenarios" badge="CHAOS LAB" />
          <div className="grid gap-3 p-4 sm:grid-cols-2">
            <ScenarioButton
              title="Send single payment"
              description="One clean ₹500 capture event"
              icon={ArrowUpRight}
              loading={busy === "single"}
              disabled={busy !== null}
              onClick={() => void trigger("single", { amount_paise: 50000, count: 1 })}
              accent="green"
            />
            <ScenarioButton
              title="Fire 50 duplicates"
              description="Same event · concurrent request burst"
              icon={Layers3}
              loading={busy === "duplicate_burst"}
              disabled={busy !== null}
              onClick={() => void trigger("duplicate_burst", { amount_paise: 50000, count: 50 })}
              accent="blue"
            />
            <ScenarioButton
              title="Test payload drift"
              description="Reuse event · alter ₹500 to ₹5,000"
              icon={Fingerprint}
              loading={busy === "payload_drift"}
              disabled={busy !== null || !lastEvent}
              onClick={drift}
              accent="rose"
            />
            <ScenarioButton
              title="Tamper signature"
              description="Invalid HMAC · expected 401 rejection"
              icon={Siren}
              loading={busy === "tampered_signature"}
              disabled={busy !== null}
              onClick={() => void trigger("tampered_signature", { amount_paise: 50000, count: 1 })}
              accent="amber"
            />
          </div>
          <div className="mx-4 mb-4 flex flex-wrap items-center justify-between gap-4 rounded-xl border border-white/[0.07] bg-[#090d12] px-4 py-3">
            <div className="flex items-center gap-3">
              <div className={`flex h-9 w-9 items-center justify-center rounded-lg ${metrics.simulate_outage ? "bg-amber-300/10 text-amber-300" : "bg-sky-300/10 text-sky-300"}`}>
                {metrics.simulate_outage ? <WifiOff size={17} /> : <LockKeyhole size={17} />}
              </div>
              <div>
                <p className="text-xs font-semibold text-slate-200">Simulate Redis outage</p>
                <p className="mt-0.5 text-[10px] text-slate-500">Worker uses PostgreSQL uniqueness and transactions</p>
              </div>
            </div>
            <button
              type="button"
              role="switch"
              aria-checked={metrics.simulate_outage}
              aria-label="Simulate Redis outage"
              disabled={busy !== null || !metrics.redis_available}
              onClick={() => void toggleRedis()}
              className={`relative h-6 w-11 rounded-full border transition-colors disabled:cursor-not-allowed disabled:opacity-50 ${metrics.simulate_outage ? "border-amber-300/40 bg-amber-300/30" : "border-slate-600 bg-slate-800"}`}
            >
              <span className={`absolute top-[3px] h-4 w-4 rounded-full bg-white shadow transition-transform ${metrics.simulate_outage ? "translate-x-[22px]" : "translate-x-[3px]"}`} />
            </button>
          </div>
          <p className="px-5 pb-4 text-[10px] leading-relaxed text-slate-600">
            Payload drift is verified asynchronously by the worker after the webhook receives <code className="text-slate-400">202</code>. Run a payment or burst first to enable this test.
          </p>
        </div>

        <div className="flex min-h-[310px] flex-col overflow-hidden rounded-2xl border border-white/[0.08] bg-[#0e131a]/90">
          <PanelHeading icon={Activity} title="Live request feed" subtitle="Scenario results and webhook responses" badge={`${feed.length} EVENTS`} />
          <div className="scrollbar-thin grid-glow flex-1 overflow-y-auto px-4">
            {feed.length === 0 ? (
              <div className="flex h-full min-h-[210px] flex-col items-center justify-center text-center">
                <div className="mb-3 flex h-11 w-11 items-center justify-center rounded-full border border-white/[0.07] bg-white/[0.025] text-slate-500"><Radio size={18} /></div>
                <p className="text-xs font-medium text-slate-300">Waiting for activity</p>
                <p className="mt-1 text-[11px] text-slate-600">Trigger a scenario to populate the event stream.</p>
              </div>
            ) : (
              <div className="divide-y divide-white/[0.045]">
                {feed.map((item) => <FeedRow key={item.id} item={item} />)}
              </div>
            )}
          </div>
          <div className="flex items-center justify-between border-t border-white/[0.06] px-4 py-2.5 text-[10px] text-slate-600">
            <span>Newest first · retained locally</span><span>{feed.length}/60</span>
          </div>
        </div>
      </section>

      <section className="overflow-hidden rounded-2xl border border-white/[0.08] bg-[#0e131a]/90">
        <div className="flex flex-wrap items-center justify-between gap-4 border-b border-white/[0.06] px-5 py-4">
          <div className="flex items-center gap-3">
            <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-violet-300/[0.09] text-violet-300"><Database size={17} /></div>
            <div><h2 className="text-sm font-semibold text-slate-100">Live database inspector</h2><p className="mt-0.5 text-[11px] text-slate-500">PostgreSQL · latest 20 records per table</p></div>
          </div>
          <span className="inline-flex items-center gap-1.5 text-[10px] text-slate-500"><CircleDot size={11} className="text-emerald-400" />READ ONLY</span>
        </div>
        <div className="flex gap-1 overflow-x-auto border-b border-white/[0.06] px-4 pt-2">
          {tabs.map((item) => (
            <button key={item.id} type="button" onClick={() => setTab(item.id)} className={`flex shrink-0 items-center gap-2 rounded-t-lg px-3 py-2.5 text-xs transition ${tab === item.id ? "border-b-2 border-emerald-300 text-emerald-200" : "text-slate-500 hover:text-slate-300"}`}>
              {item.label}<span className={`rounded-md px-1.5 py-0.5 text-[9px] ${tab === item.id ? "bg-emerald-300/10 text-emerald-200" : "bg-white/[0.05] text-slate-500"}`}>{item.count}</span>
            </button>
          ))}
        </div>
        <div className="scrollbar-thin min-h-[230px] overflow-x-auto">
          {tab === "orders" && <OrdersTable rows={snapshot.orders} />}
          {tab === "processed_events" && <ProcessedTable rows={snapshot.processed_events} />}
          {tab === "outbox_events" && <OutboxTable rows={snapshot.outbox_events} />}
        </div>
        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-white/[0.06] px-5 py-3 text-[10px] text-slate-600">
          <span>Exactly-once effects are enforced at the database transaction boundary.</span>
          <span className="inline-flex items-center gap-1.5 text-slate-500"><Check size={12} className="text-emerald-400" />UNIQUE(payment_id) · PRIMARY KEY(event_id)</span>
        </div>
      </section>
      <footer className="flex flex-wrap items-center justify-between gap-2 px-1 pt-5 text-[10px] text-slate-600">
        <span>Pulse Reliability Console <span className="mx-1.5 text-slate-700">/</span> local demo environment</span>
        <span className="inline-flex items-center gap-1.5"><ShieldCheck size={11} />HMAC verified · fencing enabled · transactional outbox</span>
      </footer>
    </main>
  );
}

function MetricCard({
  label,
  value,
  caption,
  icon: Icon,
  accent,
  trend,
}: {
  label: string;
  value: number;
  caption: string;
  icon: typeof Activity;
  accent: "cyan" | "green" | "rose" | "amber";
  trend: string;
}) {
  const colors = {
    cyan: "text-cyan-300 bg-cyan-300/[0.08] border-cyan-300/10",
    green: "text-emerald-300 bg-emerald-300/[0.08] border-emerald-300/10",
    rose: "text-rose-300 bg-rose-300/[0.08] border-rose-300/10",
    amber: "text-amber-300 bg-amber-300/[0.08] border-amber-300/10",
  };
  return (
    <article className="relative overflow-hidden rounded-xl border border-white/[0.08] bg-[#0e131a]/90 p-4">
      <div className="mb-5 flex items-start justify-between">
        <div className={`flex h-9 w-9 items-center justify-center rounded-lg border ${colors[accent]}`}><Icon size={17} /></div>
        <span className="rounded border border-white/[0.06] px-1.5 py-1 text-[8px] font-semibold tracking-[0.12em] text-slate-600">{trend}</span>
      </div>
      <div className="font-mono text-[27px] font-semibold leading-none tracking-tight text-white">{Math.round(value).toLocaleString("en-IN")}</div>
      <div className="mt-2 text-xs font-medium text-slate-300">{label}</div>
      <div className="mt-1 text-[10px] text-slate-600">{caption}</div>
    </article>
  );
}

function PanelHeading({
  icon: Icon,
  title,
  subtitle,
  badge,
}: {
  icon: typeof Activity;
  title: string;
  subtitle: string;
  badge: string;
}) {
  return (
    <div className="flex items-center justify-between gap-3 border-b border-white/[0.06] px-5 py-4">
      <div className="flex items-center gap-3">
        <div className="flex h-8 w-8 items-center justify-center rounded-lg bg-white/[0.04] text-slate-300"><Icon size={16} /></div>
        <div><h2 className="text-sm font-semibold text-slate-100">{title}</h2><p className="mt-0.5 text-[10px] text-slate-500">{subtitle}</p></div>
      </div>
      <span className="shrink-0 rounded border border-white/[0.07] px-1.5 py-1 text-[8px] font-semibold tracking-[0.12em] text-slate-500">{badge}</span>
    </div>
  );
}

function ScenarioButton({
  title,
  description,
  icon: Icon,
  loading,
  disabled,
  onClick,
  accent,
}: {
  title: string;
  description: string;
  icon: typeof Activity;
  loading: boolean;
  disabled: boolean;
  onClick: () => void;
  accent: "green" | "blue" | "rose" | "amber";
}) {
  const style = {
    green: "group-hover:border-emerald-300/20 group-hover:bg-emerald-300/[0.025] text-emerald-300",
    blue: "group-hover:border-sky-300/20 group-hover:bg-sky-300/[0.025] text-sky-300",
    rose: "group-hover:border-rose-300/20 group-hover:bg-rose-300/[0.025] text-rose-300",
    amber: "group-hover:border-amber-300/20 group-hover:bg-amber-300/[0.025] text-amber-300",
  };
  return (
    <button type="button" onClick={onClick} disabled={disabled} className={`group flex min-h-[84px] items-center gap-3 rounded-xl border border-white/[0.07] bg-[#0a0e13] p-3.5 text-left transition hover:border-white/[0.14] disabled:cursor-not-allowed disabled:opacity-45 ${style[accent]}`}>
      <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-lg bg-white/[0.04]">{loading ? <LoaderCircle size={17} className="animate-spin" /> : <Icon size={17} />}</span>
      <span className="min-w-0 flex-1">
        <span className="block text-xs font-semibold text-slate-200">{title}</span>
        <span className="mt-1 block text-[10px] leading-relaxed text-slate-500">{description}</span>
      </span>
      <ChevronRight size={14} className="shrink-0 text-slate-700 transition group-hover:translate-x-0.5 group-hover:text-slate-400" />
    </button>
  );
}

function FeedRow({ item }: { item: FeedItem }) {
  const tone = {
    green: "bg-emerald-400",
    red: "bg-rose-400",
    amber: "bg-amber-400",
  };
  return (
    <div className="flex items-start gap-3 py-3">
      <span className={`mt-1.5 h-1.5 w-1.5 shrink-0 rounded-full ${tone[item.tone]}`} />
      <div className="min-w-0 flex-1">
        <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
          <span className="text-[11px] font-medium capitalize text-slate-300">{item.scenario}</span>
          <span className="font-mono text-[9px] text-slate-600">{item.status}</span>
          <span className="font-mono text-[9px] text-slate-600">{shortID(item.eventId, 12)}</span>
        </div>
        <p className="mt-1 text-[10px] text-slate-500">{item.outcome}</p>
      </div>
      <time className="shrink-0 pt-0.5 text-[9px] tabular-nums text-slate-600">{timestamp(item.time)}</time>
    </div>
  );
}

function EmptyTable({ columns, message }: { columns: number; message: string }) {
  return <div className="flex min-h-[210px] items-center justify-center text-xs text-slate-600"><span className="sr-only">{columns} columns. </span>{message}</div>;
}

function OrdersTable({ rows }: { rows: Order[] }) {
  if (rows.length === 0) return <EmptyTable columns={6} message="No orders yet · trigger a payment to see database effects" />;
  return (
    <table className="w-full min-w-[780px] text-left text-xs">
      <thead><tr className="text-[9px] uppercase tracking-[0.13em] text-slate-600">
        <th className="px-5 py-3 font-medium">Order / payment</th><th className="px-4 py-3 font-medium">Amount</th><th className="px-4 py-3 font-medium">Status</th><th className="px-4 py-3 font-medium">Fence token</th><th className="px-5 py-3 font-medium">Created</th>
      </tr></thead>
      <tbody className="divide-y divide-white/[0.045]">
        {rows.map((row) => <tr key={row.order_id} className="text-slate-300 hover:bg-white/[0.015]">
          <td className="px-5 py-3"><span className="block font-mono text-[10px] text-slate-300">{shortID(row.order_id, 12)}</span><span className="mt-1 block font-mono text-[9px] text-slate-600">{shortID(row.payment_id, 16)}</span></td>
          <td className="px-4 py-3 font-mono text-[11px] text-white">{money(row.amount_paise)}</td>
          <td className="px-4 py-3"><StatusPill value={row.status} /></td>
          <td className="px-4 py-3 font-mono text-[10px] text-slate-400">#{row.last_fencing_token}</td>
          <td className="px-5 py-3 font-mono text-[10px] text-slate-500">{timestamp(row.created_at)}</td>
        </tr>)}
      </tbody>
    </table>
  );
}

function ProcessedTable({ rows }: { rows: ProcessedEvent[] }) {
  if (rows.length === 0) return <EmptyTable columns={4} message="No processed events yet" />;
  return (
    <table className="w-full min-w-[720px] text-left text-xs">
      <thead><tr className="text-[9px] uppercase tracking-[0.13em] text-slate-600">
        <th className="px-5 py-3 font-medium">Event ID</th><th className="px-4 py-3 font-medium">Payload hash</th><th className="px-4 py-3 font-medium">Fence token</th><th className="px-4 py-3 font-medium">Status</th><th className="px-5 py-3 font-medium">Created</th>
      </tr></thead>
      <tbody className="divide-y divide-white/[0.045]">
        {rows.map((row) => <tr key={row.event_id} className="text-slate-300 hover:bg-white/[0.015]">
          <td className="px-5 py-3 font-mono text-[10px]">{shortID(row.event_id, 18)}</td><td className="px-4 py-3 font-mono text-[10px] text-slate-500">{shortID(row.payload_hash, 13)}</td><td className="px-4 py-3 font-mono text-[10px]">#{row.fencing_token}</td><td className="px-4 py-3"><StatusPill value={row.status} /></td><td className="px-5 py-3 font-mono text-[10px] text-slate-500">{timestamp(row.created_at)}</td>
        </tr>)}
      </tbody>
    </table>
  );
}

function OutboxTable({ rows }: { rows: OutboxEvent[] }) {
  if (rows.length === 0) return <EmptyTable columns={4} message="No outbox events yet" />;
  return (
    <table className="w-full min-w-[720px] text-left text-xs">
      <thead><tr className="text-[9px] uppercase tracking-[0.13em] text-slate-600">
        <th className="px-5 py-3 font-medium">Outbox ID</th><th className="px-4 py-3 font-medium">Aggregate</th><th className="px-4 py-3 font-medium">Event type</th><th className="px-4 py-3 font-medium">Published</th><th className="px-5 py-3 font-medium">Created</th>
      </tr></thead>
      <tbody className="divide-y divide-white/[0.045]">
        {rows.map((row) => <tr key={row.id} className="text-slate-300 hover:bg-white/[0.015]">
          <td className="px-5 py-3 font-mono text-[10px]">{shortID(row.id, 12)}</td><td className="px-4 py-3 font-mono text-[10px] text-slate-500">{shortID(row.aggregate_id, 16)}</td><td className="px-4 py-3"><span className="rounded border border-violet-300/10 bg-violet-300/[0.05] px-2 py-1 text-[9px] font-medium text-violet-200">{row.event_type}</span></td><td className="px-4 py-3"><StatusPill value={row.published ? "PUBLISHED" : "QUEUED"} /></td><td className="px-5 py-3 font-mono text-[10px] text-slate-500">{timestamp(row.created_at)}</td>
        </tr>)}
      </tbody>
    </table>
  );
}

function StatusPill({ value }: { value: string }) {
  const success = ["COMPLETED", "CAPTURED", "PUBLISHED"].includes(value.toUpperCase());
  return <span className={`rounded-full border px-2 py-1 text-[8px] font-semibold tracking-[0.1em] ${success ? "border-emerald-300/15 bg-emerald-300/[0.06] text-emerald-300" : "border-amber-300/15 bg-amber-300/[0.06] text-amber-300"}`}>{value}</span>;
}

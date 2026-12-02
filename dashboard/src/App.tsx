import {
  Activity,
  AlertTriangle,
  ArrowDown,
  Bolt,
  Boxes,
  Braces,
  Check,
  CheckCircle2,
  ChevronDown,
  CircleHelp,
  Clock3,
  Copy,
  Database,
  ExternalLink,
  Fingerprint,
  GitBranch,
  ListFilter,
  LoaderCircle,
  LockKeyhole,
  Menu,
  Plus,
  Radio,
  RefreshCw,
  Search,
  Send,
  ShieldAlert,
  ShieldCheck,
  Terminal,
  Timer,
  Wifi,
  WifiOff,
  X,
} from "lucide-react";
import {
  fireWorkbench,
  getEvents,
  getOrders,
  getOutbox,
  getOverview,
  getRedisLocks,
  previewPayload,
  setRedisOffline,
} from "./api";
import type {
  ConsoleEvent,
  ConsoleOverview,
  ConsoleView,
  EventFilter,
  Order,
  OutboxEvent,
  RedisLocksSnapshot,
  WorkbenchMode,
  WorkbenchPayload,
  WorkbenchPreview,
  WorkbenchResult,
} from "./types";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";

const initialOverview: ConsoleOverview = {
  metrics: {
    webhooks_received_total: 0,
    webhooks_per_second: 0,
    idempotency_duplicates_blocked_total: 0,
    deduplication_efficiency: 0,
    idempotency_payload_mismatch_total: 0,
    redis_fallback_executions_total: 0,
  },
  kafka: { status: "CONNECTING", latency_ms: 0 },
  redis: {
    status: "CONNECTING",
    available: false,
    circuit_open: false,
    simulated_outage: false,
    latency_ms: 0,
    fencing_token: 0,
  },
  postgres: { status: "CONNECTING", latency_ms: 0 },
  worker_replicas: 0,
  go_runtime: "—",
  prometheus_url: "http://localhost:9090/graph",
};

const defaultPayload = (): WorkbenchPayload => ({
  event_id: newID("evt"),
  payment_id: newID("pay"),
  amount_paise: 50000,
  currency: "INR",
  status: "CAPTURED",
});

const navGroups: { label: string; links: { id: ConsoleView; label: string; icon: typeof Activity }[] }[] = [
  {
    label: "Observability",
    links: [
      { id: "events", label: "Event Stream", icon: Radio },
      { id: "orders", label: "Orders Ledger", icon: Database },
      { id: "outbox", label: "Transactional Outbox", icon: Boxes },
    ],
  },
  {
    label: "Infrastructure & locks",
    links: [
      { id: "locks", label: "Redis Lock Inspector", icon: LockKeyhole },
      { id: "mismatches", label: "Dead-letter / Mismatches", icon: ShieldAlert },
    ],
  },
  {
    label: "Testing & chaos",
    links: [{ id: "workbench", label: "Webhook Workbench", icon: Terminal }],
  },
];

const statusTabs: { id: EventFilter; label: string }[] = [
  { id: "all", label: "All Events" },
  { id: "completed", label: "Completed" },
  { id: "duplicate_blocked", label: "Duplicate Blocked" },
  { id: "processing", label: "Processing" },
  { id: "hash_mismatch", label: "Hash Mismatch" },
];

function newID(prefix: string) {
  const suffix = typeof crypto !== "undefined" && "randomUUID" in crypto
    ? crypto.randomUUID().replaceAll("-", "").slice(0, 14)
    : Math.random().toString(16).slice(2, 16);
  return `${prefix}_${suffix}`;
}

function formatNumber(value: number) {
  return Math.round(value).toLocaleString("en-US");
}

function formatMoney(amountPaise: number, currency = "INR") {
  return new Intl.NumberFormat("en-IN", {
    style: "currency",
    currency,
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
  }).format(amountPaise / 100);
}

function formatTimestamp(value: string) {
  return new Date(value).toISOString().replace("T", " ").replace("Z", " UTC");
}

function relativeTime(value: string) {
  const seconds = Math.max(0, Math.floor((Date.now() - new Date(value).getTime()) / 1000));
  if (seconds < 5) return "now";
  if (seconds < 60) return `${seconds}s ago`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes}m ago`;
  return `${Math.floor(minutes / 60)}h ago`;
}

function compact(value: string, start = 15, end = 7) {
  if (value.length <= start + end + 3) return value;
  return `${value.slice(0, start)}...${value.slice(-end)}`;
}

function jsonIndent(value: unknown) {
  return JSON.stringify(value, null, 2);
}

function badgeStatus(value: string) {
  const status = value.toUpperCase();
  if (["COMPLETED", "CAPTURED", "HEALTHY", "CONNECTED", "ACID_READY", "PUBLISHED"].includes(status)) return "good";
  if (["DUPLICATE_BLOCKED", "CIRCUIT_OPEN", "SIMULATED_OUTAGE", "QUEUED"].includes(status)) return "warn";
  if (["PROCESSING", "LOCKED", "CONNECTING"].includes(status)) return "info";
  if (["FAILED", "MISMATCH", "HASH_MISMATCH", "UNAVAILABLE", "REJECTED"].includes(status)) return "bad";
  return "neutral";
}

export default function App() {
  const [overview, setOverview] = useState(initialOverview);
  const [events, setEvents] = useState<ConsoleEvent[]>([]);
  const [orders, setOrders] = useState<Order[]>([]);
  const [outbox, setOutbox] = useState<OutboxEvent[]>([]);
  const [locks, setLocks] = useState<RedisLocksSnapshot>({
    available: false,
    circuit_open: false,
    simulated_outage: false,
    fencing_token: 0,
    locks: [],
  });
  const [view, setView] = useState<ConsoleView>("events");
  const [filter, setFilter] = useState<EventFilter>("all");
  const [query, setQuery] = useState("");
  const [selected, setSelected] = useState<ConsoleEvent | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState("");
  const [toast, setToast] = useState("");
  const [lastUpdated, setLastUpdated] = useState<Date | null>(null);
  const [payloadText, setPayloadText] = useState(() => jsonIndent(defaultPayload()));
  const [preview, setPreview] = useState<WorkbenchPreview | null>(null);
  const [previewError, setPreviewError] = useState("");
  const [corruptSignature, setCorruptSignature] = useState(false);
  const [workbenchResult, setWorkbenchResult] = useState<WorkbenchResult | null>(null);
  const [workbenchHistory, setWorkbenchHistory] = useState<WorkbenchResult[]>([]);
  const [lastValidPayload, setLastValidPayload] = useState<WorkbenchPayload | null>(null);
  const [running, setRunning] = useState<WorkbenchMode | null>(null);
  const [mobileNavOpen, setMobileNavOpen] = useState(false);
  const searchRef = useRef<HTMLInputElement>(null);

  const parsedPayload = useMemo(() => {
    try {
      return JSON.parse(payloadText) as WorkbenchPayload;
    } catch {
      return null;
    }
  }, [payloadText]);

  const refresh = useCallback(async (quiet = false) => {
    if (!quiet) setRefreshing(true);
    try {
      const [nextOverview, nextEvents, nextOrders, nextOutbox, nextLocks] = await Promise.all([
        getOverview(),
        getEvents(filter, query),
        getOrders(),
        getOutbox(),
        getRedisLocks(),
      ]);
      setOverview(nextOverview);
      setEvents(nextEvents);
      setOrders(nextOrders);
      setOutbox(nextOutbox);
      setLocks(nextLocks);
      setLastUpdated(new Date());
      setError("");
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Console data could not be refreshed");
    } finally {
      if (!quiet) setRefreshing(false);
    }
  }, [filter, query]);

  useEffect(() => {
    void refresh();
  }, [refresh]);

  useEffect(() => {
    if (!autoRefresh) return;
    const timer = window.setInterval(() => void refresh(true), 2000);
    return () => window.clearInterval(timer);
  }, [autoRefresh, refresh]);

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      const target = event.target as HTMLElement | null;
      const isEditing = target?.tagName === "INPUT" || target?.tagName === "TEXTAREA";
      if (event.key === "/" && !isEditing) {
        event.preventDefault();
        searchRef.current?.focus();
      }
      if (event.key === "Escape") {
        setSelected(null);
        setMobileNavOpen(false);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  useEffect(() => {
    if (!toast) return;
    const timer = window.setTimeout(() => setToast(""), 3800);
    return () => window.clearTimeout(timer);
  }, [toast]);

  useEffect(() => {
    if (view !== "workbench" || !parsedPayload) {
      setPreview(null);
      setPreviewError("");
      return;
    }
    let active = true;
    const timer = window.setTimeout(() => {
      void previewPayload(parsedPayload)
        .then((result) => {
          if (active) {
            setPreview(result);
            setPreviewError("");
          }
        })
        .catch((reason: unknown) => {
          if (active) {
            setPreview(null);
            setPreviewError(reason instanceof Error ? reason.message : "Could not preview payload");
          }
        });
    }, 280);
    return () => {
      active = false;
      window.clearTimeout(timer);
    };
  }, [view, parsedPayload]);

  const selectView = (nextView: ConsoleView) => {
    setView(nextView);
    setMobileNavOpen(false);
    setSelected(null);
    if (nextView === "mismatches") setFilter("hash_mismatch");
    else if (filter === "hash_mismatch" || filter === "duplicate_blocked") setFilter("all");
  };

  const showToast = (message: string) => {
    setToast(message);
  };

  const copyValue = async (value: string, label: string) => {
    try {
      await navigator.clipboard.writeText(value);
      showToast(`${label} copied`);
    } catch {
      showToast(`Could not copy ${label.toLowerCase()}`);
    }
  };

  const toggleRedis = async () => {
    const offline = !overview.redis.simulated_outage;
    try {
      await setRedisOffline(offline);
      setToast(offline ? "Redis lock simulation enabled; workers use PostgreSQL fallback" : "Redis lock simulation disabled");
      await refresh(true);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Redis simulation could not be toggled");
    }
  };

  const updatePayload = (payload: WorkbenchPayload) => setPayloadText(jsonIndent(payload));

  const generateIDs = () => {
    const payload = parsedPayload ?? defaultPayload();
    updatePayload({ ...payload, event_id: newID("evt"), payment_id: newID("pay") });
    setToast("Generated fresh event and payment IDs");
  };

  const runWorkbench = async (requestedMode: WorkbenchMode) => {
    if (!parsedPayload) {
      setPreviewError("Fix the JSON payload before sending");
      return;
    }
    if (requestedMode === "tamper" && !lastValidPayload) {
      setPreviewError("Send a valid webhook first so tampering can reuse its event ID");
      return;
    }
    const mode: WorkbenchMode = corruptSignature && requestedMode !== "tamper" ? "bad_hmac" : requestedMode;
    const payload = mode === "tamper" && lastValidPayload
      ? { ...lastValidPayload, amount_paise: 999900 }
      : parsedPayload;
    setRunning(mode);
    setPreviewError("");
    try {
      const result = await fireWorkbench(mode, payload, mode === "burst" ? 50 : 1);
      setWorkbenchResult(result);
      setWorkbenchHistory((previous) => [result, ...previous].slice(0, 20));
      if (mode === "single" || mode === "burst") setLastValidPayload(payload);
      setToast(`${result.accepted}/${result.requests} accepted · event ${result.event_id}`);
      void refresh(true);
    } catch (reason) {
      setPreviewError(reason instanceof Error ? reason.message : "Webhook execution failed");
    } finally {
      setRunning(null);
    }
  };

  const redisWarning = overview.redis.circuit_open || overview.redis.simulated_outage;
  const activeLabel = selected ? "Event Inspector" : navGroups.flatMap((group) => group.links).find((link) => link.id === view)?.label ?? "Event Stream";

  return (
    <div className="console-shell">
      <header className="utility-bar">
        <button className="mobile-menu icon-button" type="button" aria-label="Toggle navigation" onClick={() => setMobileNavOpen((open) => !open)}>
          <Menu size={15} />
        </button>
        <div className="breadcrumbs">
          <span className="crumb-project">idempotency-prod</span>
          <ChevronDown size={11} className="crumb-chevron" />
          <span className="crumb-topic">payment-webhooks</span>
          <span className="crumb-slash">/</span>
          <span className="crumb-view">{activeLabel}</span>
        </div>
        <label className="command-search">
          <Search size={14} />
          <input
            ref={searchRef}
            value={query}
            onChange={(event) => setQuery(event.target.value)}
            placeholder="Filter event, payment, order, or hash..."
            aria-label="Filter by event, payment, order, or hash"
          />
          <kbd>/</kbd>
        </label>
        <div className="infra-status">
          <HealthPill label="KAFKA" value={overview.kafka.status} latency={overview.kafka.latency_ms} />
          <button type="button" className={`health-pill redis-health ${redisWarning ? "status-bad" : "status-good"}`} onClick={toggleRedis} title="Toggle simulated Redis outage">
            {redisWarning ? <WifiOff size={12} /> : <Wifi size={12} />}
            <span className="health-label">REDIS LOCK:</span>
            <strong>{redisWarning ? "CIRCUIT OPEN" : "HEALTHY"}</strong>
            <small>{redisWarning ? "DB FALLBACK" : `${overview.redis.latency_ms.toFixed(1)}ms`}</small>
          </button>
          <HealthPill label="POSTGRES" value={overview.postgres.status} />
        </div>
        <div className="utility-actions">
          <label className="refresh-switch" title="Refresh console every 2 seconds">
            <input type="checkbox" checked={autoRefresh} onChange={(event) => setAutoRefresh(event.target.checked)} />
            <span className="switch-track"><span /></span>
            <span>2s</span>
          </label>
          <button type="button" className="icon-button" aria-label="Refresh data" onClick={() => void refresh()} disabled={refreshing}>
            <RefreshCw size={14} className={refreshing ? "spin" : ""} />
          </button>
        </div>
      </header>

      <div className={`console-body ${selected ? "has-inspector" : ""} ${mobileNavOpen ? "nav-open" : ""}`}>
        <Sidebar
          active={view}
          groups={navGroups}
          workers={overview.worker_replicas}
          goRuntime={overview.go_runtime}
          prometheusURL={overview.prometheus_url}
          onSelect={selectView}
        />
        {mobileNavOpen && <button className="nav-backdrop" aria-label="Close navigation" onClick={() => setMobileNavOpen(false)} />}
        <main className="workspace">
          <div className="workspace-scroll">
            {error && <div className="inline-error"><AlertTriangle size={13} /><span>{error}</span><button type="button" onClick={() => setError("")}><X size={13} /></button></div>}
            {view === "events" && (
              <EventStream
                overview={overview}
                events={events}
                selectedID={selected?.event_id ?? ""}
                filter={filter}
                onFilter={setFilter}
                onOpen={setSelected}
                onCopy={copyValue}
                onSend={() => { selectView("workbench"); void runWorkbench("single"); }}
                onBurst={() => { selectView("workbench"); void runWorkbench("burst"); }}
              />
            )}
            {view === "orders" && <OrdersView orders={orders} events={events} onOpen={setSelected} onCopy={copyValue} />}
            {view === "outbox" && <OutboxView outbox={outbox} events={events} onOpen={setSelected} />}
            {view === "locks" && <LocksView snapshot={locks} onCopy={copyValue} />}
            {view === "mismatches" && <MismatchView overview={overview} events={events} traces={workbenchHistory} onOpen={setSelected} />}
            {view === "workbench" && (
              <WorkbenchView
                payloadText={payloadText}
                parsedPayload={parsedPayload}
                preview={preview}
                previewError={previewError}
                corruptSignature={corruptSignature}
                result={workbenchResult}
                history={workbenchHistory}
                running={running}
                orders={orders}
                events={events}
                lastValidPayload={lastValidPayload}
                onPayloadChange={setPayloadText}
                onGenerateIDs={generateIDs}
                onCorruptChange={setCorruptSignature}
                onRun={runWorkbench}
                onToggleRedis={toggleRedis}
                redisOffline={overview.redis.simulated_outage}
              />
            )}
          </div>
          <div className="workspace-footer">
            <span>{lastUpdated ? `Last sync ${lastUpdated.toISOString().slice(11, 19)} UTC` : "Connecting to telemetry"}</span>
            <span>At-least-once delivery <i /> exactly-once database effects</span>
          </div>
        </main>
        {selected && (
          <EventInspector
            event={selected}
            onClose={() => setSelected(null)}
            onCopy={copyValue}
          />
        )}
      </div>
      {toast && <div className="toast"><CheckCircle2 size={14} />{toast}<button type="button" onClick={() => setToast("")}><X size={13} /></button></div>}
    </div>
  );
}

function Sidebar({
  active,
  groups,
  workers,
  goRuntime,
  prometheusURL,
  onSelect,
}: {
  active: ConsoleView;
  groups: typeof navGroups;
  workers: number;
  goRuntime: string;
  prometheusURL: string;
  onSelect: (view: ConsoleView) => void;
}) {
  return (
    <aside className="sidebar">
      <div className="sidebar-project">
        <div className="project-mark"><Fingerprint size={17} /></div>
        <div><strong>Event Gateway</strong><span>PRODUCTION · US-EAST</span></div>
        <ChevronDown size={13} className="sidebar-project-chevron" />
      </div>
      <nav className="sidebar-nav" aria-label="Console navigation">
        {groups.map((group) => (
          <section className="nav-group" key={group.label}>
            <h2>{group.label}</h2>
            {group.links.map(({ id, label, icon: Icon }) => (
              <button
                key={id}
                type="button"
                className={`nav-link ${active === id ? "active" : ""}`}
                onClick={() => onSelect(id)}
              >
                <Icon size={15} strokeWidth={1.7} />
                <span>{label}</span>
                {id === "events" && <span className="nav-live-dot" />}
                {id === "locks" && <span className="nav-count">{workers || "—"}</span>}
              </button>
            ))}
          </section>
        ))}
      </nav>
      <div className="sidebar-bottom">
        <div className="worker-count"><span className="worker-dot" /><span>Worker pool</span><strong>{workers || "0"} active</strong></div>
        <div className="runtime-line"><span>Go runtime</span><code>{goRuntime}</code></div>
        <a className="metrics-link" href={prometheusURL} target="_blank" rel="noreferrer">
          <Activity size={13} /><span>Prometheus metrics</span><ExternalLink size={11} />
        </a>
        <div className="sidebar-version"><span>API v1</span><span>build local</span></div>
      </div>
    </aside>
  );
}

function HealthPill({ label, value, latency }: { label: string; value: string; latency?: number }) {
  const healthy = ["CONNECTED", "ACID_READY", "HEALTHY"].includes(value);
  return (
    <div className={`health-pill ${healthy ? "status-good" : "status-bad"}`} title={`${label}: ${value}`}>
      <span className="health-dot" />
      <span className="health-label">{label}:</span>
      <strong>{value === "ACID_READY" ? "ACID READY" : value}</strong>
      {latency !== undefined && healthy && <small>{latency.toFixed(1)}ms</small>}
    </div>
  );
}

function ViewTitle({
  eyebrow,
  title,
  description,
  children,
}: {
  eyebrow: string;
  title: string;
  description: string;
  children?: React.ReactNode;
}) {
  return (
    <div className="view-title">
      <div>
        <div className="eyebrow">{eyebrow}</div>
        <h1>{title}</h1>
        <p>{description}</p>
      </div>
      {children && <div className="view-title-actions">{children}</div>}
    </div>
  );
}

function EventStream({
  overview,
  events,
  selectedID,
  filter,
  onFilter,
  onOpen,
  onCopy,
  onSend,
  onBurst,
}: {
  overview: ConsoleOverview;
  events: ConsoleEvent[];
  selectedID: string;
  filter: EventFilter;
  onFilter: (filter: EventFilter) => void;
  onOpen: (event: ConsoleEvent) => void;
  onCopy: (value: string, label: string) => void;
  onSend: () => void;
  onBurst: () => void;
}) {
  return (
    <>
      <ViewTitle eyebrow="Observability / Payment webhooks" title="Event Stream" description="Webhook intake, idempotency decisions, and database outcomes." >
        <span className="compact-meta"><Timer size={12} />{overview.metrics.webhooks_per_second.toFixed(2)} req/s</span>
      </ViewTitle>
      <TelemetryStrip metrics={overview.metrics} />
      <div className="event-toolbar">
        <div className="segmented-status" role="tablist" aria-label="Filter events by status">
          {statusTabs.map((tab) => (
            <button type="button" role="tab" aria-selected={filter === tab.id} className={filter === tab.id ? "selected" : ""} key={tab.id} onClick={() => onFilter(tab.id)}>
              {tab.label}
              {tab.id === "duplicate_blocked" && <span>{formatNumber(overview.metrics.idempotency_duplicates_blocked_total)}</span>}
            </button>
          ))}
        </div>
        <div className="toolbar-actions">
          <button type="button" className="button button-secondary" onClick={onSend}><Plus size={13} />Send Test Webhook</button>
          <button type="button" className="button button-primary" onClick={onBurst}><Bolt size={13} />Fire 50x Duplicate Burst</button>
        </div>
      </div>
      <div className="table-caption">
        <span><ListFilter size={12} />Latest {events.length} persisted event records</span>
        <span>Search filters event ID, payment ID, order ID, and payload hash</span>
      </div>
      <div className="data-table-wrap event-table-wrap">
        <table className="data-table event-table">
          <thead>
            <tr>
              <th className="status-col">STATUS</th>
              <th>EVENT ID</th>
              <th>PAYMENT ID</th>
              <th className="amount-col">AMOUNT</th>
              <th>FENCING TOKEN</th>
              <th>LOCK LAYER</th>
              <th>PAYLOAD HASH</th>
              <th>TIMESTAMP</th>
            </tr>
          </thead>
          <tbody>
            {events.map((event) => (
              <tr key={event.event_id} className={selectedID === event.event_id ? "row-selected" : ""} onClick={() => onOpen(event)} tabIndex={0} onKeyDown={(key) => { if (key.key === "Enter") onOpen(event); }}>
                <td><StatusBadge value={event.status} /></td>
                <td><button className="id-copy mono" type="button" onClick={(click) => { click.stopPropagation(); void onCopy(event.event_id, "Event ID"); }}>{compact(event.event_id)}<Copy size={11} /></button></td>
                <td className="mono">{compact(event.payment_id)}</td>
                <td className="amount mono">{formatMoney(event.amount_paise, event.currency || "INR")}</td>
                <td className="mono token-cell">#{event.fencing_token}</td>
                <td><span className={`layer-label ${event.lock_layer === "REDIS_NX" ? "layer-redis" : "layer-postgres"}`}>{event.lock_layer}</span></td>
                <td className="mono hash-cell">{compact(event.payload_hash, 9, 6)}</td>
                <td className="time-cell"><time title={formatTimestamp(event.created_at)}>{new Date(event.created_at).toISOString().slice(11, 19)}Z</time><small>{relativeTime(event.created_at)}</small></td>
              </tr>
            ))}
          </tbody>
        </table>
        {events.length === 0 && <EmptyState icon={Radio} title="No persisted events match this view" detail={filter === "duplicate_blocked" || filter === "hash_mismatch" ? "Duplicate drops and payload mismatches are counted in Prometheus but are not stored as processed_events rows." : "Try clearing the filter or send a test webhook."} />}
      </div>
      <div className="table-bottom"><span>Showing latest {events.length} of at most 100 records</span><span>Rows are sourced from PostgreSQL · refresh 2s</span></div>
    </>
  );
}

function TelemetryStrip({ metrics }: { metrics: ConsoleOverview["metrics"] }) {
  const cells = [
    { label: "INGESTED WEBHOOKS", value: formatNumber(metrics.webhooks_received_total), sub: `${metrics.webhooks_per_second.toFixed(2)} req/s`, icon: ArrowDown, tone: "plain" },
    { label: "DUPLICATES BLOCKED", value: formatNumber(metrics.idempotency_duplicates_blocked_total), sub: `${metrics.deduplication_efficiency.toFixed(1)}% dedup efficiency`, icon: ShieldCheck, tone: "amber" },
    { label: "HASH / HMAC REJECTED", value: formatNumber(metrics.idempotency_payload_mismatch_total), sub: "Fingerprint conflicts", icon: Fingerprint, tone: "rose" },
    { label: "DB FALLBACK EXECUTIONS", value: formatNumber(metrics.redis_fallback_executions_total), sub: "Postgres ACID path", icon: Database, tone: "sky" },
  ];
  return (
    <div className="telemetry-strip">
      {cells.map(({ label, value, sub, icon: Icon, tone }) => (
        <div className="telemetry-cell" key={label}>
          <div className="telemetry-label"><span>{label}</span><Icon size={13} /></div>
          <div className="telemetry-values"><strong className={tone}>{value}</strong><span>{sub}</span></div>
        </div>
      ))}
    </div>
  );
}

function StatusBadge({ value }: { value: string }) {
  return <span className={`status-badge ${badgeStatus(value)}`}><span />{value.replaceAll("_", " ")}</span>;
}

function EmptyState({ icon: Icon, title, detail }: { icon: typeof Activity; title: string; detail: string }) {
  return (
    <div className="empty-state">
      <Icon size={20} />
      <strong>{title}</strong>
      <span>{detail}</span>
    </div>
  );
}

function OrdersView({
  orders,
  events,
  onOpen,
  onCopy,
}: {
  orders: Order[];
  events: ConsoleEvent[];
  onOpen: (event: ConsoleEvent) => void;
  onCopy: (value: string, label: string) => void;
}) {
  return (
    <>
      <ViewTitle eyebrow="Observability / PostgreSQL" title="Orders Ledger" description="Committed payment effects with fencing-token audit trail." >
        <span className="table-count"><Database size={12} />{orders.length} rows</span>
      </ViewTitle>
      <div className="table-toolbar"><span>orders · latest 100</span><span>UNIQUE(payment_id) · ordered by created_at DESC</span></div>
      <div className="data-table-wrap full-table-wrap">
        <table className="data-table">
          <thead><tr><th>ORDER ID</th><th>PAYMENT ID</th><th className="amount-col">AMOUNT</th><th>CURRENCY</th><th>STATUS</th><th>LAST FENCING TOKEN</th><th>CREATED AT</th></tr></thead>
          <tbody>
            {orders.map((order) => {
              const event = events.find((candidate) => candidate.payment_id === order.payment_id);
              return (
                <tr key={order.order_id} onClick={() => event && onOpen(event)} className={event ? "clickable-row" : ""}>
                  <td><button className="id-copy mono" type="button" onClick={(click) => { click.stopPropagation(); void onCopy(order.order_id, "Order ID"); }}>{compact(order.order_id)}<Copy size={11} /></button></td>
                  <td className="mono">{order.payment_id}</td>
                  <td className="amount mono">{formatMoney(order.amount_paise, order.currency)}</td>
                  <td className="mono">{order.currency}</td>
                  <td><StatusBadge value={order.status} /></td>
                  <td className="mono token-cell">#{order.last_fencing_token}</td>
                  <td className="time-cell"><time title={formatTimestamp(order.created_at)}>{formatTimestamp(order.created_at)}</time></td>
                </tr>
              );
            })}
          </tbody>
        </table>
        {orders.length === 0 && <EmptyState icon={Database} title="No orders yet" detail="Orders appear after a webhook has completed its PostgreSQL transaction." />}
      </div>
    </>
  );
}

function OutboxView({
  outbox,
  events,
  onOpen,
}: {
  outbox: OutboxEvent[];
  events: ConsoleEvent[];
  onOpen: (event: ConsoleEvent) => void;
}) {
  return (
    <>
      <ViewTitle eyebrow="Observability / Transactional messaging" title="Transactional Outbox" description="Downstream events written atomically with order changes." >
        <span className="table-count"><Boxes size={12} />{outbox.filter((event) => !event.published).length} pending</span>
      </ViewTitle>
      <div className="table-toolbar"><span>outbox_events · latest 100</span><span>Transactional insert · publisher status</span></div>
      <div className="data-table-wrap full-table-wrap">
        <table className="data-table">
          <thead><tr><th>OUTBOX ID</th><th>AGGREGATE ID</th><th>EVENT TYPE</th><th>PUBLISH STATUS</th><th>PAYLOAD</th><th>CREATED AT</th></tr></thead>
          <tbody>
            {outbox.map((item) => {
              const event = events.find((candidate) => candidate.payment_id === item.aggregate_id);
              return (
                <tr key={item.id} className={event ? "clickable-row" : ""} onClick={() => event && onOpen(event)}>
                  <td className="mono">{compact(item.id)}</td><td className="mono">{item.aggregate_id}</td><td><span className="event-type">{item.event_type}</span></td>
                  <td><StatusBadge value={item.published ? "PUBLISHED" : "QUEUED"} /></td>
                  <td className="payload-cell mono">{JSON.stringify(item.payload)}</td>
                  <td className="time-cell"><time title={formatTimestamp(item.created_at)}>{formatTimestamp(item.created_at)}</time></td>
                </tr>
              );
            })}
          </tbody>
        </table>
        {outbox.length === 0 && <EmptyState icon={Boxes} title="Outbox is empty" detail="Committed downstream events will appear here." />}
      </div>
    </>
  );
}

function LocksView({ snapshot, onCopy }: { snapshot: RedisLocksSnapshot; onCopy: (value: string, label: string) => void }) {
  return (
    <>
      <ViewTitle eyebrow="Infrastructure / Redis" title="Redis Lock Inspector" description="Active idempotency leases, TTLs, and the monotonic fencing counter." >
        <span className="fence-counter"><LockKeyhole size={12} />idem:fencing_token <strong>#{snapshot.fencing_token}</strong></span>
      </ViewTitle>
      <div className="lock-summary-row">
        <div><span>REDIS MODE</span><StatusBadge value={snapshot.circuit_open ? "CIRCUIT_OPEN" : snapshot.available ? "HEALTHY" : "UNAVAILABLE"} /></div>
        <div><span>SIMULATED OUTAGE</span><StatusBadge value={snapshot.simulated_outage ? "ENABLED" : "DISABLED"} /></div>
        <div><span>ACTIVE LEASES</span><strong className="mono">{snapshot.locks.length}</strong></div>
        <div><span>SCAN LIMIT</span><strong className="mono">100 keys</strong></div>
      </div>
      <div className="table-toolbar"><span>idem:event:* · active Redis keys</span><span>TTL sampled during last refresh</span></div>
      <div className="data-table-wrap full-table-wrap">
        <table className="data-table">
          <thead><tr><th>EVENT ID</th><th>STATE</th><th>PAYLOAD HASH</th><th>FENCING TOKEN</th><th>LEASE TTL</th></tr></thead>
          <tbody>
            {snapshot.locks.map((lock) => (
              <tr key={lock.event_id}>
                <td><button className="id-copy mono" type="button" onClick={() => void onCopy(lock.event_id, "Event ID")}>{lock.event_id}<Copy size={11} /></button></td>
                <td><StatusBadge value={lock.status} /></td>
                <td className="mono hash-cell">{compact(lock.payload_hash, 15, 7)}</td>
                <td className="mono token-cell">#{lock.fencing_token}</td>
                <td className="mono">{lock.ttl_ms > 0 ? `${(lock.ttl_ms / 1000).toFixed(1)}s` : "expired"}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {snapshot.locks.length === 0 && <EmptyState icon={LockKeyhole} title={snapshot.circuit_open ? "Redis circuit is open" : "No active lock keys"} detail={snapshot.circuit_open ? "Lock scans are intentionally skipped while processing falls back to PostgreSQL." : "Completed event locks expire after their configured retention window."} />}
      </div>
    </>
  );
}

function MismatchView({
  overview,
  events,
  traces,
  onOpen,
}: {
  overview: ConsoleOverview;
  events: ConsoleEvent[];
  traces: WorkbenchResult[];
  onOpen: (event: ConsoleEvent) => void;
}) {
  const suspiciousTraces = traces.filter((trace) => trace.mode === "tamper" || trace.mode === "bad_hmac" || trace.rejected > 0);
  return (
    <>
      <ViewTitle eyebrow="Infrastructure / Security" title="Dead-letter / Mismatches" description="Payload drift counters and rejected webhook workbench runs." />
      <div className="security-summary">
        <div><span>HASH MISMATCH COUNTER</span><strong className="rose">{formatNumber(overview.metrics.idempotency_payload_mismatch_total)}</strong><small>Worker rejects after asynchronous delivery</small></div>
        <div><span>HMAC REJECTIONS</span><strong className="amber">{suspiciousTraces.filter((trace) => trace.mode === "bad_hmac").length}</strong><small>Workbench trace history in this browser</small></div>
        <div><span>DATABASE STATUS</span><StatusBadge value={overview.postgres.status} /><small>Rejected events do not create orders</small></div>
      </div>
      <div className="table-toolbar"><span>Recent persisted records with failure statuses</span><span>Mismatch identities are not persisted by the current worker</span></div>
      <div className="data-table-wrap mismatch-table-wrap">
        <table className="data-table">
          <thead><tr><th>STATUS</th><th>EVENT ID</th><th>PAYMENT ID</th><th>PAYLOAD HASH</th><th>CREATED AT</th></tr></thead>
          <tbody>
            {events.filter((event) => ["FAILED", "MISMATCH"].includes(event.status.toUpperCase())).map((event) => (
              <tr key={event.event_id} className="clickable-row" onClick={() => onOpen(event)}>
                <td><StatusBadge value={event.status} /></td><td className="mono">{event.event_id}</td><td className="mono">{event.payment_id}</td><td className="mono hash-cell">{event.payload_hash}</td><td className="mono">{formatTimestamp(event.created_at)}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {events.filter((event) => ["FAILED", "MISMATCH"].includes(event.status.toUpperCase())).length === 0 && (
          <EmptyState icon={ShieldCheck} title="No persisted dead-letter records" detail={`${suspiciousTraces.length} rejected workbench run(s) are retained in this browser. Payload mismatch totals are available in the telemetry strip.`} />
        )}
      </div>
      <div className="trace-list">
        <div className="section-heading"><span>Local execution audit</span><small>Most recent 20 workbench actions</small></div>
        {suspiciousTraces.length === 0 ? <div className="muted-empty">No rejected or tampered requests in the local workbench history.</div> : suspiciousTraces.map((trace, index) => (
          <div className="trace-item" key={`${trace.event_id}-${index}`}>
            <StatusBadge value={trace.mode === "bad_hmac" ? "REJECTED" : "HASH_MISMATCH"} />
            <code>{trace.event_id}</code>
            <span>{trace.status_counts["401"] ? "Invalid HMAC rejected at ingress" : "Payload drift queued for worker fingerprint check"}</span>
            <time>{trace.latency_ms.toFixed(1)} ms</time>
          </div>
        ))}
      </div>
    </>
  );
}

function WorkbenchView({
  payloadText,
  parsedPayload,
  preview,
  previewError,
  corruptSignature,
  result,
  history,
  running,
  orders,
  events,
  lastValidPayload,
  onPayloadChange,
  onGenerateIDs,
  onCorruptChange,
  onRun,
  onToggleRedis,
  redisOffline,
}: {
  payloadText: string;
  parsedPayload: WorkbenchPayload | null;
  preview: WorkbenchPreview | null;
  previewError: string;
  corruptSignature: boolean;
  result: WorkbenchResult | null;
  history: WorkbenchResult[];
  running: WorkbenchMode | null;
  orders: Order[];
  events: ConsoleEvent[];
  lastValidPayload: WorkbenchPayload | null;
  onPayloadChange: (value: string) => void;
  onGenerateIDs: () => void;
  onCorruptChange: (value: boolean) => void;
  onRun: (mode: WorkbenchMode) => void;
  onToggleRedis: () => void;
  redisOffline: boolean;
}) {
  const lines = Math.max(1, payloadText.split("\n").length);
  const event = result ? events.find((entry) => entry.event_id === result.event_id) : undefined;
  const orderCount = result ? orders.filter((order) => order.payment_id === result.payment_id).length : 0;
  const statusRows = result ? Object.entries(result.status_counts) : [];
  return (
    <>
      <ViewTitle eyebrow="Testing / Webhook delivery" title="Webhook Workbench" description="Compose signed requests, run duplicate races, and inspect live outcomes." >
        <span className="endpoint-badge"><span className="method-post">POST</span>/webhooks/payment</span>
      </ViewTitle>
      <div className="workbench-grid">
        <section className="workbench-pane request-pane">
          <div className="pane-heading"><div><Braces size={14} /><strong>Request & chaos builder</strong></div><span>JSON · HMAC-SHA256</span></div>
          <div className="payload-toolbar"><span>PAYLOAD BODY</span><button type="button" className="text-button" onClick={onGenerateIDs}><RefreshCw size={11} />Generate new IDs</button></div>
          <div className="json-editor">
            <div className="line-numbers">{Array.from({ length: lines }, (_, index) => <span key={index}>{index + 1}</span>)}</div>
            <textarea spellCheck={false} aria-label="Webhook JSON payload" value={payloadText} onChange={(event) => onPayloadChange(event.target.value)} />
          </div>
          <div className="signature-panel">
            <div className="signature-title"><span>HMAC SIGNATURE PREVIEW</span><span className="signature-server"><ShieldCheck size={11} />Generated server-side</span></div>
            <code>{preview?.signature ?? (previewError ? "Preview unavailable" : "Computing signature...")}</code>
            <label className="check-label"><input type="checkbox" checked={corruptSignature} onChange={(event) => onCorruptChange(event.target.checked)} /><span>Corrupt signature for negative test</span></label>
            {previewError && <div className="field-error">{previewError}</div>}
            {!parsedPayload && <div className="field-error">JSON syntax is invalid.</div>}
          </div>
          <div className="mode-heading"><span>EXECUTION MODES</span><span>Concurrency gate · 1 ms</span></div>
          <div className="mode-grid">
            <button type="button" className="mode-button" disabled={!parsedPayload || running !== null} onClick={() => onRun("single")}>
              {running === "single" || running === "bad_hmac" ? <LoaderCircle className="spin" size={14} /> : <Send size={14} />}
              <span><strong>Send single request</strong><small>1x · signed · 202 expected</small></span><kbd>1×</kbd>
            </button>
            <button type="button" className="mode-button" disabled={!parsedPayload || running !== null} onClick={() => onRun("burst")}>
              {running === "burst" ? <LoaderCircle className="spin" size={14} /> : <Bolt size={14} />}
              <span><strong>Concurrent race burst</strong><small>50x identical requests</small></span><kbd>50×</kbd>
            </button>
            <button type="button" className="mode-button" disabled={!lastValidPayload || running !== null} onClick={() => onRun("tamper")}>
              {running === "tamper" ? <LoaderCircle className="spin" size={14} /> : <Fingerprint size={14} />}
              <span><strong>Simulate payload tampering</strong><small>Reuse event · set amount to ₹9,999</small></span><kbd>HASH</kbd>
            </button>
            <button type="button" className="mode-button" disabled={running !== null} onClick={onToggleRedis}>
              {redisOffline ? <WifiOff size={14} /> : <Wifi size={14} />}
              <span><strong>{redisOffline ? "Restore Redis lock path" : "Toggle Redis circuit breaker"}</strong><small>{redisOffline ? "Resume Redis NX locking" : "Simulate outage · use PostgreSQL"}</small></span><kbd>CHAOS</kbd>
            </button>
          </div>
          <div className="payload-note"><CircleHelp size={12} />Amounts use paise. HMAC secrets stay on the API server.</div>
        </section>

        <section className="workbench-pane trace-pane">
          <div className="pane-heading"><div><Activity size={14} /><strong>Live execution trace</strong></div><span>{result ? `${result.latency_ms.toFixed(1)} ms` : "AWAITING REQUEST"}</span></div>
          {!result ? (
            <div className="trace-placeholder">
              <Terminal size={20} />
              <strong>Execution trace</strong>
              <span>Run a request to inspect HTTP results, Kafka routing, idempotency layer, and database effects.</span>
            </div>
          ) : (
            <>
              <div className="result-banner">
                <div><span>EVENT</span><code>{compact(result.event_id, 18, 8)}</code></div>
                <StatusBadge value={result.accepted > 0 ? "ACCEPTED" : "REJECTED"} />
              </div>
              <div className="trace-stats">
                <TraceStat label="HTTP RESPONSES" value={`${result.accepted}/${result.requests}`} detail={result.status_counts["202"] ? `202 Accepted × ${result.status_counts["202"]}` : "No 202 responses"} tone={result.accepted ? "good" : "bad"} />
                <TraceStat label="ORDER ROWS" value={String(orderCount)} detail={orderCount === 1 ? "Unique payment committed" : "Polling PostgreSQL ledger"} tone={orderCount === 1 ? "good" : "neutral"} />
                <TraceStat label="LOCK LAYER" value={result.lock_layer} detail={result.lock_layer === "REDIS_NX" ? `Fence #${event?.fencing_token ?? overviewLockToken(events, result.event_id)}` : "Unique constraint fallback"} tone={result.lock_layer === "REDIS_NX" ? "info" : "warn"} />
                <TraceStat label="KAFKA KEY" value={compact(result.kafka_partition_key, 18, 7)} detail="Partition assigned by broker" tone="neutral" />
              </div>
              <div className="trace-detail-list">
                <TraceLine icon={CheckCircle2} label="Webhook ingress" value={statusRows.map(([status, count]) => `${status}: ${count}`).join(" · ")} tone={result.rejected ? "warn" : "good"} />
                <TraceLine icon={GitBranch} label="Kafka routing" value={`payment-webhooks · key ${compact(result.kafka_partition_key, 13, 6)}`} />
                <TraceLine icon={LockKeyhole} label="Idempotency" value={result.lock_layer === "REDIS_NX" ? "Redis SET NX + fencing token" : "PostgreSQL unique constraints"} />
                <TraceLine icon={Database} label="Worker identity" value="Not persisted by the current worker schema" />
                <TraceLine icon={Clock3} label="HTTP completion" value={`${result.latency_ms.toFixed(1)} ms · ${result.transport_errors} transport errors`} />
              </div>
              <div className="trace-json">
                <div><span>CANONICAL FINGERPRINT INPUT</span><button type="button" className="text-button" onClick={() => navigator.clipboard.writeText(result.canonical_json)}><Copy size={11} />Copy</button></div>
                <pre>{result.canonical_json}</pre>
              </div>
            </>
          )}
          <div className="execution-history">
            <div className="section-heading"><span>Recent runs</span><small>{history.length} in this session</small></div>
            <div className="history-rows">
              {history.length === 0 ? <span className="muted-empty">No executions yet.</span> : history.slice(0, 5).map((item, index) => (
                <div className="history-row" key={`${item.event_id}-${index}`}>
                  <StatusBadge value={item.mode === "bad_hmac" ? "REJECTED" : item.mode.toUpperCase()} />
                  <code>{compact(item.event_id, 16, 6)}</code><span>{item.accepted}/{item.requests} accepted</span><time>{item.latency_ms.toFixed(1)}ms</time>
                </div>
              ))}
            </div>
          </div>
        </section>
      </div>
      {preview && parsedPayload && <div className="preview-meta mono">X-Webhook-Signature: {preview.signature}</div>}
    </>
  );
}

function overviewLockToken(events: ConsoleEvent[], eventID: string) {
  return events.find((event) => event.event_id === eventID)?.fencing_token ?? 0;
}

function TraceStat({ label, value, detail, tone }: { label: string; value: string; detail: string; tone: string }) {
  return <div className="trace-stat"><span>{label}</span><strong className={tone}>{value}</strong><small>{detail}</small></div>;
}

function TraceLine({
  icon: Icon,
  label,
  value,
  tone = "",
}: {
  icon: typeof Activity;
  label: string;
  value: string;
  tone?: string;
}) {
  return <div className="trace-line"><Icon size={13} className={tone} /><span>{label}</span><strong>{value}</strong></div>;
}

function EventInspector({
  event,
  onClose,
  onCopy,
}: {
  event: ConsoleEvent;
  onClose: () => void;
  onCopy: (value: string, label: string) => void;
}) {
  const [tab, setTab] = useState<"payload" | "fingerprint" | "headers">("payload");
  const steps = [
    { label: "Webhook received & HMAC verified", detail: "Signature is verified at ingress; raw signature is not stored.", done: true },
    { label: "Published to Kafka", detail: "Topic payment-webhooks · key payment_id · partition/offset not exposed.", done: true },
    { label: "Idempotency decision", detail: `${event.lock_layer} · fencing token #${event.fencing_token}`, done: true },
    { label: "ACID commit & outbox queued", detail: `Order ${event.order_id || "not linked"} · ${event.order_id ? "transaction committed" : "no order row"}`, done: Boolean(event.order_id) },
  ];
  const tabs = [
    { id: "payload" as const, label: "Raw payload" },
    { id: "fingerprint" as const, label: "Fingerprint" },
    { id: "headers" as const, label: "Headers" },
  ];
  return (
    <aside className="inspector">
      <div className="inspector-head">
        <div><span className="eyebrow">EVENT INSPECTOR</span><div className="inspector-id mono">{event.event_id}</div></div>
        <div className="inspector-actions">
          <button type="button" className="icon-button" aria-label="Copy event ID" onClick={() => void onCopy(event.event_id, "Event ID")}><Copy size={13} /></button>
          <button type="button" className="icon-button" aria-label="Close event inspector" onClick={onClose}><X size={15} /></button>
        </div>
      </div>
      <div className="inspector-status"><StatusBadge value={event.status} /><span className="mono">Created {formatTimestamp(event.created_at)}</span></div>
      <div className="inspector-scroll">
        <section className="inspector-section">
          <div className="section-heading"><span>Execution lifecycle</span><small>Observed from persistent ledger</small></div>
          <div className="timeline">
            {steps.map((step, index) => (
              <div className={`timeline-step ${step.done ? "done" : ""}`} key={step.label}>
                <span className="timeline-mark">{step.done ? <Check size={10} /> : index + 1}</span>
                <div><strong>{step.label}</strong><small>{step.detail}</small></div>
              </div>
            ))}
          </div>
        </section>
        <section className="inspector-section details-grid">
          <InspectorField label="PAYMENT ID" value={event.payment_id} mono />
          <InspectorField label="ORDER ID" value={event.order_id || "—"} mono />
          <InspectorField label="AMOUNT" value={formatMoney(event.amount_paise, event.currency || "INR")} />
          <InspectorField label="FENCING TOKEN" value={`#${event.fencing_token}`} mono />
          <InspectorField label="LOCK LAYER" value={event.lock_layer} mono />
          <InspectorField label="PAYLOAD HASH" value={event.payload_hash} mono />
        </section>
        <section className="inspector-section code-section">
          <div className="inspector-tabs" role="tablist">
            {tabs.map((item) => <button key={item.id} role="tab" aria-selected={tab === item.id} type="button" onClick={() => setTab(item.id)}>{item.label}</button>)}
          </div>
          <div className="code-view">
            {tab === "payload" && <pre>{jsonIndent(event.payload)}</pre>}
            {tab === "fingerprint" && <><div className="code-caption">Normalized critical fields hashed with SHA-256</div><pre>{event.canonical_json}</pre><div className="fingerprint-hash"><span>SHA-256</span><code>{event.payload_hash}</code></div></>}
            {tab === "headers" && <div className="header-audit">
              <InspectorField label="SIGNATURE" value="Verified · not retained" mono />
              <InspectorField label="WORKER ID" value="Not persisted" mono />
              <InspectorField label="LATENCY" value="Not persisted" mono />
              <InspectorField label="KAFKA OFFSET" value="Not exposed by writer" mono />
            </div>}
          </div>
        </section>
      </div>
    </aside>
  );
}

function InspectorField({ label, value, mono = false }: { label: string; value: string; mono?: boolean }) {
  return <div className="inspector-field"><span>{label}</span><strong className={mono ? "mono" : ""} title={value}>{value}</strong></div>;
}

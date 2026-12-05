import { DurableObject } from "cloudflare:workers";

const SYMBOLS = [
  "XAUUSD",
  "XAGUSD",
  "BTCUSD",
  "ETHUSD",
  "UKOIL",
  "USOIL",
  "US30",
] as const;

const BIQUOTE_HUB = "wss://biquote.io/hubs/tick";
const SIGNALR_SEPARATOR = "\x1e";

// If a symbol's last tick (by its own timestamp) is older than this,
// the market is considered closed. Same threshold BiQuote docs use.
const MARKET_CLOSED_AFTER_MS = 5 * 60 * 1000;

// The alarm doubles as watchdog, reconnect trigger and market-state sweep.
const SWEEP_INTERVAL_MS = 15 * 1000;

type MarketState = "open" | "closed";

interface Env {
  PRICE_HUB: DurableObjectNamespace<PriceHub>;
  TEST_TOKEN?: string;
}

interface PriceTick {
  type: "tick";
  symbol: string;
  bid: number;
  ask: number;
  mid?: number;
  timestamp: string;
  receivedAt: string;
  source: string;
  marketState?: MarketState;
}

export class PriceHub extends DurableObject<Env> {
  private latestPrices: Record<string, PriceTick> = {};

  private upstreamSocket: WebSocket | null = null;
  private upstreamBuffer = "";
  private handshakeComplete = false;

  private feedStatus = "disconnected";
  private lastTickAt: string | null = null;

  private reconnectAttempt = 0;
  private reconnectScheduled = false;

  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private lastPersistAt = 0;

  private testToken: string | undefined;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);

    this.testToken = env.TEST_TOKEN;

    ctx.blockConcurrencyWhile(async () => {
      this.latestPrices =
        (await ctx.storage.get<Record<string, PriceTick>>(
          "latestPrices",
        )) ?? {};
    });
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);

    this.ensureFeedConnected();

    if ((await this.ctx.storage.getAlarm()) === null) {
      await this.ctx.storage.setAlarm(
        Date.now() + SWEEP_INTERVAL_MS,
      );
    }

    // Secure manual disconnect test
    if (url.pathname === "/admin/test-disconnect") {
      if (request.method !== "POST") {
        return new Response("Method Not Allowed", {
          status: 405,
        });
      }

      const providedToken = request.headers.get("x-test-token");

      if (
        !this.testToken ||
        providedToken !== this.testToken
      ) {
        return new Response("Unauthorized", {
          status: 401,
        });
      }

      if (
        !this.upstreamSocket ||
        this.upstreamSocket.readyState !== WebSocket.OPEN
      ) {
        return Response.json(
          {
            status: "not_connected",
            feed: this.feedStatus,
          },
          { status: 409 },
        );
      }

      this.upstreamSocket.close(
        4000,
        "Manual reconnect test",
      );

      return Response.json({
        status: "disconnect_requested",
        message:
          "BiQuote connection will reconnect automatically",
      });
    }

    // Health endpoint
    if (url.pathname === "/health") {
      // Refresh states so the health output is never stale.
      this.sweepStaleSymbols(false);

      return Response.json({
        status: "ok",
        service: "trustmoney-price-hub",
        provider: "BiQuote",
        feed: this.feedStatus,
        clients: this.ctx.getWebSockets().length,
        symbols: Object.keys(this.latestPrices).length,
        lastTickAt: this.lastTickAt,
        marketStates: Object.fromEntries(
          SYMBOLS.map((s) => [
            s,
            this.latestPrices[s]?.marketState ?? "unknown",
          ]),
        ),
        timestamp: new Date().toISOString(),
      });
    }

    // Downstream WebSocket endpoint
    if (url.pathname === "/ws") {
      if (
        request.headers.get("Upgrade")?.toLowerCase() !==
        "websocket"
      ) {
        return new Response("WebSocket required", {
          status: 426,
        });
      }

      const pair = new WebSocketPair();
      const client = pair[0];
      const server = pair[1];

      // Refresh market states WITHOUT broadcasting, so the new client
      // gets a correct snapshot as its very first message.
      this.sweepStaleSymbols(false);

      this.ctx.acceptWebSocket(server);

      server.send(
        JSON.stringify({
          type: "connected",
          service: "trustmoney-price-hub",
          provider: "BiQuote",
          feed: this.feedStatus,
          prices: this.latestPrices,
          timestamp: new Date().toISOString(),
        }),
      );

      return new Response(null, {
        status: 101,
        webSocket: client,
      });
    }

    return new Response("Not found", { status: 404 });
  }

  private ensureFeedConnected(): void {
    if (
      this.upstreamSocket &&
      (
        this.upstreamSocket.readyState === WebSocket.CONNECTING ||
        this.upstreamSocket.readyState === WebSocket.OPEN
      )
    ) {
      return;
    }

    this.connectToBiQuote();
  }

  private connectToBiQuote(): void {
    this.feedStatus = "connecting";
    this.upstreamBuffer = "";
    this.handshakeComplete = false;

    try {
      const socket = new WebSocket(BIQUOTE_HUB);
      this.upstreamSocket = socket;

      socket.addEventListener("open", () => {
        if (this.upstreamSocket !== socket) return;

        this.feedStatus = "handshaking";

        socket.send(
          JSON.stringify({
            protocol: "json",
            version: 1,
          }) + SIGNALR_SEPARATOR,
        );
      });

      socket.addEventListener("message", (event) => {
        if (this.upstreamSocket !== socket) return;

        this.handleSignalRMessage(event.data);
      });

      socket.addEventListener("error", () => {
        if (this.upstreamSocket !== socket) return;

        this.feedStatus = "error";
      });

      socket.addEventListener("close", () => {
        if (this.upstreamSocket !== socket) return;

        this.upstreamSocket = null;
        this.handshakeComplete = false;
        this.feedStatus = "disconnected";

        this.stopHeartbeat();
        this.scheduleReconnect();
      });
    } catch {
      this.feedStatus = "error";
      this.upstreamSocket = null;
      this.scheduleReconnect();
    }
  }

  private handleSignalRMessage(data: unknown): void {
    let message: string;

    if (typeof data === "string") {
      message = data;
    } else if (data instanceof ArrayBuffer) {
      message = new TextDecoder().decode(data);
    } else {
      return;
    }

    this.upstreamBuffer += message;

    const frames = this.upstreamBuffer.split(
      SIGNALR_SEPARATOR,
    );

    this.upstreamBuffer = frames.pop() ?? "";

    for (const frame of frames) {
      if (!frame.trim()) continue;

      let packet: Record<string, unknown>;

      try {
        packet = JSON.parse(frame);
      } catch {
        continue;
      }

      if (!this.handshakeComplete) {
        if (packet.error) {
          this.feedStatus = "error";
          this.upstreamSocket?.close(
            1011,
            "SignalR handshake failed",
          );
          return;
        }

        this.handshakeComplete = true;
        this.subscribeToSymbols();
        continue;
      }

      if (packet.type === 6) {
        continue;
      }

      if (packet.type === 7) {
        this.upstreamSocket?.close(
          1000,
          "SignalR closed",
        );
        return;
      }

      if (
        packet.type === 1 &&
        packet.target === "ReceiveTick"
      ) {
        const args = packet.arguments;

        if (Array.isArray(args) && args.length > 0) {
          this.handleTick(args[0]);
        }
      }
    }
  }

  private subscribeToSymbols(): void {
    const socket = this.upstreamSocket;

    if (
      !socket ||
      socket.readyState !== WebSocket.OPEN
    ) {
      return;
    }

    socket.send(
      JSON.stringify({
        type: 1,
        target: "Subscribe",
        arguments: [Array.from(SYMBOLS)],
        invocationId: "1",
      }) + SIGNALR_SEPARATOR,
    );

    this.feedStatus = "subscribed";
    this.reconnectAttempt = 0;
    this.reconnectScheduled = false;

    this.startHeartbeat();
  }

  // Decide open/closed from the tick's own (exchange) timestamp.
  // receivedAt is NOT used: on connect the hub replays the last known tick,
  // which would make a closed market look open for a few minutes.
  private computeMarketState(tick: PriceTick): MarketState {
    const ts = Date.parse(tick.timestamp);

    if (!Number.isFinite(ts)) {
      const received = Date.parse(tick.receivedAt);
      return Number.isFinite(received) &&
        Date.now() - received < MARKET_CLOSED_AFTER_MS
        ? "open"
        : "closed";
    }

    return Date.now() - ts < MARKET_CLOSED_AFTER_MS
      ? "open"
      : "closed";
  }

  private handleTick(raw: unknown): void {
    if (!raw || typeof raw !== "object") return;

    const tick = raw as Record<string, unknown>;

    const symbol = tick.symbol;
    const bid = Number(tick.bid);
    const ask = Number(tick.ask);

    if (
      typeof symbol !== "string" ||
      !SYMBOLS.includes(
        symbol as (typeof SYMBOLS)[number],
      ) ||
      !Number.isFinite(bid) ||
      !Number.isFinite(ask) ||
      bid <= 0 ||
      ask < bid
    ) {
      return;
    }

    const receivedAt = new Date().toISOString();

    const price: PriceTick = {
      type: "tick",
      symbol,
      bid,
      ask,
      mid: Number.isFinite(Number(tick.mid))
        ? Number(tick.mid)
        : (bid + ask) / 2,
      timestamp:
        typeof tick.timestamp === "string"
          ? tick.timestamp
          : receivedAt,
      receivedAt,
      source: "BiQuote",
    };

    price.marketState = this.computeMarketState(price);

    const previousState = this.latestPrices[symbol]?.marketState;

    this.latestPrices[symbol] = price;
    this.lastTickAt = receivedAt;
    this.feedStatus = "live";

    // Tick goes out first: the real-time path is never delayed.
    this.broadcast(price);

    if (previousState && previousState !== price.marketState) {
      this.broadcast({
        type: "market_state",
        symbol,
        marketState: price.marketState,
        timestamp: receivedAt,
      });
    }

    this.persistPricesIfDue();
  }

  // Recomputes the market state of every symbol.
  // emit = true  -> broadcast transitions and re-send closed symbols
  //                 (closed markets produce no ticks on their own).
  // emit = false -> only refresh the stored state.
  private sweepStaleSymbols(emit = true): void {
    const sweptAt = new Date().toISOString();

    for (const symbol of SYMBOLS) {
      const tick = this.latestPrices[symbol];
      if (!tick) continue;

      const previousState = tick.marketState;
      const state = this.computeMarketState(tick);

      tick.marketState = state;

      if (!emit) continue;

      if (previousState && previousState !== state) {
        this.broadcast({
          type: "market_state",
          symbol,
          marketState: state,
          timestamp: sweptAt,
        });
      }

      if (state === "closed") {
        // Push the last known price with its closed state on every sweep.
        // `timestamp` stays the original tick time, not now.
        this.broadcast({
          ...tick,
          type: "tick",
          marketState: "closed",
          sweptAt,
        });
      }
    }
  }

  private broadcast(payload: object): void {
    const message = JSON.stringify(payload);

    for (const socket of this.ctx.getWebSockets()) {
      try {
        socket.send(message);
      } catch {
        socket.close(1011, "Broadcast failed");
      }
    }
  }

  private persistPricesIfDue(): void {
    const now = Date.now();

    if (now - this.lastPersistAt < 5000) return;

    this.lastPersistAt = now;

    const snapshot = { ...this.latestPrices };

    void this.ctx.storage
      .put("latestPrices", snapshot)
      .catch(() => {
        this.lastPersistAt = 0;
      });
  }

  private startHeartbeat(): void {
    this.stopHeartbeat();

    this.heartbeatTimer = setInterval(() => {
      const socket = this.upstreamSocket;

      if (socket?.readyState !== WebSocket.OPEN) {
        return;
      }

      try {
        socket.send(
          JSON.stringify({ type: 6 }) +
            SIGNALR_SEPARATOR,
        );
      } catch {
        socket.close(1011, "Heartbeat failed");
      }
    }, 15000);
  }

  private stopHeartbeat(): void {
    if (this.heartbeatTimer !== null) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }

  private scheduleReconnect(): void {
    if (this.reconnectScheduled) return;

    // Capped at the sweep interval so market-state sweeps never stall
    // for long while the upstream feed is down.
    const delay = Math.min(
      5000 * Math.pow(2, this.reconnectAttempt),
      SWEEP_INTERVAL_MS,
    );

    this.reconnectAttempt++;
    this.reconnectScheduled = true;

    void this.ctx.storage.setAlarm(
      Date.now() + delay,
    );
  }

  // Alarm = watchdog + reconnect + market-state sweep.
  // Unlike setInterval, it fires even after the object was evicted.
  async alarm(): Promise<void> {
    this.reconnectScheduled = false;

    this.ensureFeedConnected();

    // Detect closed markets and push their state to clients.
    this.sweepStaleSymbols(true);

    try {
      await this.ctx.storage.put(
        "latestPrices",
        this.latestPrices,
      );
    } catch {
      // Persistence failure must never stop the alarm chain.
    }

    // Do not overwrite a short reconnect alarm.
    if (!this.reconnectScheduled) {
      await this.ctx.storage.setAlarm(
        Date.now() + SWEEP_INTERVAL_MS,
      );
    }
  }

  async webSocketMessage(
    socket: WebSocket,
    message: string | ArrayBuffer,
  ): Promise<void> {
    // Downstream clients are receive-only.
  }

  async webSocketClose(
    socket: WebSocket,
    code: number,
    reason: string,
  ): Promise<void> {
    // Cloudflare handles closed client connections.
  }

  async webSocketError(
    socket: WebSocket,
    error: unknown,
  ): Promise<void> {
    try {
      socket.close(1011, "Client connection error");
    } catch {
      // Already closed.
    }
  }
}

export default {
  async fetch(
    request: Request,
    env: Env,
  ): Promise<Response> {
    const url = new URL(request.url);

    if (
      url.pathname === "/health" ||
      url.pathname === "/ws" ||
      url.pathname === "/admin/test-disconnect"
    ) {
      const id = env.PRICE_HUB.idFromName(
        "trustmoney-main",
      );

      const hub = env.PRICE_HUB.get(id);

      return hub.fetch(request);
    }

    return Response.json({
      service: "trustmoney-price-feed",
      status: "running",
      provider: "BiQuote",
    });
  },
};

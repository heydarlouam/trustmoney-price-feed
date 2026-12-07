import { DurableObject } from "cloudflare:workers";
import { TickDeliveryProtocol, type DeliverySocket } from "./tick_delivery.ts";
import { hasConfiguredEngineToken, verifyEngineBearerToken } from "./auth.ts";
import {
  DEFAULT_MAX_UNACKED_TICKS_PER_SYMBOL,
  PRICE_SYMBOLS,
  TickJournal,
  type PriceSymbol,
  type TickJournalStorage,
} from "./tick_journal.ts";
import { parseBiQuoteMarketState } from "./market_state";
import { normalizeTickFields } from "./tick_validation.ts";
import {
  canAcceptLiveTick,
  effectiveMarketState,
  feedStatusMessage,
  isHealthyFeedStatus,
  type FeedStatus,
} from "./feed_status";

const SYMBOLS = PRICE_SYMBOLS;

const BIQUOTE_HUB = "wss://biquote.io/hubs/tick";
const SIGNALR_SEPARATOR = "\x1e";

// The alarm is a watchdog, reconnect trigger and authoritative market-state poll.
const SWEEP_INTERVAL_MS = 15 * 1000;
const BIQUOTE_API = "https://biquote.io/api";
type MarketState = "open" | "closed" | "unknown";
interface MarketStateRecord {
  marketState: MarketState;
  source: "BiQuote";
  checkedAt: string;
}

interface Env {
  PRICE_HUB: DurableObjectNamespace<PriceHub>;
  TEST_TOKEN?: string;
  PRICE_FEED_TOKEN?: string;
  MAX_UNACKED_TICKS_PER_SYMBOL?: string;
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
  private marketStates: Record<string, MarketStateRecord> = {};
  private readonly tickJournal: TickJournal;
  private readonly tickDelivery: TickDeliveryProtocol;
  private readonly priceFeedToken: string | undefined;
  private consumerSocket: WebSocket | null = null;
  private readonly localRecoveryRequired = new Map<string, string>();

  private upstreamSocket: WebSocket | null = null;
  private upstreamBuffer = "";
  private handshakeComplete = false;

  private feedStatus: FeedStatus = "disconnected";
  private lastTickAt: string | null = null;

  private reconnectAttempt = 0;
  private reconnectScheduled = false;

  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private lastPersistAt = 0;

  private testToken: string | undefined;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);

    this.testToken = env.TEST_TOKEN;
    this.priceFeedToken = env.PRICE_FEED_TOKEN;
    const configuredRetention = env.MAX_UNACKED_TICKS_PER_SYMBOL
      ? Number(env.MAX_UNACKED_TICKS_PER_SYMBOL)
      : DEFAULT_MAX_UNACKED_TICKS_PER_SYMBOL;
    this.tickJournal = new TickJournal(
      ctx.storage as unknown as TickJournalStorage,
      { maxUnackedTicksPerSymbol: configuredRetention },
    );
    this.tickDelivery = new TickDeliveryProtocol(
      this.tickJournal,
      undefined,
      (symbol, reason) => this.localRecoveryRequired.set(symbol, reason),
    );
    this.loadRecoveryCache();

    ctx.blockConcurrencyWhile(async () => {
      this.latestPrices =
        (await ctx.storage.get<Record<string, PriceTick>>(
          "latestPrices",
        )) ?? {};
      this.marketStates =
        (await ctx.storage.get<Record<string, MarketStateRecord>>(
          "marketStates",
        )) ?? {};
    });
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === "/ws") {
      if (!hasConfiguredEngineToken(this.priceFeedToken)) {
        return new Response("Price feed authentication is not configured", { status: 503 });
      }
      const authorization = request.headers.get("authorization");
      if (!verifyEngineBearerToken(authorization, this.priceFeedToken)) {
        return new Response("Unauthorized", { status: 401 });
      }
    }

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
      const engineSocket = this.getConsumerSocket();
      const recoveryRequiredSymbols = {
        ...this.tickJournal.getRecoveryRequiredSymbols(),
        ...Object.fromEntries(this.localRecoveryRequired),
      };
      const tickJournal = Object.fromEntries(
        SYMBOLS.map((symbol) => {
          const cursor = this.tickJournal.getCursor(symbol);
          return [symbol, {
            latestSequence: cursor.nextSequence - 1,
            acknowledgedSequence: cursor.ackedSequence,
            unacknowledgedEvents: this.tickJournal.getUnackedCount(symbol),
            recoveryRequired: cursor.recoveryRequired,
            recoveryReason: cursor.recoveryReason,
          }];
        }),
      );
      return Response.json({
        status: Object.keys(recoveryRequiredSymbols).length > 0 ||
          !isHealthyFeedStatus(this.feedStatus) || !hasConfiguredEngineToken(this.priceFeedToken)
          ? "degraded" : "ok",
        service: "trustmoney-price-hub",
        provider: "BiQuote",
        feed: this.feedStatus,
        clients: this.ctx.getWebSockets().length,
        engine: {
          connected: engineSocket !== null,
          resumed: engineSocket
            ? this.tickDelivery.isResumedSocket(engineSocket as unknown as DeliverySocket)
            : false,
        },
        symbols: Object.keys(this.latestPrices).length,
        lastTickAt: this.lastTickAt,
        streamEpoch: this.tickJournal.getCurrentStreamEpoch(),
        tickJournal,
        engineAuthConfigured: hasConfiguredEngineToken(this.priceFeedToken),
        recoveryRequiredSymbols,
        marketStates: Object.fromEntries(
          SYMBOLS.map((s) => [
            s,
            effectiveMarketState(
              this.feedStatus,
              this.marketStates[s]?.marketState ?? "unknown",
            ),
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

      for (const existing of this.ctx.getWebSockets()) {
        try {
          existing.close(4001, "Superseded by a new Engine connection");
        } catch {
          // A stale socket may already be closed.
        }
      }

      const pair = new WebSocketPair();
      const client = pair[0];
      const server = pair[1];

      // Fetch authoritative BiQuote state before sending the initial snapshot.
      await this.refreshMarketStates();

      this.ctx.acceptWebSocket(server);
      this.consumerSocket = server;
      this.tickDelivery.initializeSocket(server as unknown as DeliverySocket);

      server.send(
        JSON.stringify({
          type: "connected",
          protocolVersion: 1,
          service: "trustmoney-price-hub",
          provider: "BiQuote",
          feed: this.feedStatus,
          prices: this.latestPrices,
          recoveryRequiredSymbols: Object.fromEntries(this.localRecoveryRequired),
          marketStates: Object.fromEntries(
            SYMBOLS.map((symbol) => [
              symbol,
              {
                ...(this.marketStates[symbol] ?? {
                  source: "BiQuote" as const,
                  checkedAt: new Date().toISOString(),
                }),
                marketState: effectiveMarketState(
                  this.feedStatus,
                  this.marketStates[symbol]?.marketState ?? "unknown",
                ),
              },
            ]),
          ),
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
    this.setFeedStatus("connecting");
    this.upstreamBuffer = "";
    this.handshakeComplete = false;

    try {
      const socket = new WebSocket(BIQUOTE_HUB);
      this.upstreamSocket = socket;

      socket.addEventListener("open", () => {
        if (this.upstreamSocket !== socket) return;

        this.setFeedStatus("handshaking");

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

        this.setFeedStatus("error");
      });

      socket.addEventListener("close", () => {
        if (this.upstreamSocket !== socket) return;

        this.upstreamSocket = null;
        this.handshakeComplete = false;
        this.setFeedStatus("disconnected");

        this.stopHeartbeat();
        this.scheduleReconnect();
      });
    } catch {
      this.setFeedStatus("error");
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
      this.markAllSymbolsRecovery("invalid_signalr_frame");
      this.setFeedStatus("error");
      this.upstreamSocket?.close(1011, "Invalid SignalR frame payload");
      return;
    }

    this.upstreamBuffer += message;
    if (this.upstreamBuffer.length > 1_048_576) {
      this.markAllSymbolsRecovery("signalr_frame_too_large");
      this.setFeedStatus("error");
      this.upstreamSocket?.close(1009, "SignalR frame too large");
      return;
    }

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
        this.markAllSymbolsRecovery("invalid_signalr_frame");
        this.setFeedStatus("error");
        this.upstreamSocket?.close(1011, "Invalid SignalR JSON frame");
        return;
      }

      if (!this.handshakeComplete) {
        if (packet.error) {
          this.setFeedStatus("error");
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
        } else {
          this.markAllSymbolsRecovery("invalid_signalr_tick_frame");
          this.setFeedStatus("error");
          this.upstreamSocket?.close(1011, "Invalid SignalR Tick frame");
          return;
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

    try {
      const previousEpoch = this.tickJournal.getCurrentStreamEpoch();
      this.tickJournal.beginUpstreamSession();
      this.loadRecoveryCache();
      const engineSocket = this.getConsumerSocket();
      if (previousEpoch > 0 && engineSocket) {
        this.tickDelivery.requestResumeAfterUpstreamReconnect(
          engineSocket as unknown as DeliverySocket,
        );
      }
    } catch {
      this.setFeedStatus("error");
      socket.close(1011, "Tick journal unavailable");
      return;
    }

    this.setFeedStatus("subscribed");
    this.broadcastRecoveryRequired();
    // Revalidate all symbols immediately after subscription so clients do not
    // wait for the next watchdog alarm after a reconnect.
    void this.refreshMarketStates();
    this.reconnectAttempt = 0;
    this.reconnectScheduled = false;

    this.startHeartbeat();
  }

  private handleTick(raw: unknown): void {
    if (!raw || typeof raw !== "object") {
      this.markAllSymbolsRecovery("invalid_upstream_tick_payload");
      this.setFeedStatus("error");
      this.upstreamSocket?.close(1011, "Invalid upstream Tick payload");
      return;
    }

    const tick = raw as Record<string, unknown>;
    const symbol = tick.symbol;
    if (typeof symbol !== "string") {
      this.markAllSymbolsRecovery("invalid_upstream_tick_symbol");
      this.setFeedStatus("error");
      this.upstreamSocket?.close(1011, "Invalid upstream Tick symbol");
      return;
    }
    if (!SYMBOLS.includes(symbol as PriceSymbol)) return;

    // REST market state is authoritative. A SignalR Tick must never reopen a
    // symbol that BiQuote reports closed or whose state is still unknown.
    if (!canAcceptLiveTick(this.feedStatus, this.marketStates[symbol]?.marketState)) {
      return;
    }

    const receivedAt = new Date().toISOString();
    const normalized = normalizeTickFields({
      bid: tick.bid,
      ask: tick.ask,
      mid: tick.mid,
      timestamp: tick.timestamp,
      receivedAt,
    });
    if (!normalized) {
      this.markSymbolRecovery(symbol as PriceSymbol, "invalid_upstream_tick_quote");
      return;
    }
    const { bid, ask, mid, timestamp } = normalized;
    const price: PriceTick = {
      type: "tick",
      symbol,
      bid,
      ask,
      mid,
      timestamp,
      receivedAt,
      source: "BiQuote",
      marketState: "unknown",
    };

    this.lastTickAt = receivedAt;
    this.setFeedStatus("live");

    const localRecoveryReason = this.localRecoveryRequired.get(symbol);
    if (localRecoveryReason) {
      // A transient journal failure must not silently clear the in-memory
      // fail-closed marker if SQLite becomes writable again.
      try {
        this.tickJournal.markRecoveryRequired(symbol as PriceSymbol, localRecoveryReason);
      } catch {
        // Keep the in-memory guard until durable state can be restored.
      }
      this.latestPrices[symbol] = price;
      this.persistPricesIfDue();
      return;
    }

    const result = this.tickJournal.appendTick({
      symbol: symbol as PriceSymbol,
      bid,
      ask,
      mid,
      timestamp: price.timestamp,
      receivedAt,
      source: "BiQuote",
      marketState: "open",
    });

    if (!result.accepted) {
      // Latest price remains valuation context only. It is not broadcast as
      // an executable Tick and cannot clear the durable recovery marker.
      const alreadyRecoveryRequired = this.localRecoveryRequired.has(symbol);
      this.localRecoveryRequired.set(symbol, result.reason);
      this.latestPrices[symbol] = price;
      this.persistPricesIfDue();
      if (!alreadyRecoveryRequired) {
        this.broadcastRecoveryRequired(symbol, result.reason);
      }
      return;
    }

    price.marketState = "open";
    this.latestPrices[symbol] = price;
    this.persistPricesIfDue();
    this.tickDelivery.publish(this.getConsumerSocket(), symbol as PriceSymbol);
  }

  // BiQuote REST marketState is authoritative only while SignalR is healthy.
  // A disconnected upstream feed must never be mistaken for a closed market.
  private async refreshMarketStates(): Promise<void> {
    if (!isHealthyFeedStatus(this.feedStatus)) return;

    const checkedAt = new Date().toISOString();
    const results = await Promise.allSettled(
      SYMBOLS.map(async (symbol) => {
        const response = await fetch(
          `${BIQUOTE_API}/${encodeURIComponent(symbol)}`,
          { signal: AbortSignal.timeout(5000) },
        );
        if (!response.ok) {
          throw new Error(`biquote_market_state_http_${response.status}`);
        }
        const payload: unknown = await response.json();
        return parseBiQuoteMarketState(payload, symbol, checkedAt);
      }),
    );

    results.forEach((result, index) => {
      const symbol = SYMBOLS[index];
      const marketState =
        result.status === "fulfilled" ? result.value.marketState : "unknown";
      const previous = this.marketStates[symbol]?.marketState;
      this.marketStates[symbol] = {
        marketState,
        source: "BiQuote",
        checkedAt,
      };
      const cached = this.latestPrices[symbol];
      if (cached) cached.marketState = marketState;
      if (marketState === "closed" && result.status === "fulfilled") {
        const restQuote = result.value.valuationQuote;
        if (restQuote) {
          const currentTimestamp = cached ? Date.parse(cached.timestamp) : NaN;
          if (!cached || !Number.isFinite(currentTimestamp) ||
              Date.parse(restQuote.timestamp) > currentTimestamp) {
            this.latestPrices[symbol] = restQuote;
          }
        }
      }
      if (previous !== marketState) {
        this.broadcast({
          type: "market_state",
          symbol,
          marketState,
          source: "BiQuote",
          checkedAt,
        });
      }
    });

    try {
      await Promise.all([
        this.ctx.storage.put("marketStates", this.marketStates),
        this.ctx.storage.put("latestPrices", this.latestPrices),
      ]);
    } catch {
      // A storage error must not terminate market-state polling.
    }
  }

  private setFeedStatus(status: FeedStatus): void {
    if (this.feedStatus === status) return;
    this.feedStatus = status;
    if (!isHealthyFeedStatus(status)) {
      try {
        const recoveryReason = status === "connecting"
          ? "worker_restart_during_active_feed"
          : "upstream_feed_disconnected";
        this.tickJournal.markUpstreamDisconnected(recoveryReason);
        this.loadRecoveryCache();
      } catch {
        for (const symbol of SYMBOLS) {
          this.localRecoveryRequired.set(symbol, "tick_journal_state_unavailable");
        }
      }
      const checkedAt = new Date().toISOString();
      for (const symbol of SYMBOLS) {
        this.marketStates[symbol] = {
          marketState: "unknown",
          source: "BiQuote",
          checkedAt,
        };
      }
    }
    this.broadcast(feedStatusMessage(status, new Date().toISOString()));
    if (!isHealthyFeedStatus(status)) this.broadcastRecoveryRequired();
  }


  private markSymbolRecovery(symbol: PriceSymbol, reason: string): void {
    try {
      this.tickJournal.markRecoveryRequired(symbol, reason);
    } catch {
      // The local marker prevents any later Tick from being accepted.
    }
    this.localRecoveryRequired.set(symbol, reason);
    this.broadcastRecoveryRequired(symbol, reason);
  }

  private markAllSymbolsRecovery(reason: string): void {
    let marked = false;
    try {
      marked = this.tickJournal.markUpstreamDisconnected(reason);
    } catch {
      // Fall back to per-symbol markers and retain the in-memory guard.
    }
    for (const symbol of SYMBOLS) {
      if (!marked) {
        try {
          this.tickJournal.markRecoveryRequired(symbol, reason);
        } catch {
          // The local marker remains fail-closed until storage recovers.
        }
      }
      this.localRecoveryRequired.set(symbol, reason);
    }
    this.broadcastRecoveryRequired();
  }

  private loadRecoveryCache(): void {
    const pending = new Map(this.localRecoveryRequired);
    const durable = this.tickJournal.getRecoveryRequiredSymbols();
    this.localRecoveryRequired.clear();
    for (const [symbol, reason] of Object.entries(durable)) {
      this.localRecoveryRequired.set(symbol, reason);
    }
    for (const [symbol, reason] of pending) {
      if (this.localRecoveryRequired.has(symbol)) continue;
      try {
        this.tickJournal.markRecoveryRequired(symbol as PriceSymbol, reason);
        this.localRecoveryRequired.set(symbol, reason);
      } catch {
        this.localRecoveryRequired.set(symbol, reason);
      }
    }
  }

  private persistLocalRecoveryRequired(): void {
    for (const [symbol, reason] of this.localRecoveryRequired) {
      const cursor = this.tickJournal.getCursor(symbol as PriceSymbol);
      if (!cursor.recoveryRequired) {
        this.tickJournal.markRecoveryRequired(symbol as PriceSymbol, reason);
      }
    }
  }

  private broadcastRecoveryRequired(symbol?: string, reason?: string): void {
    if (symbol && reason) {
      this.localRecoveryRequired.set(symbol, reason);
      this.broadcast({
        type: "recovery_required",
        protocolVersion: 1,
        symbol,
        reason,
      });
      return;
    }
    for (const [recoverySymbol, recoveryReason] of this.localRecoveryRequired) {
      this.broadcast({
        type: "recovery_required",
        protocolVersion: 1,
        symbol: recoverySymbol,
        reason: recoveryReason,
      });
    }
  }

  private getConsumerSocket(): WebSocket | null {
    if (this.consumerSocket?.readyState === WebSocket.OPEN) return this.consumerSocket;
    const socket = this.ctx.getWebSockets().find(
      (candidate) =>
        candidate.readyState === WebSocket.OPEN &&
        this.tickDelivery.isEngineSocket(candidate as unknown as DeliverySocket),
    ) ?? null;
    this.consumerSocket = socket;
    return socket;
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
    const marketStates = { ...this.marketStates };

    void Promise.all([
      this.ctx.storage.put("latestPrices", snapshot),
      this.ctx.storage.put("marketStates", marketStates),
    ]).catch(() => {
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

    // Refresh authoritative market state; never infer closure from tick age.
    await this.refreshMarketStates();

    try {
      await Promise.all([
        this.ctx.storage.put("latestPrices", this.latestPrices),
        this.ctx.storage.put("marketStates", this.marketStates),
      ]);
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
    const raw = typeof message === "string"
      ? message
      : new TextDecoder().decode(message);
    if (raw.length > 16_384) {
      socket.close(1009, "Protocol message too large");
      return;
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(raw);
    } catch {
      socket.close(1003, "Invalid JSON protocol message");
      return;
    }
    if (!this.tickDelivery.isEngineSocket(socket as unknown as DeliverySocket)) {
      socket.close(1008, "Engine protocol required");
      return;
    }
    try {
      this.persistLocalRecoveryRequired();
      this.consumerSocket = socket;
      this.tickDelivery.handleMessage(socket as unknown as DeliverySocket, parsed);
    } catch {
      for (const symbol of SYMBOLS) {
        this.localRecoveryRequired.set(symbol, "tick_journal_state_unavailable");
      }
      try {
        this.persistLocalRecoveryRequired();
      } catch {
        // Keep the in-memory fail-closed markers until durable storage recovers.
      }
      this.broadcastRecoveryRequired();
      socket.close(1011, "Tick journal unavailable");
    }
  }

  async webSocketClose(
    socket: WebSocket,
    code: number,
    reason: string,
  ): Promise<void> {
    if (this.consumerSocket === socket) this.consumerSocket = null;
  }

  async webSocketError(
    socket: WebSocket,
    error: unknown,
  ): Promise<void> {
    if (this.consumerSocket === socket) this.consumerSocket = null;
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

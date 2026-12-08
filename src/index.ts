import { DurableObject } from "cloudflare:workers";
import { parseBiQuoteMarketState } from "./market_state";
import { canAcceptLiveTick, effectiveMarketState } from "./feed_status";
import {
  PROTOCOL_PROVIDER,
  PROTOCOL_SERVICE,
  PROTOCOL_VERSION,
  SYMBOLS,
  ackConfirmedFrame,
  connectedFrame,
  feedStatusFrame,
  isHealthyFeedStatus,
  isSymbol,
  marketStateFrame,
  memoryResumePlan,
  parseClientFrame,
  protocolErrorFrame,
  replayCompleteFrame,
  resumeRequiredFrame,
  resumeStateFrame,
  tickEventFrame,
  tickEventId,
  type FeedStatus,
  type MarketStateValue,
  type SymbolName,
} from "./protocol";

const BIQUOTE_HUB = "wss://biquote.io/hubs/tick";
const SIGNALR_SEPARATOR = "\x1e";

// In-memory watchdog cadence for upstream heartbeat and authoritative market-state polling.
const SWEEP_INTERVAL_MS = 15 * 1000;
const BIQUOTE_API = "https://biquote.io/api";
const MINIMUM_DOWNSTREAM_TOKEN_LENGTH = 32;

interface MarketStateRecord {
  marketState: MarketStateValue;
  source: "BiQuote";
  checkedAt: string;
}

interface Env {
  PRICE_HUB: DurableObjectNamespace<PriceHub>;
  TEST_TOKEN?: string;
  PRICE_FEED_TOKEN?: string;
}

interface PriceTick {
  type: "tick";
  symbol: string;
  bid: number;
  ask: number;
  mid: number;
  timestamp: string;
  receivedAt: string;
  source: "BiQuote";
  marketState: MarketStateValue;
}

interface SocketState {
  /**
   * True only after this socket has been answered with resume_state and
   * replay_complete for every symbol. Live tick events are never sent to a
   * socket before that, because the Engine rejects them.
   */
  resumed: boolean;
}

function constantTimeEquals(left: string, right: string): boolean {
  const length = Math.max(left.length, right.length);
  let difference = left.length ^ right.length;
  for (let index = 0; index < length; index += 1) {
    difference |=
      (left.charCodeAt(index) || 0) ^ (right.charCodeAt(index) || 0);
  }
  return difference === 0;
}

export class PriceHub extends DurableObject<Env> {
  private latestPrices: Record<string, PriceTick> = {};
  private marketStates: Record<string, MarketStateRecord> = {};

  private upstreamSocket: WebSocket | null = null;
  private upstreamBuffer = "";
  private handshakeComplete = false;

  private feedStatus: FeedStatus = "disconnected";
  private lastTickAt: string | null = null;

  private reconnectAttempt = 0;
  private reconnectScheduled = false;

  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private streamEpoch = Date.now();
  private readonly sequenceBySymbol = Object.fromEntries(
    SYMBOLS.map((symbol) => [symbol, 0]),
  ) as Record<SymbolName, number>;

  private testToken: string | undefined;
  private downstreamToken: string;

  private readonly socketStates = new Map<WebSocket, SocketState>();
  private readonly pendingBySymbol = new Map<SymbolName, {
    sequence: number;
    streamEpoch: number;
    eventId: string;
  }>();
  private readonly queuedLatestBySymbol = new Map<SymbolName, PriceTick>();

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.testToken = env.TEST_TOKEN;
    this.downstreamToken = (env.PRICE_FEED_TOKEN ?? "").trim();
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);

    this.ensureFeedConnected();

    if (url.pathname === "/admin/test-disconnect") {
      if (request.method !== "POST") {
        return new Response("Method Not Allowed", { status: 405 });
      }
      if (!this.adminTokenAccepted(request)) {
        return new Response("Unauthorized", { status: 401 });
      }
      if (
        !this.upstreamSocket ||
        this.upstreamSocket.readyState !== WebSocket.OPEN
      ) {
        return Response.json(
          { status: "not_connected", feed: this.feedStatus },
          { status: 409 },
        );
      }
      this.upstreamSocket.close(4000, "Manual reconnect test");
      return Response.json({
        status: "disconnect_requested",
        message: "BiQuote connection will reconnect automatically",
      });
    }

    if (url.pathname === "/admin/clear-recovery") {
      return Response.json(
        { error: "recovery_journal_disabled", mode: "memory_only" },
        { status: 410 },
      );
    }

    if (url.pathname === "/health") {
      return Response.json({
        status: "ok",
        service: PROTOCOL_SERVICE,
        provider: PROTOCOL_PROVIDER,
        protocolVersion: PROTOCOL_VERSION,
        feed: this.feedStatus,
        clients: this.ctx.getWebSockets().length,
        symbols: Object.keys(this.latestPrices).length,
        lastTickAt: this.lastTickAt,
        streamEpoch: this.streamEpoch,
        deliveryMode: "memory_only",
        marketStates: Object.fromEntries(
          SYMBOLS.map((symbol) => [
            symbol,
            effectiveMarketState(
              this.feedStatus,
              this.marketStates[symbol]?.marketState ?? "unknown",
            ),
          ]),
        ),
        timestamp: new Date().toISOString(),
      });
    }

    if (url.pathname === "/ws") {
      const denied = this.authorizeDownstream(request);
      if (denied !== null) return denied;

      if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
        return new Response("WebSocket required", { status: 426 });
      }

      // This service has one authoritative Engine consumer. Replacing a stale
      // session avoids competing in-memory sequence cursors.
      for (const existing of this.ctx.getWebSockets()) {
        try {
          existing.close(1012, "Engine session replaced");
        } catch {
          // Already closed.
        }
      }
      this.socketStates.clear();

      const pair = new WebSocketPair();
      const client = pair[0];
      const server = pair[1];

      // Fetch authoritative BiQuote state before sending the initial snapshot.
      await this.refreshMarketStates();

      this.ctx.acceptWebSocket(server);
      this.socketStates.set(server, { resumed: false });
      server.send(this.buildConnectedFrame());

      return new Response(null, { status: 101, webSocket: client });
    }

    return new Response("Not found", { status: 404 });
  }

  private adminTokenAccepted(request: Request): boolean {
    const providedToken = request.headers.get("x-test-token");
    return (
      typeof this.testToken === "string" &&
      this.testToken.length > 0 &&
      providedToken !== null &&
      constantTimeEquals(providedToken, this.testToken)
    );
  }

  /**
   * Protocol v1 is fail-closed: without a configured downstream token the Worker
   * never accepts a trading-consumer connection, because the Engine would then
   * reject its own handshake anyway and no delivery continuity could be proven.
   */
  private authorizeDownstream(request: Request): Response | null {
    if (this.downstreamToken.length === 0) {
      return Response.json(
        { error: "downstream_token_not_configured" },
        { status: 503 },
      );
    }
    if (this.downstreamToken.length < MINIMUM_DOWNSTREAM_TOKEN_LENGTH) {
      return Response.json(
        { error: "downstream_token_too_short" },
        { status: 503 },
      );
    }
    const provided = request.headers.get("authorization") ?? "";
    if (!constantTimeEquals(provided, `Bearer ${this.downstreamToken}`)) {
      return Response.json({ error: "unauthorized" }, { status: 401 });
    }
    return null;
  }

  private buildConnectedFrame(): string {
    const timestamp = new Date().toISOString();
    const marketStates: Record<
      string,
      { marketState: MarketStateValue; source: string; checkedAt: string }
    > = {};
    for (const symbol of SYMBOLS) {
      const record = this.marketStates[symbol];
      marketStates[symbol] = {
        marketState: effectiveMarketState(
          this.feedStatus,
          record?.marketState ?? "unknown",
        ),
        source: PROTOCOL_PROVIDER,
        checkedAt: record?.checkedAt ?? timestamp,
      };
    }
    return connectedFrame({
      feed: this.feedStatus,
      prices: this.latestPrices,
      marketStates,
      timestamp,
    });
  }

  private ensureFeedConnected(): void {
    if (
      this.upstreamSocket &&
      (this.upstreamSocket.readyState === WebSocket.CONNECTING ||
        this.upstreamSocket.readyState === WebSocket.OPEN)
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
          JSON.stringify({ protocol: "json", version: 1 }) + SIGNALR_SEPARATOR,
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
      return;
    }

    this.upstreamBuffer += message;
    const frames = this.upstreamBuffer.split(SIGNALR_SEPARATOR);
    this.upstreamBuffer = frames.pop() ?? "";

    for (const frame of frames) {
      if (!frame.trim()) continue;

      let packet: Record<string, unknown>;
      try {
        packet = JSON.parse(frame) as Record<string, unknown>;
      } catch {
        continue;
      }

      if (!this.handshakeComplete) {
        if (packet.error) {
          this.setFeedStatus("error");
          this.upstreamSocket?.close(1011, "SignalR handshake failed");
          return;
        }
        this.handshakeComplete = true;
        this.subscribeToSymbols();
        continue;
      }

      if (packet.type === 6) continue;

      if (packet.type === 7) {
        this.upstreamSocket?.close(1000, "SignalR closed");
        return;
      }

      if (packet.type === 1 && packet.target === "ReceiveTick") {
        const args = packet.arguments;
        if (Array.isArray(args) && args.length > 0) {
          this.handleTick(args[0]);
        }
      }
    }
  }

  private subscribeToSymbols(): void {
    const socket = this.upstreamSocket;
    if (!socket || socket.readyState !== WebSocket.OPEN) return;

    socket.send(
      JSON.stringify({
        type: 1,
        target: "Subscribe",
        arguments: [Array.from(SYMBOLS)],
        invocationId: "1",
      }) + SIGNALR_SEPARATOR,
    );

    this.setFeedStatus("subscribed");
    // Revalidate all symbols immediately after subscription so clients do not
    // wait for the next watchdog alarm after a reconnect.
    void this.refreshMarketStates();
    this.reconnectAttempt = 0;
    this.reconnectScheduled = false;
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    this.startHeartbeat();
  }

  private handleTick(raw: unknown): void {
    if (!raw || typeof raw !== "object") return;

    const tick = raw as Record<string, unknown>;
    const symbol = tick.symbol;
    const bid = Number(tick.bid);
    const ask = Number(tick.ask);

    if (
      !isSymbol(symbol) ||
      !Number.isFinite(bid) ||
      !Number.isFinite(ask) ||
      bid <= 0 ||
      ask < bid
    ) {
      return;
    }

    if (
      !canAcceptLiveTick(
        this.feedStatus,
        this.marketStates[symbol]?.marketState,
      )
    ) {
      return;
    }

    const receivedAt = new Date().toISOString();
    const rawTimestamp =
      typeof tick.timestamp === "string" ? tick.timestamp : "";
    const timestamp = Number.isFinite(Date.parse(rawTimestamp))
      ? rawTimestamp
      : receivedAt;
    const rawMid = Number(tick.mid);
    const mid =
      Number.isFinite(rawMid) && rawMid >= bid && rawMid <= ask
        ? rawMid
        : (bid + ask) / 2;

    const quote: PriceTick = {
      type: "tick",
      symbol,
      bid,
      ask,
      mid,
      timestamp,
      receivedAt,
      source: PROTOCOL_PROVIDER,
      marketState: "open",
    };
    this.latestPrices[symbol] = quote;
    this.lastTickAt = receivedAt;
    this.setFeedStatus("live");

    const hasResumedClient = [...this.socketStates.values()].some(
      (state) => state.resumed,
    );
    if (!hasResumedClient) return;

    // Keep at most one unacknowledged tick per symbol. While Engine SQLite is
    // committing it, coalesce newer market updates to the latest quote only.
    if (this.pendingBySymbol.has(symbol)) {
      this.queuedLatestBySymbol.set(symbol, quote);
      return;
    }
    this.sendTickEvent(symbol, quote);
  }

  private sendTickEvent(symbol: SymbolName, quote: PriceTick): void {
    this.sequenceBySymbol[symbol] += 1;
    const sequence = this.sequenceBySymbol[symbol];
    const eventId = tickEventId(symbol, this.streamEpoch, sequence);
    this.pendingBySymbol.set(symbol, {
      sequence,
      streamEpoch: this.streamEpoch,
      eventId,
    });
    this.broadcastToResumed(
      tickEventFrame({
        symbol,
        eventId,
        sequence,
        streamEpoch: this.streamEpoch,
        bid: quote.bid,
        ask: quote.ask,
        mid: quote.mid,
        timestamp: quote.timestamp,
        receivedAt: quote.receivedAt,
      }),
    );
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
        source: PROTOCOL_PROVIDER,
        checkedAt,
      };
      if (marketState !== "open") {
        this.queuedLatestBySymbol.delete(symbol);
      }
      const cached = this.latestPrices[symbol];
      if (cached) cached.marketState = marketState;
      if (marketState === "closed" && result.status === "fulfilled") {
        const restQuote = result.value.valuationQuote;
        if (restQuote) {
          const currentTimestamp = cached ? Date.parse(cached.timestamp) : NaN;
          if (
            !cached ||
            !Number.isFinite(currentTimestamp) ||
            Date.parse(restQuote.timestamp) > currentTimestamp
          ) {
            this.latestPrices[symbol] = restQuote;
          }
        }
      }
      if (previous !== marketState) {
        this.broadcast(
          marketStateFrame({
            symbol,
            marketState,
            source: PROTOCOL_PROVIDER,
            checkedAt,
          }),
        );
      }
    });

  }

  private setFeedStatus(status: FeedStatus): void {
    if (this.feedStatus === status) return;

    const previous = this.feedStatus;
    const previousHealthy = isHealthyFeedStatus(previous);
    this.feedStatus = status;
    const timestamp = new Date().toISOString();

    if (!isHealthyFeedStatus(status)) {
      for (const symbol of SYMBOLS) {
        this.marketStates[symbol] = {
          marketState: "unknown",
          source: PROTOCOL_PROVIDER,
          checkedAt: timestamp,
        };
      }
      this.pendingBySymbol.clear();
      this.queuedLatestBySymbol.clear();
      this.broadcast(feedStatusFrame(status, timestamp));
      // No tick, resume_state or replay_complete may follow a discontinuation
      // until a new resume is requested by the Engine.
      for (const socket of this.ctx.getWebSockets()) {
        const state = this.socketStates.get(socket);
        if (state) state.resumed = false;
      }
      return;
    }

    this.broadcast(feedStatusFrame(status, timestamp));
    if (!previousHealthy) {
      for (const socket of this.ctx.getWebSockets()) {
        const state = this.socketStates.get(socket);
        if (state) state.resumed = false;
        this.sendFrame(socket, resumeRequiredFrame());
      }
    }
  }

  private sendFrame(socket: WebSocket, frame: string): void {
    try {
      socket.send(frame);
    } catch {
      try {
        socket.close(1011, "Delivery failed");
      } catch {
        // Already closed.
      }
    }
  }

  private broadcast(payload: string): void {
    for (const socket of this.ctx.getWebSockets()) {
      this.sendFrame(socket, payload);
    }
  }

  private broadcastToResumed(payload: string): void {
    for (const socket of this.ctx.getWebSockets()) {
      if (this.socketStates.get(socket)?.resumed === true) {
        this.sendFrame(socket, payload);
      }
    }
  }

  private startHeartbeat(): void {
    this.stopHeartbeat();
    this.heartbeatTimer = setInterval(() => {
      const socket = this.upstreamSocket;
      if (socket?.readyState !== WebSocket.OPEN) return;
      try {
        socket.send(JSON.stringify({ type: 6 }) + SIGNALR_SEPARATOR);
      } catch {
        socket.close(1011, "Heartbeat failed");
      }
      void this.refreshMarketStates();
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

    const delay = Math.min(
      5000 * Math.pow(2, this.reconnectAttempt),
      SWEEP_INTERVAL_MS,
    );
    this.reconnectAttempt++;
    this.reconnectScheduled = true;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectScheduled = false;
      this.reconnectTimer = null;
      this.ensureFeedConnected();
    }, delay);
  }

  async webSocketMessage(
    socket: WebSocket,
    message: string | ArrayBuffer,
  ): Promise<void> {
    // A hibernated/restarted object can be woken by a downstream frame. Rebuild
    // the upstream BiQuote session before accepting a new resume cursor.
    this.ensureFeedConnected();

    const text =
      typeof message === "string" ? message : new TextDecoder().decode(message);
    const frame = parseClientFrame(text);

    let state = this.socketStates.get(socket);
    if (!state) {
      // In-memory socket state does not survive Durable Object hibernation.
      // A resume frame itself is sufficient to rebuild the authorization state.
      state = { resumed: false };
      this.socketStates.set(socket, state);
      if (frame.type !== "resume") {
        this.sendFrame(socket, resumeRequiredFrame());
      }
    }

    if (frame.type === "resume") {
      // The healthy transition broadcasts resume_required. Wait for that fresh
      // request instead of announcing a successful resume while BiQuote is down.
      if (!isHealthyFeedStatus(this.feedStatus)) return;
      this.handleResume(socket, state, frame.cursors);
      return;
    }
    if (frame.type === "ack") {
      this.handleAck(socket, frame);
      return;
    }
    if (frame.reason === "unsupported_protocol_version") {
      this.sendFrame(socket, protocolErrorFrame(frame.reason));
    }
  }

  private handleResume(
    socket: WebSocket,
    state: SocketState,
    cursors: Record<string, { sequence: number; streamEpoch: number }>,
  ): void {
    state.resumed = false;
    this.pendingBySymbol.clear();
    this.queuedLatestBySymbol.clear();

    const highestEngineEpoch = Math.max(
      0,
      ...Object.values(cursors).map((cursor) => cursor.streamEpoch),
    );
    this.streamEpoch = Math.max(this.streamEpoch, highestEngineEpoch + 1);

    for (const symbol of SYMBOLS) {
      const cursor = cursors[symbol] ?? { sequence: 0, streamEpoch: 0 };
      this.sequenceBySymbol[symbol] = cursor.sequence;

      const plan = memoryResumePlan(
        symbol,
        cursor,
        this.streamEpoch,
      );
      this.sendFrame(socket, resumeStateFrame(plan));
      this.sendFrame(socket, replayCompleteFrame(plan));
    }

    state.resumed = true;
  }

  private handleAck(
    socket: WebSocket,
    frame: {
      symbol: SymbolName;
      sequence: number;
      streamEpoch: number;
      eventId: string;
    },
  ): void {
    // ACK is a delivery receipt only. Durable acceptance already happened in
    // Engine SQLite; the Worker intentionally stores no tick or ACK history.
    const pending = this.pendingBySymbol.get(frame.symbol);
    if (
      !pending ||
      pending.sequence !== frame.sequence ||
      pending.streamEpoch !== frame.streamEpoch ||
      pending.eventId !== frame.eventId
    ) {
      return;
    }
    this.pendingBySymbol.delete(frame.symbol);
    this.sendFrame(
      socket,
      ackConfirmedFrame({
        symbol: frame.symbol,
        sequence: frame.sequence,
        streamEpoch: frame.streamEpoch,
        eventId: frame.eventId,
      }),
    );

    const queued = this.queuedLatestBySymbol.get(frame.symbol);
    this.queuedLatestBySymbol.delete(frame.symbol);
    if (
      queued &&
      this.socketStates.get(socket)?.resumed === true &&
      isHealthyFeedStatus(this.feedStatus) &&
      queued.marketState === "open"
    ) {
      this.sendTickEvent(frame.symbol, queued);
    }
  }

  async webSocketClose(
    socket: WebSocket,
    code: number,
    reason: string,
  ): Promise<void> {
    this.socketStates.delete(socket);
  }

  async webSocketError(socket: WebSocket, error: unknown): Promise<void> {
    this.socketStates.delete(socket);
    try {
      socket.close(1011, "Client connection error");
    } catch {
      // Already closed.
    }
  }
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);

    if (
      url.pathname === "/health" ||
      url.pathname === "/ws" ||
      url.pathname === "/admin/test-disconnect" ||
      url.pathname === "/admin/clear-recovery"
    ) {
      const id = env.PRICE_HUB.idFromName("trustmoney-main");
      const hub = env.PRICE_HUB.get(id);
      return hub.fetch(request);
    }

    return Response.json({
      service: "trustmoney-price-feed",
      status: "running",
      provider: PROTOCOL_PROVIDER,
      protocolVersion: PROTOCOL_VERSION,
    });
  },
};

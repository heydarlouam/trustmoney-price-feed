import { DurableObject } from "cloudflare:workers";
import { parseBiQuoteMarketState } from "./market_state";
import { canAcceptLiveTick, effectiveMarketState } from "./feed_status";
import { TickJournal } from "./journal";
import {
  PROTOCOL_PROVIDER,
  PROTOCOL_SERVICE,
  PROTOCOL_VERSION,
  RECOVERY_REASON_APPEND_FAILED,
  RECOVERY_REASON_JOURNAL_UNAVAILABLE,
  RECOVERY_REASON_RETENTION_LIMIT,
  RECOVERY_REASON_UPSTREAM_DISCONNECTED,
  SYMBOLS,
  ackConfirmedFrame,
  connectedFrame,
  feedStatusFrame,
  isHealthyFeedStatus,
  isSymbol,
  marketStateFrame,
  parseClientFrame,
  planResume,
  protocolErrorFrame,
  recoveryRequiredFrame,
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

// The alarm is a watchdog, reconnect trigger and authoritative market-state poll.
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
  private lastPersistAt = 0;

  private testToken: string | undefined;
  private downstreamToken: string;

  private readonly journal: TickJournal;
  private readonly socketStates = new Map<WebSocket, SocketState>();

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);

    this.testToken = env.TEST_TOKEN;
    this.downstreamToken = (env.PRICE_FEED_TOKEN ?? "").trim();

    const storage = ctx.storage as unknown as {
      sql: {
        exec: (
          query: string,
          ...bindings: unknown[]
        ) => { toArray(): Record<string, unknown>[] };
      };
      transactionSync?: <T>(closure: () => T) => T;
    };

    this.journal = new TickJournal(
      (query, ...bindings) => storage.sql.exec(query, ...bindings),
      storage.transactionSync === undefined
        ? (closure) => closure()
        : (closure) => storage.transactionSync!(closure),
    );

    ctx.blockConcurrencyWhile(async () => {
      this.latestPrices =
        (await ctx.storage.get<Record<string, PriceTick>>("latestPrices")) ?? {};
      this.marketStates =
        (await ctx.storage.get<Record<string, MarketStateRecord>>(
          "marketStates",
        )) ?? {};
    });
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);

    this.ensureFeedConnected();

    if ((await this.ctx.storage.getAlarm()) === null) {
      await this.ctx.storage.setAlarm(Date.now() + SWEEP_INTERVAL_MS);
    }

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

    // Operational recovery exit. Continuity across a lost upstream session is
    // never assumed: an operator verifies the gap (or accepts it) and clears the
    // per-symbol marker, after which the next resume replays the retained window
    // and the Engine's own RECOVERY_REQUIRED marker is cleared by the handoff.
    if (url.pathname === "/admin/clear-recovery") {
      if (request.method !== "POST") {
        return new Response("Method Not Allowed", { status: 405 });
      }
      if (!this.adminTokenAccepted(request)) {
        return new Response("Unauthorized", { status: 401 });
      }
      this.journal.clearRecovery();
      for (const socket of this.ctx.getWebSockets()) {
        const state = this.socketStates.get(socket);
        if (state) state.resumed = false;
        this.sendFrame(socket, resumeRequiredFrame());
      }
      return Response.json({
        status: "recovery_cleared",
        journal: this.journal.snapshot(),
      });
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
        streamEpoch: this.journal.currentEpoch(),
        recovery: this.journal.recoveryReasons(),
        journal: this.journal.snapshot(),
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

    // A new upstream session is a new stream epoch. The durable journal keeps
    // the per-symbol sequence contiguous across the epoch change, so the Engine
    // can still prove continuity.
    try {
      this.journal.beginStream();
    } catch {
      // An unavailable journal is handled by the per-tick recovery gate.
    }

    this.setFeedStatus("subscribed");
    // Revalidate all symbols immediately after subscription so clients do not
    // wait for the next watchdog alarm after a reconnect.
    void this.refreshMarketStates();
    this.reconnectAttempt = 0;
    this.reconnectScheduled = false;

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

    // REST market state is authoritative. A SignalR tick must never reopen a
    // symbol that BiQuote reports closed or whose state is still unknown.
    if (
      !canAcceptLiveTick(
        this.feedStatus,
        this.marketStates[symbol]?.marketState,
      )
    ) {
      return;
    }

    // A symbol with an unproven continuity gap must not advance its source
    // sequence. The Engine would reject the event and tear down the connection.
    if (this.isSymbolBlocked(symbol)) return;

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

    const appended = this.appendTick({
      symbol,
      bid,
      ask,
      mid,
      timestamp,
      receivedAt,
    });
    if (appended === null) return;

    this.latestPrices[symbol] = {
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
    this.lastTickAt = receivedAt;
    this.setFeedStatus("live");
    this.broadcastToResumed(appended);
    this.persistPricesIfDue();
  }

  private isSymbolBlocked(symbol: SymbolName): boolean {
    try {
      return this.journal.recoveryReason(symbol) !== null;
    } catch {
      return true;
    }
  }

  private appendTick(input: {
    symbol: SymbolName;
    bid: number;
    ask: number;
    mid: number;
    timestamp: string;
    receivedAt: string;
  }): string | null {
    try {
      const result = this.journal.append({
        symbol: input.symbol,
        build: (sequence, streamEpoch) => {
          const eventId = tickEventId(input.symbol, streamEpoch, sequence);
          return {
            eventId,
            frame: tickEventFrame({
              symbol: input.symbol,
              eventId,
              sequence,
              streamEpoch,
              bid: input.bid,
              ask: input.ask,
              mid: input.mid,
              timestamp: input.timestamp,
              receivedAt: input.receivedAt,
            }),
          };
        },
      });
      if (result === null) {
        this.markSymbolRecovery(input.symbol, RECOVERY_REASON_RETENTION_LIMIT);
        return null;
      }
      return result.frame;
    } catch {
      this.markSymbolRecovery(input.symbol, RECOVERY_REASON_APPEND_FAILED);
      return null;
    }
  }

  private markSymbolRecovery(symbol: SymbolName, reason: string): void {
    try {
      this.journal.markRecovery(symbol, reason);
    } catch {
      // If the marker itself cannot be persisted the tick is still dropped,
      // which is the fail-closed behaviour.
    }
    this.broadcast(recoveryRequiredFrame(symbol, reason));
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
      this.broadcast(feedStatusFrame(status, timestamp));
      // No tick, resume_state or replay_complete may follow a discontinuation
      // until a new resume is requested by the Engine.
      for (const socket of this.ctx.getWebSockets()) {
        const state = this.socketStates.get(socket);
        if (state) state.resumed = false;
      }
      // Only an established session that is lost can hide ticks. A cold start
      // reconnects through a durable, contiguous journal and is not a gap.
      if (previousHealthy) this.markUpstreamDiscontinuity();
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

  private markUpstreamDiscontinuity(): void {
    for (const symbol of SYMBOLS) {
      try {
        if (!this.journal.hasHistory(symbol)) continue;
        if (this.journal.recoveryReason(symbol) !== null) continue;
        this.journal.markRecovery(symbol, RECOVERY_REASON_UPSTREAM_DISCONNECTED);
        this.broadcast(
          recoveryRequiredFrame(symbol, RECOVERY_REASON_UPSTREAM_DISCONNECTED),
        );
      } catch {
        this.broadcast(
          recoveryRequiredFrame(symbol, RECOVERY_REASON_JOURNAL_UNAVAILABLE),
        );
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
      if (socket?.readyState !== WebSocket.OPEN) return;
      try {
        socket.send(JSON.stringify({ type: 6 }) + SIGNALR_SEPARATOR);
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
    void this.ctx.storage.setAlarm(Date.now() + delay);
  }

  // Alarm = watchdog + reconnect + market-state sweep.
  // Unlike setInterval, it fires even after the object was evicted.
  async alarm(): Promise<void> {
    this.reconnectScheduled = false;
    this.ensureFeedConnected();
    await this.refreshMarketStates();

    try {
      await Promise.all([
        this.ctx.storage.put("latestPrices", this.latestPrices),
        this.ctx.storage.put("marketStates", this.marketStates),
      ]);
    } catch {
      // Persistence failure must never stop the alarm chain.
    }

    if (!this.reconnectScheduled) {
      await this.ctx.storage.setAlarm(Date.now() + SWEEP_INTERVAL_MS);
    }
  }

  async webSocketMessage(
    socket: WebSocket,
    message: string | ArrayBuffer,
  ): Promise<void> {
    const text =
      typeof message === "string" ? message : new TextDecoder().decode(message);
    const frame = parseClientFrame(text);

    let state = this.socketStates.get(socket);
    if (!state) {
      // In-memory socket state does not survive Durable Object hibernation.
      // Ask for a fresh durable resume instead of guessing what was authorized.
      state = { resumed: false };
      this.socketStates.set(socket, state);
      this.sendFrame(socket, resumeRequiredFrame());
    }

    if (frame.type === "resume") {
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
    const streamEpoch = this.journal.currentEpoch();

    for (const symbol of SYMBOLS) {
      let highWatermark = 0;
      let earliestRetainedSequence = 1;
      let recoveryReason: string | null = null;
      try {
        highWatermark = this.journal.highWatermark(symbol);
        earliestRetainedSequence = this.journal.earliestRetained(symbol);
        recoveryReason = this.journal.recoveryReason(symbol);
      } catch {
        recoveryReason = RECOVERY_REASON_JOURNAL_UNAVAILABLE;
      }

      const plan = planResume({
        symbol,
        cursor: cursors[symbol] ?? null,
        highWatermark,
        earliestRetainedSequence,
        streamEpoch,
        recoveryReason,
      });

      this.sendFrame(socket, resumeStateFrame(plan));
      if (!plan.recoveryRequired) {
        try {
          for (const retained of this.journal.retainedFrames(
            symbol,
            plan.replayFrom,
            plan.replayTo,
          )) {
            this.sendFrame(socket, retained);
          }
        } catch {
          this.sendFrame(
            socket,
            protocolErrorFrame("tick_journal_unavailable", symbol),
          );
        }
      }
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
    let applied = false;
    try {
      applied = this.journal.recordAck(
        frame.symbol,
        frame.sequence,
        frame.streamEpoch,
        frame.eventId,
      );
    } catch {
      return;
    }
    if (!applied) return;
    this.sendFrame(
      socket,
      ackConfirmedFrame({
        symbol: frame.symbol,
        sequence: frame.sequence,
        streamEpoch: frame.streamEpoch,
        eventId: frame.eventId,
      }),
    );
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

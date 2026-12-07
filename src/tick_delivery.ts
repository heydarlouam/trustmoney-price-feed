import { PRICE_SYMBOLS, TICK_PROTOCOL_VERSION, TickJournal, TickJournalError, type EngineCursor, type PriceSymbol } from "./tick_journal.ts";

export interface DeliverySocket {
  send(data: string): void;
  serializeAttachment(value: unknown): void;
  deserializeAttachment(): unknown;
}
interface SymbolState {
  sentSequence: number;
  highWatermark: number;
  replaying: boolean;
  replayCompleteSent: boolean;
  recoveryRequired: boolean;
  recoveryAfterReplay: boolean;
  recoveryReason: string | null;
}
interface DeliveryAttachment {
  engineProtocol: boolean;
  resumed: boolean;
  symbols: Partial<Record<PriceSymbol, SymbolState>>;
}
interface ResumeMessage {
  type: "resume";
  protocolVersion: number;
  cursors: Partial<Record<PriceSymbol, EngineCursor>>;
}
interface AckMessage {
  type: "ack";
  protocolVersion: number;
  symbol: PriceSymbol;
  sequence: number;
  streamEpoch: number;
  eventId: string;
}
const MAX_IN_FLIGHT_PER_SYMBOL = 128;

export class TickDeliveryProtocol {
  private readonly journal: TickJournal;
  private readonly sendWindow: number;
  private readonly onRecoveryRequired?: (symbol: PriceSymbol, reason: string) => void;
  constructor(
    journal: TickJournal,
    sendWindow = MAX_IN_FLIGHT_PER_SYMBOL,
    onRecoveryRequired?: (symbol: PriceSymbol, reason: string) => void,
  ) {
    this.journal = journal;
    this.sendWindow = sendWindow;
    this.onRecoveryRequired = onRecoveryRequired;
    if (!Number.isSafeInteger(sendWindow) || sendWindow < 1) {
      throw new Error("tick_send_window_must_be_positive_integer");
    }
  }

  initializeSocket(socket: DeliverySocket): void {
    socket.serializeAttachment({ engineProtocol: true, resumed: false, symbols: {} } satisfies DeliveryAttachment);
  }

  isEngineSocket(socket: DeliverySocket): boolean {
    return this.attachment(socket).engineProtocol === true;
  }

  isResumedSocket(socket: DeliverySocket): boolean {
    const attachment = this.attachment(socket);
    return attachment.engineProtocol === true && attachment.resumed;
  }

  handleMessage(socket: DeliverySocket, value: unknown): void {
    if (!value || typeof value !== "object") return this.protocolError(socket, "invalid_message");
    const message = value as Record<string, unknown>;
    if (message.protocolVersion !== TICK_PROTOCOL_VERSION) return this.protocolError(socket, "unsupported_protocol_version");
    if (message.type === "resume") return this.resume(socket, message as unknown as ResumeMessage);
    if (message.type === "ack") return this.acknowledge(socket, message as unknown as AckMessage);
    this.protocolError(socket, "unsupported_message_type");
  }

  publish(socket: DeliverySocket | null, symbol: PriceSymbol): void {
    if (!socket) return;
    const attachment = this.attachment(socket);
    if (attachment.engineProtocol && attachment.resumed) this.pumpSymbol(socket, attachment, symbol);
  }

  requestResumeAfterUpstreamReconnect(socket: DeliverySocket): void {
    const current = this.attachment(socket);
    if (!current.engineProtocol || !current.resumed) return;
    socket.serializeAttachment({ engineProtocol: true, resumed: false, symbols: {} } satisfies DeliveryAttachment);
    this.send(socket, {
      type: "resume_required",
      protocolVersion: TICK_PROTOCOL_VERSION,
      reason: "upstream_session_reconnected",
    });
  }

  private resume(socket: DeliverySocket, message: ResumeMessage): void {
    if (this.attachment(socket).resumed) return this.protocolError(socket, "resume_already_received");
    if (!message.cursors || typeof message.cursors !== "object") return this.protocolError(socket, "invalid_resume_cursors");
    const cursors = {} as Record<PriceSymbol, EngineCursor>;
    for (const symbol of PRICE_SYMBOLS) {
      const cursor = message.cursors[symbol];
      if (!cursor || !Number.isSafeInteger(cursor.sequence) || cursor.sequence < 0 ||
          !Number.isSafeInteger(cursor.streamEpoch) || cursor.streamEpoch < 0) {
        return this.protocolError(socket, "missing_or_invalid_symbol_cursor");
      }
      cursors[symbol] = cursor;
    }

    const attachment: DeliveryAttachment = { engineProtocol: true, resumed: true, symbols: {} };
    for (const symbol of PRICE_SYMBOLS) {
      const state = this.journal.reconcileResume(symbol, cursors[symbol]);
      const replayableRecovery =
        state.recoveryRequired &&
        (state.recoveryReason === "upstream_feed_disconnected" ||
          state.recoveryReason === "worker_restart_during_active_feed" ||
          state.recoveryReason === "unacknowledged_retention_limit_reached" ||
          state.recoveryReason === "durable_tick_append_failed" ||
          state.recoveryReason === "tick_journal_state_unavailable");
      attachment.symbols[symbol] = {
        sentSequence: cursors[symbol].sequence,
        highWatermark: state.highWatermark,
        replaying: (!state.recoveryRequired || replayableRecovery) &&
          state.highWatermark > cursors[symbol].sequence,
        replayCompleteSent: false,
        recoveryRequired: state.recoveryRequired && !replayableRecovery,
        recoveryAfterReplay: replayableRecovery,
        recoveryReason: state.recoveryReason,
      };
      this.send(socket, { type: "resume_state", protocolVersion: TICK_PROTOCOL_VERSION, ...state });
    }
    socket.serializeAttachment(attachment);
    for (const symbol of PRICE_SYMBOLS) {
      const state = attachment.symbols[symbol];
      if (!state) continue;
      if (state.recoveryRequired) {
        const cursor = this.journal.getCursor(symbol);
        this.send(socket, {
          type: "recovery_required", protocolVersion: TICK_PROTOCOL_VERSION, symbol,
          reason: cursor.recoveryReason ?? "recovery_required",
          highWatermark: this.journal.getLatestSequence(symbol),
        });
      } else {
        this.pumpSymbol(socket, attachment, symbol);
      }
    }
  }

  private acknowledge(socket: DeliverySocket, message: AckMessage): void {
    if (!PRICE_SYMBOLS.includes(message.symbol) || !Number.isSafeInteger(message.sequence) ||
        message.sequence < 1 || !Number.isSafeInteger(message.streamEpoch) ||
        message.streamEpoch < 1 || typeof message.eventId !== "string" || !message.eventId) {
      return this.protocolError(socket, "invalid_ack");
    }
    const attachment = this.attachment(socket);
    const state = attachment.symbols[message.symbol];
    if (!attachment.resumed || !state) return this.protocolError(socket, "ack_before_resume");
    if (message.sequence > state.sentSequence) return this.protocolError(socket, "ack_for_unsent_tick");
    try {
      const result = this.journal.acknowledge(message);
      this.send(socket, {
        type: "ack_confirmed", protocolVersion: TICK_PROTOCOL_VERSION,
        symbol: message.symbol, acknowledgedSequence: result.acknowledgedSequence,
        duplicate: result.duplicate,
      });
      this.pumpSymbol(socket, attachment, message.symbol);
    } catch (error) {
      const code = error instanceof TickJournalError ? error.code : "ack_failed";
      if (code === "ack_non_contiguous" || code === "invalid_ack") {
        this.protocolError(socket, code);
      } else {
        this.requireRecovery(socket, attachment, message.symbol, code);
      }
    }
  }

  private pumpSymbol(socket: DeliverySocket, attachment: DeliveryAttachment, symbol: PriceSymbol): void {
    const state = attachment.symbols[symbol];
    if (!state || state.recoveryRequired) return;
    try {
      const cursor = this.journal.getCursor(symbol);
      const through = state.replaying ? state.highWatermark : this.journal.getLatestSequence(symbol);
      const inFlight = Math.max(0, state.sentSequence - cursor.ackedSequence);
      const capacity = Math.max(0, this.sendWindow - inFlight);
      if (capacity > 0 && state.sentSequence < through) {
        const start = state.sentSequence;
        const expected = Math.min(capacity, through - start);
        const events = this.journal.listEvents(symbol, start, through, capacity);
        if (events.length !== expected) return this.requireRecovery(socket, attachment, symbol, "worker_retention_gap");
        for (const event of events) {
          if (event.sequence !== state.sentSequence + 1) return this.requireRecovery(socket, attachment, symbol, "worker_retention_gap");
          if (!this.send(socket, event)) {
            socket.serializeAttachment(attachment);
            return;
          }
          state.sentSequence = event.sequence;
          socket.serializeAttachment(attachment);
        }
      }
      const latestCursor = this.journal.getCursor(symbol);
      if (state.replaying && latestCursor.ackedSequence >= state.highWatermark &&
          state.sentSequence >= state.highWatermark) state.replaying = false;
      if (!state.replaying && !state.replayCompleteSent &&
          latestCursor.ackedSequence >= state.highWatermark &&
          state.sentSequence >= state.highWatermark) {
        const recoveryAfterReplay = state.recoveryAfterReplay;
        if (!this.send(socket, {
          type: "replay_complete", protocolVersion: TICK_PROTOCOL_VERSION,
          symbol, highWatermark: state.highWatermark,
          streamEpoch: this.journal.getCurrentStreamEpoch(),
          recoveryRequired: recoveryAfterReplay,
        })) {
          socket.serializeAttachment(attachment);
          return;
        }
        state.replayCompleteSent = true;
        state.recoveryAfterReplay = false;
        if (recoveryAfterReplay) state.recoveryRequired = true;
        socket.serializeAttachment(attachment);
        if (recoveryAfterReplay) {
          this.send(socket, {
            type: "recovery_required", protocolVersion: TICK_PROTOCOL_VERSION,
            symbol, reason: state.recoveryReason ?? "upstream_feed_disconnected",
            highWatermark: state.highWatermark,
          });
          return;
        }
        return this.pumpSymbol(socket, attachment, symbol);
      }
      socket.serializeAttachment(attachment);
    } catch (error) {
      this.requireRecovery(socket, attachment, symbol,
        error instanceof TickJournalError ? error.code : "tick_delivery_failed");
    }
  }

  private requireRecovery(socket: DeliverySocket, attachment: DeliveryAttachment, symbol: PriceSymbol, reason: string): void {
    try { this.journal.markRecoveryRequired(symbol, reason); } catch { /* local callback and socket attachment still fail closed */ }
    try { this.onRecoveryRequired?.(symbol, reason); } catch { /* callback must not interrupt delivery shutdown */ }
    const state = attachment.symbols[symbol];
    if (state) {
      state.recoveryRequired = true;
      state.recoveryAfterReplay = false;
    }
    try { socket.serializeAttachment(attachment); } catch { /* reconnect will reconcile the durable Engine cursor */ }
    let highWatermark = 0;
    try { highWatermark = this.journal.getLatestSequence(symbol); } catch { /* storage is unavailable */ }
    this.send(socket, {
      type: "recovery_required", protocolVersion: TICK_PROTOCOL_VERSION,
      symbol, reason, highWatermark,
    });
  }

  private attachment(socket: DeliverySocket): DeliveryAttachment {
    try {
      const value = socket.deserializeAttachment() as Partial<DeliveryAttachment> | null;
      if (value && value.engineProtocol === true && typeof value.resumed === "boolean" && value.symbols) return value as DeliveryAttachment;
    } catch { /* a new socket has no attachment */ }
    return { engineProtocol: false, resumed: false, symbols: {} };
  }
  private send(socket: DeliverySocket, message: object): boolean {
    try {
      socket.send(JSON.stringify(message));
      return true;
    } catch {
      return false;
    }
  }
  private protocolError(socket: DeliverySocket, code: string): void {
    this.send(socket, { type: "protocol_error", protocolVersion: TICK_PROTOCOL_VERSION, code });
  }
}

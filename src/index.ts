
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

interface Env {
  PRICE_HUB: DurableObjectNamespace<PriceHub>;
  INGEST_TOKEN?: string;
}

interface PriceTick {
  type: "tick";
  symbol: string;
  bid: number;
  ask: number;
  timestamp: string;
  receivedAt: string;
}

export class PriceHub extends DurableObject<Env> {
  private latestPrices: Record<string, PriceTick> = {};

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);

    ctx.blockConcurrencyWhile(async () => {
      this.latestPrices =
        (await ctx.storage.get<Record<string, PriceTick>>("latestPrices")) ?? {};
    });
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === "/health") {
      return Response.json({
        status: "ok",
        service: "trustmoney-price-hub",
        clients: this.ctx.getWebSockets().length,
        symbols: Object.keys(this.latestPrices).length,
        timestamp: new Date().toISOString(),
      });
    }

    if (url.pathname === "/ws") {
      if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
        return new Response("WebSocket required", { status: 426 });
      }

      const pair = new WebSocketPair();
      const client = pair[0];
      const server = pair[1];

      this.ctx.acceptWebSocket(server);

      server.send(
        JSON.stringify({
          type: "connected",
          service: "trustmoney-price-hub",
          prices: this.latestPrices,
          timestamp: new Date().toISOString(),
        }),
      );

      return new Response(null, {
        status: 101,
        webSocket: client,
      });
    }

    if (url.pathname === "/publish") {
      if (request.method !== "POST") {
        return new Response("Method not allowed", { status: 405 });
      }

      if (!this.env.INGEST_TOKEN) {
        return Response.json(
          { error: "Price ingestion is not configured" },
          { status: 503 },
        );
      }

      if (
        request.headers.get("Authorization") !==
        `Bearer ${this.env.INGEST_TOKEN}`
      ) {
        return Response.json({ error: "Unauthorized" }, { status: 401 });
      }

      let body: Record<string, unknown>;

      try {
        body = await request.json() as Record<string, unknown>;
      } catch {
        return Response.json({ error: "Invalid JSON" }, { status: 400 });
      }

      const symbol = body.symbol;
      const bid = Number(body.bid);
      const ask = Number(body.ask);

      if (
        typeof symbol !== "string" ||
        !SYMBOLS.includes(symbol as (typeof SYMBOLS)[number]) ||
        !Number.isFinite(bid) ||
        !Number.isFinite(ask) ||
        bid <= 0 ||
        ask < bid
      ) {
        return Response.json({ error: "Invalid price data" }, { status: 400 });
      }

      const tick: PriceTick = {
        type: "tick",
        symbol,
        bid,
        ask,
        timestamp:
          typeof body.timestamp === "string"
            ? body.timestamp
            : new Date().toISOString(),
        receivedAt: new Date().toISOString(),
      };

      this.latestPrices[symbol] = tick;

if (await this.ctx.storage.getAlarm() === null) {
  await this.ctx.storage.setAlarm(Date.now() + 1000);
}

      for (const socket of this.ctx.getWebSockets()) {
        try {
          socket.send(JSON.stringify(tick));
        } catch {
          socket.close(1011, "Broadcast failed");
        }
      }

      return Response.json({
        status: "published",
        symbol,
        clients: this.ctx.getWebSockets().length,
      });
    }

    return new Response("Not found", { status: 404 });
  }

  async alarm(): Promise<void> {
    await this.ctx.storage.put("latestPrices", this.latestPrices);
  }

  async webSocketMessage(
    socket: WebSocket,
    message: string | ArrayBuffer,
  ): Promise<void> {
    try {
      socket.send(
        JSON.stringify({
          type: "error",
          message: "Client messages are not supported",
        }),
      );
    } catch {
      socket.close(1011, "Message handling failed");
    }
  }

  async webSocketClose(
    socket: WebSocket,
    code: number,
    reason: string,
  ): Promise<void> {
    // Cloudflare removes closed sockets from active connections.
  }

  async webSocketError(socket: WebSocket, error: unknown): Promise<void> {
    try {
      socket.close(1011, "WebSocket error");
    } catch {
      // Socket is already unavailable.
    }
  }
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);

    if (
      url.pathname === "/health" ||
      url.pathname === "/ws" ||
      url.pathname === "/publish"
    ) {
      const id = env.PRICE_HUB.idFromName("trustmoney-main");
      const hub = env.PRICE_HUB.get(id);

      return hub.fetch(request);
    }

    return Response.json({
      service: "trustmoney-price-feed",
      status: "running",
    });
  },
};

import assert from "node:assert/strict";

const BASE_URL = "https://trustmoney-price-feed.amintrade2777.workers.dev";
const WS_URL = "wss://trustmoney-price-feed.amintrade2777.workers.dev/ws";
const SYMBOLS = ["XAUUSD", "XAGUSD", "BTCUSD", "ETHUSD", "UKOIL", "USOIL", "US30"];
const FEED_STATES = ["connecting", "handshaking", "subscribed", "live", "disconnected", "error"];

function timeout(ms, message) {
  return new Promise((_, reject) => setTimeout(() => reject(new Error(message)), ms));
}

async function main() {
  const healthResponse = await fetch(`${BASE_URL}/health`, { signal: AbortSignal.timeout(15000) });
  assert.equal(healthResponse.status, 200, "health endpoint must return HTTP 200");
  const health = await healthResponse.json();
  assert.equal(health.status, "ok");
  assert.equal(health.service, "trustmoney-price-hub");
  assert.equal(health.provider, "BiQuote");
  assert.ok(["subscribed", "live"].includes(health.feed), `upstream feed is not healthy: ${health.feed}`);
  assert.equal(health.symbols, 7);
  for (const symbol of SYMBOLS) {
    assert.ok(Object.hasOwn(health.marketStates ?? {}, symbol), `health missing ${symbol}`);
    assert.ok(["open", "closed", "unknown"].includes(health.marketStates[symbol]), `invalid health state for ${symbol}`);
  }
  console.log("HEALTH_PASS", JSON.stringify(health));

  const socket = new WebSocket(WS_URL);
  const queue = [];
  const waiters = [];
  socket.addEventListener("message", (event) => {
    let message;
    try { message = JSON.parse(String(event.data)); }
    catch { return; }
    const waiterIndex = waiters.findIndex((waiter) => waiter.predicate(message));
    if (waiterIndex >= 0) {
      const [waiter] = waiters.splice(waiterIndex, 1);
      waiter.resolve(message);
    } else {
      queue.push(message);
    }
  });
  socket.addEventListener("error", () => {
    while (waiters.length) waiters.shift().resolve(null);
  });

  const nextMessage = async (predicate, ms = 15000) => {
    const index = queue.findIndex(predicate);
    if (index >= 0) return queue.splice(index, 1)[0];
    return Promise.race([
      new Promise((resolve) => {
        const poll = () => {
          const i = queue.findIndex(predicate);
          if (i >= 0) resolve(queue.splice(i, 1)[0]);
          else waiters.push({ predicate, resolve });
        };
        poll();
      }),
      timeout(ms, "timed out waiting for Worker WebSocket message"),
    ]);
  };

  try {
    await Promise.race([
      new Promise((resolve, reject) => {
        socket.addEventListener("open", resolve, { once: true });
        socket.addEventListener("error", () => reject(new Error("WebSocket connection failed")), { once: true });
      }),
      timeout(15000, "WebSocket open timed out"),
    ]);

    const handshake = await nextMessage((m) => m?.type === "connected");
    assert.equal(handshake.service, "trustmoney-price-hub");
    assert.equal(handshake.provider, "BiQuote");
    assert.ok(FEED_STATES.includes(handshake.feed), `invalid handshake feed state: ${handshake.feed}`);
    assert.ok(handshake.marketStates && typeof handshake.marketStates === "object");
    for (const symbol of SYMBOLS) {
      assert.ok(Object.hasOwn(handshake.marketStates, symbol), `handshake missing ${symbol}`);
      assert.ok(
        ["open", "closed", "unknown"].includes(handshake.marketStates[symbol]?.marketState),
        `invalid handshake state for ${symbol}`,
      );
    }
    assert.ok(handshake.prices && typeof handshake.prices === "object");
    console.log("HANDSHAKE_PASS", JSON.stringify({
      feed: handshake.feed,
      symbols: Object.keys(handshake.prices).length,
      marketStates: Object.fromEntries(SYMBOLS.map((s) => [s, handshake.marketStates[s].marketState])),
    }));

    const observed = [];
    const deadline = Date.now() + 15000;
    while (Date.now() < deadline) {
      const remaining = deadline - Date.now();
      try {
        const message = await nextMessage(
          (m) => m?.type === "tick" || m?.type === "feed_status" || m?.type === "market_state",
          Math.min(remaining, 5000),
        );
        if (!message) continue;
        observed.push(message);
        if (message.type === "tick") {
          assert.equal(message.marketState, "open", "only open-market live ticks may be broadcast");
          assert.equal(message.source, "BiQuote");
        } else if (message.type === "feed_status") {
          assert.ok(FEED_STATES.includes(message.feed));
          assert.ok(typeof message.timestamp === "string");
        } else if (message.type === "market_state") {
          assert.ok(SYMBOLS.includes(message.symbol));
          assert.ok(["open", "closed", "unknown"].includes(message.marketState));
          assert.equal(message.source, "BiQuote");
          assert.ok(typeof message.checkedAt === "string");
        }
      } catch (error) {
        if (!String(error).includes("timed out")) throw error;
        break;
      }
    }

    const ticks = observed.filter((m) => m.type === "tick");
    const feedEvents = observed.filter((m) => m.type === "feed_status");
    console.log("STREAM_PASS", JSON.stringify({
      observedMessages: observed.length,
      liveTicks: ticks.length,
      feedStatusTransitions: feedEvents.map((m) => m.feed),
      tickSymbols: [...new Set(ticks.map((m) => m.symbol))].sort(),
    }));

    const token = process.env.PRICE_WORKER_TEST_TOKEN;
    if (token) {
      const disconnectResponse = await fetch(`${BASE_URL}/admin/test-disconnect`, {
        method: "POST",
        headers: { "x-test-token": token },
        signal: AbortSignal.timeout(15000),
      });
      assert.equal(disconnectResponse.status, 200, "authorized disconnect test endpoint failed");
      const disconnected = await nextMessage(
        (m) => m?.type === "feed_status" && m.feed === "disconnected",
        15000,
      );
      assert.ok(disconnected, "Engine clients did not receive feed_status=disconnected");
      console.log("DISCONNECT_EVENT_PASS", JSON.stringify(disconnected));

      const reconnect = await nextMessage(
        (m) => m?.type === "feed_status" && ["subscribed", "live"].includes(m.feed),
        60000,
      );
      assert.ok(reconnect, "upstream feed did not report a healthy reconnect");
      console.log("RECONNECT_EVENT_PASS", JSON.stringify(reconnect));
    } else {
      console.log("DISCONNECT_RECONNECT_TEST_SKIPPED: PRICE_WORKER_TEST_TOKEN secret is not configured for this workflow.");
    }
  } finally {
    socket.close();
  }
}

await main();
process.exit(0);

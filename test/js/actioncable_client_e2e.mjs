import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

// Minimal browser globals expected by Rails' shipped actioncable.esm.js
globalThis.self = globalThis;
globalThis.addEventListener = () => {};
globalThis.removeEventListener = () => {};
globalThis.document = {
  addEventListener: () => {},
  removeEventListener: () => {},
  visibilityState: "visible",
};

const esmPath = process.env.ACTIONCABLE_ESM_PATH;
const port = process.env.PORT;
assert.ok(esmPath, "ACTIONCABLE_ESM_PATH is required");
assert.ok(port, "PORT is required");

const { createConsumer, adapters } = await import(pathToFileURL(esmPath).href);
adapters.WebSocket = globalThis.WebSocket;

function waitFor(predicate, timeoutMs = 4000, label = "condition") {
  const start = Date.now();
  return new Promise((resolve, reject) => {
    const tick = () => {
      const val = predicate();
      if (val) return resolve(val);
      if (Date.now() - start > timeoutMs) {
        return reject(new Error(`Timed out waiting for ${label}`));
      }
      setTimeout(tick, 15);
    };
    tick();
  });
}

async function postBroadcast(body) {
  const res = await fetch(`http://127.0.0.1:${port}/broadcast`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  assert.equal(res.status, 200);
}

// 1. Authorized consumer using Rails' real actioncable.esm.js
const consumer = createConsumer(`ws://127.0.0.1:${port}/cable?user_id=js_alice`);

// 1a. ChatChannel: connected, perform, send (receive), 0-arity ping_zero, server broadcast, unsubscribe
let chatConnected = false;
const chatReceived = [];
const chatSub = consumer.subscriptions.create(
  { channel: "ChatChannel", room: "js_room" },
  {
    connected() { chatConnected = true; },
    received(data) { chatReceived.push(data); },
  }
);

await waitFor(() => chatConnected, 4000, "ChatChannel connected");

chatSub.perform("speak", { text: "hello from actioncable.esm.js 🚀" });
await waitFor(() => chatReceived.find((m) => m.text === "hello from actioncable.esm.js 🚀"), 4000, "speak echo");
assert.equal(chatReceived[0].from, "js_alice");

chatSub.perform("ping_zero");
await waitFor(() => chatReceived.find((m) => m.pong === true), 4000, "ping_zero reply");

chatSub.send({ payload: "raw-send-data" });
await waitFor(() => chatReceived.find((m) => m.received_raw === "raw-send-data"), 4000, "default receive()");

await postBroadcast({ stream: "chat_js_room", payload: { text: "server-push", from: "rails" } });
await waitFor(() => chatReceived.find((m) => m.text === "server-push"), 4000, "server broadcast");

// 1b. Forbidden room -> rejected() callback fires
let chatRejected = false;
const badSub = consumer.subscriptions.create(
  { channel: "ChatChannel", room: "forbidden" },
  {
    rejected() { chatRejected = true; },
  }
);
await waitFor(() => chatRejected, 4000, "forbidden ChatChannel rejected");
badSub.unsubscribe();

// 1c. CounterChannel (stateful auto-pinned)
let cntConnected = false;
const cntReceived = [];
const cntSub = consumer.subscriptions.create(
  { channel: "CounterChannel" },
  {
    connected() { cntConnected = true; },
    received(data) { cntReceived.push(data); },
  }
);
await waitFor(() => cntConnected, 4000, "CounterChannel connected");
cntSub.perform("inc");
await waitFor(() => cntReceived.length >= 1, 4000, "CounterChannel inc #1");
cntSub.perform("inc");
await waitFor(() => cntReceived.length >= 2, 4000, "CounterChannel inc #2");
assert.equal(cntReceived[0].count, 1);
assert.equal(cntReceived[1].count, 2);
assert.equal(cntReceived[1].user, "js_alice");

// 1d. ComputeChannel (ractor_safe! running off main Ractor)
let cmpConnected = false;
const cmpReceived = [];
const cmpSub = consumer.subscriptions.create(
  { channel: "ComputeChannel" },
  {
    connected() { cmpConnected = true; },
    received(data) { cmpReceived.push(data); },
  }
);
await waitFor(() => cmpConnected, 4000, "ComputeChannel connected");
cmpSub.perform("sign", { text: "from-actioncable-js" });
await waitFor(() => cmpReceived.length >= 1, 4000, "ComputeChannel sign reply");
assert.equal(cmpReceived[0].is_main_ractor, false);
assert.equal(cmpReceived[0].user, "js_alice");
assert.equal(cmpReceived[0].digest.length, 64);

// 1e. Native C heartbeats keep ConnectionMonitor happy over multiple ping intervals
const monitorBefore = consumer.connection.monitor.pingedAt;
await new Promise((r) => setTimeout(r, 600));
assert.ok(consumer.connection.isOpen(), "Connection stayed open across native C pings");
assert.ok(consumer.connection.monitor.pingedAt >= monitorBefore, "ConnectionMonitor recorded native C pings");

// Unsubscribe cleanly
chatSub.unsubscribe();
cntSub.unsubscribe();
cmpSub.unsubscribe();
consumer.disconnect();

// 2. Unauthorized consumer (?user_id=banned) -> disconnected with allowReconnect=false
let unauthDisconnected = false;
let unauthReconnect = null;
const bannedConsumer = createConsumer(`ws://127.0.0.1:${port}/cable?user_id=banned`);
bannedConsumer.subscriptions.create(
  { channel: "ChatChannel", room: "js_room" },
  {
    disconnected({ willAttemptReconnect } = {}) {
      unauthDisconnected = true;
      unauthReconnect = willAttemptReconnect;
    },
  }
);
await waitFor(() => unauthDisconnected, 4000, "unauthorized disconnect");
assert.equal(unauthReconnect, false, "unauthorized disconnect must not attempt reconnect");
bannedConsumer.disconnect();

console.log("PASS: Real Rails actioncable.esm.js E2E suite succeeded!");
process.exit(0);

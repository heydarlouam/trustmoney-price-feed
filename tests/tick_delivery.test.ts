import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { PRICE_SYMBOLS, TickJournal, type TickJournalStorage } from "../src/tick_journal.ts";
import { TickDeliveryProtocol, type DeliverySocket } from "../src/tick_delivery.ts";

class SqliteStorage implements TickJournalStorage {
  readonly db: DatabaseSync;
  readonly sql: TickJournalStorage["sql"];
  constructor() {
    this.db = new DatabaseSync(":memory:");
    this.sql = { exec: (query,...values) => {
      const stmt=this.db.prepare(query);
      if (/^\s*(SELECT|PRAGMA)/i.test(query)) return {toArray:()=>stmt.all(...(values as (string|number|null)[])) as Record<string,unknown>[]};
      stmt.run(...(values as (string|number|null)[])); return {toArray:()=>[]};
    }};
  }
  transactionSync<T>(fn:()=>T):T {
    this.db.exec("BEGIN IMMEDIATE");
    try { const result=fn(); this.db.exec("COMMIT"); return result; }
    catch(e) { this.db.exec("ROLLBACK"); throw e; }
  }
  close():void { this.db.close(); }
}
class FakeSocket implements DeliverySocket {
  messages: Record<string,unknown>[] = [];
  private attachment: unknown = null;
  send(data:string):void { this.messages.push(JSON.parse(data) as Record<string,unknown>); }
  serializeAttachment(value:unknown):void { this.attachment=structuredClone(value); }
  deserializeAttachment():unknown { return this.attachment; }
}
const tick=(symbol:typeof PRICE_SYMBOLS[number]="XAUUSD")=>({
  symbol,bid:100,ask:101,mid:100.5,timestamp:"2026-12-07T00:00:00Z",
  receivedAt:"2026-12-07T00:00:00.100Z",source:"BiQuote" as const,marketState:"open" as const,
});
const resume=()=>({type:"resume",protocolVersion:1,cursors:Object.fromEntries(PRICE_SYMBOLS.map(s=>[s,{sequence:0,streamEpoch:0}]))});

test("unmarked sockets are never treated as authenticated Engine consumers",()=>{
  const storage=new SqliteStorage();
  try {
    const journal=new TickJournal(storage);
    const protocol=new TickDeliveryProtocol(journal);
    const socket=new FakeSocket();
    assert.equal(protocol.isEngineSocket(socket),false);
    assert.equal(protocol.isResumedSocket(socket),false);
    protocol.publish(socket,"XAUUSD");
    assert.equal(socket.messages.length,0);
  } finally { storage.close(); }
});

test("replays through a fixed high-watermark before newer live Ticks",()=>{
  const storage=new SqliteStorage();
  try {
    let n=0; const journal=new TickJournal(storage,{eventIdFactory:()=>`evt-${++n}`});
    journal.beginUpstreamSession();
    const first=journal.appendTick(tick()),second=journal.appendTick(tick());
    assert.equal(first.accepted,true); assert.equal(second.accepted,true);
    if(!first.accepted||!second.accepted)return;
    const protocol=new TickDeliveryProtocol(journal,8),socket=new FakeSocket();
    protocol.initializeSocket(socket); protocol.handleMessage(socket,resume());
    assert.deepEqual(socket.messages.filter(m=>m.type==="tick_event").map(m=>m.sequence),[1,2]);
    const third=journal.appendTick(tick()); assert.equal(third.accepted,true);
    protocol.publish(socket,"XAUUSD");
    assert.deepEqual(socket.messages.filter(m=>m.type==="tick_event").map(m=>m.sequence),[1,2]);
    protocol.handleMessage(socket,{type:"ack",protocolVersion:1,symbol:"XAUUSD",sequence:1,streamEpoch:1,eventId:first.event.eventId});
    assert.equal(socket.messages.some(m=>m.type==="replay_complete"&&m.symbol==="XAUUSD"),false);
    protocol.handleMessage(socket,{type:"ack",protocolVersion:1,symbol:"XAUUSD",sequence:2,streamEpoch:1,eventId:second.event.eventId});
    const messages=socket.messages.filter(m=>["tick_event","replay_complete"].includes(String(m.type))&&m.symbol==="XAUUSD");
    assert.deepEqual(messages.map(m=>m.type==="tick_event"?`tick:${m.sequence}`:"replay_complete"),["tick:1","tick:2","replay_complete","tick:3"]);
  } finally { storage.close(); }
});

test("same Engine socket must resume again after upstream reconnect",()=>{
  const storage=new SqliteStorage();
  try {
    let n=0;
    const journal=new TickJournal(storage,{eventIdFactory:()=>`evt-${++n}`});
    journal.beginUpstreamSession();
    const event=journal.appendTick(tick());
    assert.equal(event.accepted,true);
    if(!event.accepted)return;
    const protocol=new TickDeliveryProtocol(journal);
    const socket=new FakeSocket();
    protocol.initializeSocket(socket);
    protocol.handleMessage(socket,resume());
    assert.equal(socket.messages.some(m=>m.type==="tick_event"),true);

    journal.markUpstreamDisconnected();
    protocol.requestResumeAfterUpstreamReconnect(socket);
    assert.equal(socket.messages.at(-1)?.type,"resume_required");
    protocol.handleMessage(socket,resume());
    assert.equal(
      socket.messages.filter(m=>m.type==="tick_event"&&m.symbol==="XAUUSD").length,
      2,
    );
    protocol.handleMessage(socket,{
      type:"ack",protocolVersion:1,symbol:"XAUUSD",sequence:1,
      streamEpoch:1,eventId:event.event.eventId,
    });
    const xau=socket.messages.filter(m=>m.symbol==="XAUUSD");
    assert.equal(xau.find(m=>m.type==="replay_complete")?.recoveryRequired,true);
    assert.equal(xau.at(-1)?.type,"recovery_required");
    assert.equal(journal.getCursor("XAUUSD").recoveryRequired,true);
  } finally { storage.close(); }
});

test("socket send failure leaves the Tick durable and replayable without recovery",()=>{
  const storage=new SqliteStorage();
  try {
    const journal=new TickJournal(storage);
    journal.beginUpstreamSession();
    const event=journal.appendTick(tick());
    assert.equal(event.accepted,true);
    if(!event.accepted)return;
    class BrokenSocket extends FakeSocket {
      send(_data:string):void { throw new Error("socket_closed"); }
    }
    const protocol=new TickDeliveryProtocol(journal);
    const broken=new BrokenSocket();
    protocol.initializeSocket(broken);
    protocol.handleMessage(broken,resume());
    assert.equal(journal.getCursor("XAUUSD").recoveryRequired,false);
    assert.equal(journal.getUnackedCount("XAUUSD"),1);

    const replacement=new FakeSocket();
    protocol.initializeSocket(replacement);
    protocol.handleMessage(replacement,resume());
    assert.deepEqual(
      replacement.messages.filter(m=>m.type==="tick_event").map(m=>m.eventId),
      [event.event.eventId],
    );
    assert.equal(journal.getCursor("XAUUSD").recoveryRequired,false);
  } finally { storage.close(); }
});

test("ACK storage failure enters local recovery even if SQLite cannot persist the marker",()=>{
  const base=new SqliteStorage();
  let failAck=true;
  let failRecovery=true;
  const faulty:TickJournalStorage={
    sql:{
      exec:(query,...values)=>{
        if(failAck&&query.includes("SET acked_sequence")) {
          failAck=false;
          throw new Error("simulated_ack_storage_failure");
        }
        if(failRecovery&&query.includes("SET recovery_required=1")) {
          failRecovery=false;
          throw new Error("simulated_recovery_storage_failure");
        }
        return base.sql.exec(query,...values);
      },
    },
    transactionSync:(fn)=>base.transactionSync(fn),
  };
  try {
    const journal=new TickJournal(faulty);
    journal.beginUpstreamSession();
    const event=journal.appendTick(tick());
    assert.equal(event.accepted,true);
    if(!event.accepted)return;
    const recovery:Array<{symbol:string;reason:string}>=[];
    const protocol=new TickDeliveryProtocol(journal,undefined,(symbol,reason)=>{
      recovery.push({symbol,reason});
    });
    const socket=new FakeSocket();
    protocol.initializeSocket(socket);
    protocol.handleMessage(socket,resume());
    protocol.handleMessage(socket,{
      type:"ack",protocolVersion:1,symbol:"XAUUSD",sequence:1,
      streamEpoch:1,eventId:event.event.eventId,
    });
    assert.deepEqual(recovery,[{symbol:"XAUUSD",reason:"ack_failed"}]);
    assert.equal(socket.messages.at(-1)?.type,"recovery_required");
    assert.equal(journal.getCursor("XAUUSD").recoveryRequired,false);
  } finally { base.close(); }
});

test("ACK cannot skip or acknowledge a Tick that was not sent",()=>{
  const storage=new SqliteStorage();
  try {
    const journal=new TickJournal(storage); journal.beginUpstreamSession();
    const event=journal.appendTick(tick()); assert.equal(event.accepted,true); if(!event.accepted)return;
    const protocol=new TickDeliveryProtocol(journal),socket=new FakeSocket();
    protocol.initializeSocket(socket); protocol.handleMessage(socket,resume());
    protocol.handleMessage(socket,{type:"ack",protocolVersion:1,symbol:"XAUUSD",sequence:2,streamEpoch:1,eventId:"not-sent"});
    assert.equal(socket.messages.at(-1)?.code,"ack_for_unsent_tick");
    protocol.handleMessage(socket,{type:"ack",protocolVersion:1,symbol:"XAUUSD",sequence:1,streamEpoch:1,eventId:event.event.eventId});
    assert.equal(journal.getCursor("XAUUSD").ackedSequence,1);
  } finally { storage.close(); }
});

test("recovery-required symbol is isolated while healthy symbols complete resume",()=>{
  const storage=new SqliteStorage();
  try {
    const journal=new TickJournal(storage); journal.beginUpstreamSession();
    journal.appendTick(tick()); journal.markRecoveryRequired("XAUUSD","test_gap");
    const protocol=new TickDeliveryProtocol(journal),socket=new FakeSocket();
    protocol.initializeSocket(socket); protocol.handleMessage(socket,resume());
    assert.equal(socket.messages.some(m=>m.type==="recovery_required"&&m.symbol==="XAUUSD"),true);
    assert.equal(socket.messages.some(m=>m.type==="replay_complete"&&m.symbol==="BTCUSD"),true);
    assert.equal(socket.messages.some(m=>m.type==="tick_event"&&m.symbol==="XAUUSD"),false);
  } finally { storage.close(); }
});


test("journal outage recovery replays accepted prefix then remains blocked",()=>{
  const storage=new SqliteStorage();
  try {
    const journal=new TickJournal(storage);
    journal.beginUpstreamSession();
    const event=journal.appendTick(tick());
    assert.equal(event.accepted,true);
    if(!event.accepted)return;
    journal.markRecoveryRequired("XAUUSD","tick_journal_state_unavailable");
    const protocol=new TickDeliveryProtocol(journal);
    const socket=new FakeSocket();
    protocol.initializeSocket(socket);
    protocol.handleMessage(socket,resume());
    assert.equal(socket.messages.some(m=>m.type==="tick_event"&&m.eventId===event.event.eventId),true);
    protocol.handleMessage(socket,{
      type:"ack",protocolVersion:1,symbol:"XAUUSD",sequence:1,
      streamEpoch:1,eventId:event.event.eventId,
    });
    const xau=socket.messages.filter(m=>m.symbol==="XAUUSD");
    assert.equal(xau.find(m=>m.type==="replay_complete")?.recoveryRequired,true);
    assert.equal(xau.at(-1)?.type,"recovery_required");
    assert.equal(journal.getCursor("XAUUSD").recoveryRequired,true);
  } finally { storage.close(); }
});

test("retention gap discovered during resume is not replayed as a safe prefix",()=>{
  const storage=new SqliteStorage();
  try {
    const journal=new TickJournal(storage);
    journal.beginUpstreamSession();
    journal.appendTick(tick());
    journal.appendTick(tick());
    journal.markRecoveryRequired("XAUUSD","upstream_feed_disconnected");
    storage.sql.exec("DELETE FROM tick_events WHERE symbol=? AND sequence=?","XAUUSD",1);
    const protocol=new TickDeliveryProtocol(journal);
    const socket=new FakeSocket();
    protocol.initializeSocket(socket);
    protocol.handleMessage(socket,resume());
    assert.equal(socket.messages.some(m=>m.type==="tick_event"&&m.symbol==="XAUUSD"),false);
    assert.equal(socket.messages.find(m=>m.type==="recovery_required"&&m.symbol==="XAUUSD")?.reason,"worker_retention_gap");
  } finally { storage.close(); }
});

test("upstream interruption replays accepted events before requiring recovery",()=>{
  const storage=new SqliteStorage();
  try {
    let n=0; const journal=new TickJournal(storage,{eventIdFactory:()=>`evt-${++n}`});
    journal.beginUpstreamSession();
    const first=journal.appendTick(tick()),second=journal.appendTick(tick());
    assert.equal(first.accepted,true); assert.equal(second.accepted,true);
    if(!first.accepted||!second.accepted)return;
    journal.markUpstreamDisconnected();
    const protocol=new TickDeliveryProtocol(journal,8),socket=new FakeSocket();
    protocol.initializeSocket(socket); protocol.handleMessage(socket,resume());
    assert.deepEqual(socket.messages.filter(m=>m.type==="tick_event").map(m=>m.sequence),[1,2]);
    assert.equal(socket.messages.some(m=>m.type==="recovery_required"&&m.symbol==="XAUUSD"),false);
    protocol.handleMessage(socket,{type:"ack",protocolVersion:1,symbol:"XAUUSD",sequence:1,streamEpoch:1,eventId:first.event.eventId});
    protocol.handleMessage(socket,{type:"ack",protocolVersion:1,symbol:"XAUUSD",sequence:2,streamEpoch:1,eventId:second.event.eventId});
    const xau=socket.messages.filter(m=>m.symbol==="XAUUSD");
    assert.equal(xau.find(m=>m.type==="replay_complete")?.recoveryRequired,true);
    assert.equal(xau.at(-1)?.type,"recovery_required");
    assert.equal(journal.appendTick(tick()).accepted,false);
  } finally { storage.close(); }
});


test("retention ceiling replays accepted prefix before recovery lock",()=>{
  const storage=new SqliteStorage();
  try {
    let n=0;
    const journal=new TickJournal(storage,{maxUnackedTicksPerSymbol:1,eventIdFactory:()=>`evt-${++n}`});
    journal.beginUpstreamSession();
    const accepted=journal.appendTick(tick());
    const dropped=journal.appendTick(tick());
    assert.equal(accepted.accepted,true); assert.equal(dropped.accepted,false);
    if(!accepted.accepted)return;
    const protocol=new TickDeliveryProtocol(journal,8),socket=new FakeSocket();
    protocol.initializeSocket(socket); protocol.handleMessage(socket,resume());
    assert.deepEqual(socket.messages.filter(m=>m.type==="tick_event"&&m.symbol==="XAUUSD").map(m=>m.sequence),[1]);
    protocol.handleMessage(socket,{type:"ack",protocolVersion:1,symbol:"XAUUSD",sequence:1,streamEpoch:1,eventId:accepted.event.eventId});
    const xau=socket.messages.filter(m=>m.symbol==="XAUUSD");
    assert.equal(xau.find(m=>m.type==="replay_complete")?.recoveryRequired,true);
    assert.equal(xau.at(-1)?.type,"recovery_required");
    assert.equal(journal.appendTick(tick()).accepted,false);
  } finally { storage.close(); }
});


test("upstream reconnect does not request resume before initial handshake",()=>{
  const storage=new SqliteStorage();
  try {
    const journal=new TickJournal(storage);
    const protocol=new TickDeliveryProtocol(journal);
    const socket=new FakeSocket();
    protocol.initializeSocket(socket);
    protocol.requestResumeAfterUpstreamReconnect(socket);
    assert.equal(socket.messages.some(m=>m.type==="resume_required"),false);
  } finally { storage.close(); }
});

import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { PRICE_SYMBOLS, TickJournal, TickJournalError, type TickJournalStorage, type TickInput } from "../src/tick_journal.ts";

class NodeSqlStorage implements TickJournalStorage {
  readonly sql: TickJournalStorage["sql"];
  readonly db: DatabaseSync;
  constructor(db = new DatabaseSync(":memory:")) {
    this.db = db;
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
const tick=(symbol:TickInput["symbol"]="XAUUSD"):TickInput=>({
  symbol,bid:2000.1,ask:2000.3,mid:2000.2,
  timestamp:"2026-12-07T00:00:00.000Z",receivedAt:"2026-12-07T00:00:00.120Z",
  source:"BiQuote",marketState:"open",
});
function setup(storage=new NodeSqlStorage(),opts:ConstructorParameters<typeof TickJournal>[1]={}) {
  let n=0; return {journal:new TickJournal(storage,{eventIdFactory:()=>`evt-${++n}`,...opts}),storage};
}

test("per-symbol sequences and stream epoch are durable",()=>{
  const {journal,storage}=setup();
  try {
    assert.equal(journal.beginUpstreamSession(),1);
    const a=journal.appendTick(tick()),b=journal.appendTick(tick()),c=journal.appendTick(tick("BTCUSD"));
    assert.equal(a.accepted && a.event.sequence,1);
    assert.equal(b.accepted && b.event.sequence,2);
    assert.equal(c.accepted && c.event.sequence,1);
    assert.equal(a.accepted && a.event.streamEpoch,1);
  } finally { storage.close(); }
});

test("ACK is contiguous, duplicate-safe, and prunes acknowledged rows",()=>{
  const {journal,storage}=setup();
  try {
    journal.beginUpstreamSession();
    const a=journal.appendTick(tick()),b=journal.appendTick(tick());
    assert.equal(a.accepted,true); assert.equal(b.accepted,true);
    if(!a.accepted||!b.accepted)return;
    assert.throws(()=>journal.acknowledge({symbol:"XAUUSD",sequence:2,streamEpoch:1,eventId:b.event.eventId}),
      (e:unknown)=>e instanceof TickJournalError && e.code==="ack_non_contiguous");
    assert.equal(journal.acknowledge({symbol:"XAUUSD",sequence:1,streamEpoch:1,eventId:a.event.eventId}).duplicate,false);
    assert.equal(journal.acknowledge({symbol:"XAUUSD",sequence:1,streamEpoch:1,eventId:a.event.eventId}).duplicate,true);
    assert.equal(journal.acknowledge({symbol:"XAUUSD",sequence:2,streamEpoch:1,eventId:b.event.eventId}).acknowledgedSequence,2);
    assert.equal(journal.getUnackedCount("XAUUSD"),0);
  } finally { storage.close(); }
});

test("invalid ACK identity persists recovery-required state",()=>{
  const {journal,storage}=setup();
  try {
    journal.beginUpstreamSession();
    const event=journal.appendTick(tick());
    assert.equal(event.accepted,true);
    if(!event.accepted)return;
    assert.throws(
      ()=>journal.acknowledge({
        symbol:"XAUUSD",sequence:1,streamEpoch:1,eventId:"wrong-event-id",
      }),
      (error:unknown)=>error instanceof TickJournalError &&
        error.code==="acknowledged_event_identity_mismatch",
    );
    assert.equal(journal.getCursor("XAUUSD").recoveryRequired,true);
    const reopened=new TickJournal(storage);
    assert.equal(reopened.getCursor("XAUUSD").recoveryRequired,true);
    assert.equal(reopened.getCursor("XAUUSD").recoveryReason,"acknowledged_event_identity_mismatch");
    assert.equal(reopened.getUnackedCount("XAUUSD"),1);
  } finally { storage.close(); }
});

test("missing ACK event persists recovery-required state",()=>{
  const {journal,storage}=setup();
  try {
    journal.beginUpstreamSession();
    const event=journal.appendTick(tick());
    assert.equal(event.accepted,true);
    if(!event.accepted)return;
    storage.sql.exec("DELETE FROM tick_events WHERE symbol=? AND sequence=?","XAUUSD",1);
    assert.throws(
      ()=>journal.acknowledge({
        symbol:"XAUUSD",sequence:1,streamEpoch:1,eventId:event.event.eventId,
      }),
      (error:unknown)=>error instanceof TickJournalError &&
        error.code==="acknowledged_event_missing",
    );
    assert.equal(new TickJournal(storage).getCursor("XAUUSD").recoveryRequired,true);
  } finally { storage.close(); }
});

test("resume reconciles a lost ACK using Engine durable cursor",()=>{
  const {journal,storage}=setup();
  try {
    journal.beginUpstreamSession(); journal.appendTick(tick()); journal.appendTick(tick());
    const state=journal.reconcileResume("XAUUSD",{sequence:1,streamEpoch:1});
    assert.equal(state.acknowledgedSequence,1); assert.equal(state.highWatermark,2);
    assert.equal(state.earliestRetainedSequence,2); assert.equal(state.recoveryRequired,false);
    assert.deepEqual(journal.listEvents("XAUUSD",1,2,10).map(e=>e.sequence),[2]);
  } finally { storage.close(); }
});

test("newly detected retention gap overrides an earlier replayable recovery reason",()=>{
  const {journal,storage}=setup();
  try {
    journal.beginUpstreamSession();
    journal.appendTick(tick());
    journal.appendTick(tick());
    journal.markRecoveryRequired("XAUUSD","upstream_feed_disconnected");
    storage.sql.exec("DELETE FROM tick_events WHERE symbol=? AND sequence=?","XAUUSD",1);
    const state=journal.reconcileResume("XAUUSD",{sequence:0,streamEpoch:0});
    assert.equal(state.recoveryRequired,true);
    assert.equal(state.recoveryReason,"worker_retention_gap");
  } finally { storage.close(); }
});

test("resume detects cursor rollback and retained sequence gaps",()=>{
  const a=setup();
  try {
    a.journal.beginUpstreamSession(); const e=a.journal.appendTick(tick());
    assert.equal(e.accepted,true); if(!e.accepted)return;
    a.journal.acknowledge({symbol:"XAUUSD",sequence:1,streamEpoch:1,eventId:e.event.eventId});
    const behind=a.journal.reconcileResume("XAUUSD",{sequence:0,streamEpoch:0});
    assert.equal(behind.recoveryRequired,true);
    assert.equal(behind.recoveryReason,"engine_cursor_behind_worker_ack");
  } finally { a.storage.close(); }
  const b=setup();
  try {
    b.journal.beginUpstreamSession(); b.journal.appendTick(tick()); b.journal.appendTick(tick());
    b.storage.sql.exec("DELETE FROM tick_events WHERE symbol=? AND sequence=?","XAUUSD",1);
    const gap=b.journal.reconcileResume("XAUUSD",{sequence:0,streamEpoch:0});
    assert.equal(gap.recoveryRequired,true); assert.equal(gap.recoveryReason,"worker_retention_gap");
  } finally { b.storage.close(); }
});

test("retention ceiling isolates only the saturated symbol",()=>{
  const {journal,storage}=setup(undefined,{maxUnackedTicksPerSymbol:1});
  try {
    journal.beginUpstreamSession();
    assert.equal(journal.appendTick(tick("XAUUSD")).accepted,true);
    assert.equal(journal.appendTick(tick("XAUUSD")).accepted,false);
    assert.equal(journal.appendTick(tick("BTCUSD")).accepted,true);
    assert.equal(journal.getCursor("XAUUSD").recoveryRequired,true);
    assert.equal(journal.getCursor("BTCUSD").recoveryRequired,false);
  } finally { storage.close(); }
});

test("upstream disconnect and unclean restart remain recovery-required",()=>{
  const a=setup();
  try {
    a.journal.beginUpstreamSession(); a.journal.appendTick(tick());
    assert.equal(a.journal.markUpstreamDisconnected(),true);
    for (const symbol of PRICE_SYMBOLS) {
      assert.equal(a.journal.getCursor(symbol).recoveryRequired,true);
    }
    a.journal.beginUpstreamSession();
    assert.equal(a.journal.appendTick(tick()).accepted,false);
    assert.equal(a.journal.appendTick(tick("BTCUSD")).accepted,false);
  } finally { a.storage.close(); }
  const b=setup();
  try {
    b.journal.beginUpstreamSession(); b.journal.appendTick(tick());
    const restarted=new TickJournal(b.storage,{eventIdFactory:()=>"restart"});
    restarted.beginUpstreamSession();
    for (const symbol of PRICE_SYMBOLS) {
      assert.equal(restarted.getCursor(symbol).recoveryRequired,true);
      assert.equal(restarted.getCursor(symbol).recoveryReason,"worker_restart_during_active_feed");
    }
  } finally { b.storage.close(); }
});

test("event ID generation failure marks the symbol recovery-required",()=>{
  const storage=new NodeSqlStorage();
  try {
    const journal=new TickJournal(storage,{eventIdFactory:()=>{throw new Error("uuid_unavailable");}});
    journal.beginUpstreamSession();
    const result=journal.appendTick(tick());
    assert.equal(result.accepted,false);
    if(result.accepted)return;
    assert.equal(result.reason,"durable_tick_append_failed");
    assert.equal(journal.getCursor("XAUUSD").recoveryRequired,true);
    assert.equal(journal.getUnackedCount("XAUUSD"),0);
  } finally { storage.close(); }
});

test("durable append failure marks the symbol recovery-required",()=>{
  const base=new NodeSqlStorage(); const initial=new TickJournal(base); initial.beginUpstreamSession();
  let fail=true;
  const faulty:TickJournalStorage={
    sql:{exec:(query,...values)=>{
      if(fail&&query.includes("INSERT INTO tick_events")){fail=false;throw new Error("storage_full");}
      return base.sql.exec(query,...values);
    }},
    transactionSync:(fn)=>base.transactionSync(fn),
  };
  const journal=new TickJournal(faulty);
  try {
    const result=journal.appendTick(tick());
    assert.equal(result.accepted,false); assert.equal(result.recoveryRequired,true);
    assert.equal(journal.getCursor("XAUUSD").recoveryRequired,true);
    assert.equal(journal.getCursor("XAUUSD").recoveryReason,"durable_tick_append_failed");
    assert.equal(journal.getUnackedCount("XAUUSD"),0);
  } finally { base.close(); }
});

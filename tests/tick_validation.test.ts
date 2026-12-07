import assert from "node:assert/strict";
import test from "node:test";
import { normalizeTickFields } from "../src/tick_validation.ts";

const receivedAt = "2026-12-07T00:00:00.120Z";

test("preserves a valid BiQuote bid ask mid and timezone-aware timestamp",()=>{
  assert.deepEqual(normalizeTickFields({
    bid:2000.1,ask:2000.3,mid:2000.2,
    timestamp:"2026-12-07T00:00:00.000Z",receivedAt,
  }),{
    bid:2000.1,ask:2000.3,mid:2000.2,
    timestamp:"2026-12-07T00:00:00.000Z",
  });
});

test("replaces missing or out-of-spread mid with a valid midpoint",()=>{
  for(const mid of [undefined,null,0,5000,"not-a-number"]){
    const normalized=normalizeTickFields({
      bid:2000.1,ask:2000.3,mid,timestamp:"2026-12-07T00:00:00.000Z",receivedAt,
    });
    assert.ok(normalized && Math.abs(normalized.mid - 2000.2) < 1e-10);
  }
});

test("replaces invalid or timezone-free source timestamp with Worker receive time",()=>{
  for(const timestamp of [undefined,"invalid","2026-12-07T00:00:00"]){
    const normalized=normalizeTickFields({
      bid:2000.1,ask:2000.3,mid:2000.2,timestamp,receivedAt,
    });
    assert.equal(normalized?.timestamp,receivedAt);
  }
});

test("rejects non-finite, non-positive, or crossed bid ask values",()=>{
  for(const [bid,ask] of [[0,1],[-1,1],[Number.NaN,1],[1,Number.POSITIVE_INFINITY],[2,1],[true,1],[1,false],["",1]]){
    assert.equal(normalizeTickFields({
      bid,ask,mid:1.5,timestamp:"2026-12-07T00:00:00.000Z",receivedAt,
    }),null);
  }
});

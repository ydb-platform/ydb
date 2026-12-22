import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createInMemoryMetricsClient} from '../client.js';
import {chartPointAt, prepareChartKitSeries, seriesStats} from '../chart.js';

const T=1700000000000;
const begin=T-2000, lastSample=T+1000, end=T+3000;

async function query(t, frontend, historyState, catalogClosed=false) {
 const savedLocation=globalThis.location, savedFetch=globalThis.fetch;
 t.after(()=>{globalThis.location=savedLocation;globalThis.fetch=savedFetch;});
 globalThis.location={href:'http://localhost/actors/metrics'};
 const line={id:15,name:'line',labels:[],fields:[{name:'sample',labels:[]}],frontend,readable:true,closed:catalogClosed};
 const catalog={lines:[line]};
 const points=[begin,lastSample].map(timestamp_ms=>({timestamp_ms,values:['7']}));
 let requests=0;
 globalThis.fetch=async url=>{
  ++requests;
  assert.equal(url.searchParams.get('line'),'15');
  const lines=historyState===null?[]:[{...historyState,points}];
  return {ok:true,json:async()=>({timestamp_ms:end,lines})};
 };
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics'});
 const result=await client.queryMany([{id:'q',metric:'sample',filters:[]}],{catalog});
 assert.equal(requests,1);
 assert.equal(result.series.length,1);
 assert.equal(result.catalog.lines[0].closed,catalogClosed);
 return result.series[0];
}

test('a step line closed after its catalog snapshot is not extended',async t=>{
 const s=await query(t,'on_change',{closed:true});
 assert.equal(s.closed,true);
 assert.equal(chartPointAt(s,lastSample).value,7);
 assert.equal(chartPointAt(s,end),null);
 assert.equal(seriesStats(s,begin,end).last,null);
 assert.equal(prepareChartKitSeries([s],begin,end).graphs[0].data.at(-1),null);
});

test('an open step line still holds the last sample',async t=>{
 const s=await query(t,'on_change',{closed:false});
 assert.equal(s.closed,false);
 assert.equal(chartPointAt(s,end).value,7);
 assert.equal(prepareChartKitSeries([s],begin,end).graphs[0].data.at(-1),7);
});

test('a raw line uses the newer closed flag without extending samples',async t=>{
 const s=await query(t,'raw',{closed:true});
 assert.equal(s.closed,true);
 assert.equal(s.step,false);
 assert.equal(s.points.length,2);
 assert.equal(prepareChartKitSeries([s],begin,end).graphs[0].data.at(-1),null);
});

test('a history row with no closed flag falls back to the catalog',async t=>{
 const s=await query(t,'on_change',{},true);
 assert.equal(s.closed,true);
 assert.equal(chartPointAt(s,end),null);
});

test('a missing history row keeps the catalog flag and has no points',async t=>{
 const s=await query(t,'on_change',null,true);
 assert.equal(s.closed,true);
 assert.deepEqual(s.points,[]);
});

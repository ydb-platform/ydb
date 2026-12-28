import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createInMemoryMetricsClient} from '../client.js';

// Counts every read of a field name: this is the work queryMany performs on the catalog.
function instrument(catalog){
 let nameReads=0;
 for(const line of catalog.lines){
  for(const field of line.fields){
   const name=field.name;Object.defineProperty(field,'name',{enumerable:true,get(){nameReads++;return name;}});
  }
 }
 return {catalog,nameReads:()=>nameReads};
}

function mockHistory(){
 globalThis.location={href:'http://localhost/actors/metrics'};
 const requested=[];
 globalThis.fetch=async url=>{requested.push(url.searchParams.get('line'));return {ok:true,json:async()=>({timestamp_ms:100,lines:[{points:[{timestamp_ms:10,values:['7']}]}]})};};
 return requested;
}

function groups(count,fieldsPerLine){
 return Array.from({length:count},(_,i)=>({id:i+1,name:'group'+(i+1),labels:[{name:'group',value:String(i+1)}],
  fields:Array.from({length:fieldsPerLine},(_,f)=>({name:'m'+f,labels:[]})),frontend:'group',readable:true}));
}

test('256 groups with 11 fields, eight metrics without filters: 64 series within 714 field name reads',async()=>{
 const requested=mockHistory();
 const {catalog,nameReads}=instrument({common_labels:[],lines:groups(256,11)});
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics'});
 const queries=Array.from({length:8},(_,i)=>({id:'q'+i,metric:'m'+i,filters:[]}));
 const {series,limited}=await client.queryMany(queries,{catalog});
 // The first query stops at its 17th match (177 names), the others at their 16th because truncation
 // is already known: 177 + 167 + 168 + 169 = 681, below the 714 of the card.
 assert.ok(nameReads()<=681);
 assert.equal(limited,true);
 assert.equal(series.length,64);
 for(let q=0;q<4;q++)assert.deepEqual(series.slice(q*16,q*16+16).map(s=>s.queryId),Array(16).fill('q'+q));
 assert.deepEqual(series.slice(0,16).map(s=>s.labelValues.at(-1).value),Array.from({length:16},(_,i)=>String(i+1)));
 assert.equal(requested.length,16);
 assert.deepEqual([...new Set(requested)].sort(),Array.from({length:16},(_,i)=>String(i+1)).sort());
});

test('64 groups with 11 fields: no more field name reads than with 256 groups',async()=>{
 mockHistory();
 const {catalog,nameReads}=instrument({common_labels:[],lines:groups(64,11)});
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics'});
 const queries=Array.from({length:8},(_,i)=>({id:'q'+i,metric:'m'+i,filters:[]}));
 const {series,limited}=await client.queryMany(queries,{catalog});
 assert.ok(nameReads()<=681);
 assert.equal(series.length,64);
 assert.equal(limited,true);
});

test('exactly 64 series without a further match are not truncated',async()=>{
 const requested=mockHistory();
 // Four queries, 16 distinct matches each; the fifth query matches nothing.
 const lines=Array.from({length:64},(_,i)=>({id:i+1,name:'line'+(i+1),labels:[],fields:[{name:'m'+Math.floor(i/16),labels:[]}],frontend:'group',readable:true}));
 const {catalog,nameReads}=instrument({common_labels:[],lines});
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics'});
 const queries=[...Array.from({length:4},(_,i)=>({id:'q'+i,metric:'m'+i,filters:[]})),{id:'q4',metric:'none',filters:[]}];
 const {series,limited}=await client.queryMany(queries,{catalog});
 assert.equal(series.length,64);
 assert.equal(limited,false);
 assert.deepEqual(series.map(s=>s.queryId),Array.from({length:64},(_,i)=>'q'+Math.min(Math.floor(i/16),3)));
 // The remaining query is checked for matches because truncation is not known yet.
 assert.ok(nameReads()>64);
 assert.equal(requested.length,64);
});

test('a match after 64 series is reported even behind an empty query',async()=>{
 const requested=mockHistory();
 // Queries q0..q3 match 16 lines each (64 series), q4 matches nothing, q5 matches one more line.
 const lines=Array.from({length:65},(_,i)=>({id:i+1,name:'line'+(i+1),labels:[],fields:[{name:'m'+Math.min(Math.floor(i/16),4),labels:[]}],frontend:'group',readable:true}));
 const {catalog}=instrument({common_labels:[],lines});
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics'});
 const queries=[{id:'q0',metric:'m0',filters:[]},{id:'q1',metric:'m1',filters:[]},{id:'q2',metric:'m2',filters:[]},{id:'q3',metric:'m3',filters:[]},{id:'q4',metric:'none',filters:[]},{id:'q5',metric:'m4',filters:[]}];
 const {series,limited}=await client.queryMany(queries,{catalog});
 assert.equal(series.length,64);
 assert.equal(limited,true);
 assert.deepEqual(series.map(s=>s.labelValues),Array.from({length:64},()=>[]));
 assert.deepEqual(series.slice(0,16).map(s=>s.name),Array.from({length:16},(_,i)=>'line'+(i+1)));
 assert.deepEqual(series.slice(48,64).map(s=>s.name),Array.from({length:16},(_,i)=>'line'+(i+49)));
 // The 65th line is not fetched: its series is dropped by the limit.
 assert.equal(requested.length,64);
 assert.ok(!requested.includes('65'));
});

test('a 17th match inside one query marks it as truncated',async()=>{
 mockHistory();
 const lines=Array.from({length:20},(_,i)=>({id:i+1,name:'line'+(i+1),labels:[],fields:[{name:'cpu',labels:[]}],frontend:'group',readable:true}));
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics'});
 const {series,limited}=await client.queryMany([{id:'q0',metric:'cpu',filters:[]}],{catalog:{common_labels:[],lines}});
 assert.equal(series.length,16);
 assert.equal(limited,true);
});

test('a query behind 64 collected series stops at its first extra match',async()=>{
 const requested=mockHistory();
 // 256 groups with one field each: the first 16 hold cpu, the rest hold other.
 const lines=Array.from({length:256},(_,i)=>({id:i+1,name:'group'+(i+1),labels:[],fields:[{name:i<16?'cpu':'other',labels:[]}],frontend:'group',readable:true}));
 const {catalog,nameReads}=instrument({common_labels:[],lines});
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics'});
 const queries=Array.from({length:5},(_,i)=>({id:'q'+i,metric:'cpu',filters:[]}));
 const {series,limited}=await client.queryMany(queries,{catalog});
 // Four queries read all 256 names each looking for a 17th match; the fifth stops at the first one.
 assert.ok(nameReads()<=1025);
 assert.equal(series.length,64);
 assert.equal(limited,true);
 assert.equal(requested.length,16);
});

test('a query stops filling the window when truncation is already known',async()=>{
 const requested=mockHistory();
 // 256 groups with one field each: 16 a, 17 b, the rest c. The first query (b) reports truncation,
 // so the following a queries stop at their 16th match instead of scanning all 256 groups.
 const lines=Array.from({length:256},(_,i)=>({id:i+1,name:'group'+(i+1),labels:[],fields:[{name:i<16?'a':i<33?'b':'c',labels:[]}],frontend:'group',readable:true}));
 const {catalog,nameReads}=instrument({common_labels:[],lines});
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics'});
 const {series,limited}=await client.queryMany([{id:'b',metric:'b',filters:[]},{id:'a1',metric:'a',filters:[]},{id:'a2',metric:'a',filters:[]},{id:'a3',metric:'a',filters:[]}],{catalog});
 assert.equal(limited,true);
 assert.equal(series.length,64);
 assert.deepEqual(series.map(s=>s.queryId),[...Array(16).fill('b'),...Array(16).fill('a1'),...Array(16).fill('a2'),...Array(16).fill('a3')]);
 // b: 16 matches + the 17th one that marks truncation; each a query: 16 matches and stop.
 assert.ok(nameReads()<=33+16*3);
 assert.equal(requested.length,32);
});

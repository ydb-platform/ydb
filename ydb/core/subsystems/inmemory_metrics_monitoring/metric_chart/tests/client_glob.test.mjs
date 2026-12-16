import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createInMemoryMetricsClient, parseQuery, queryMatches} from '../client.js';

for (const value of ['*prod', '**prod', 'prod', '']) {
 const labels=[{name:'env',value}];
 test(`wildcard star matches env=${JSON.stringify(value)}`,()=>{
  const {filters}=parseQuery('cpu{env="*"}');
  assert.equal(queryMatches(labels,filters),true);
 });
 test(`negated wildcard star excludes env=${JSON.stringify(value)}`,()=>{
  const {filters}=parseQuery('cpu{env!="*"}');
  assert.equal(queryMatches(labels,filters),false);
 });
}

test('a trailing wildcard also matches a literal star at the start of its suffix',()=>{
 const {filters}=parseQuery('cpu{env="db*"}');
 assert.equal(queryMatches([{name:'env',value:'db*prod'}],filters),true);
});

test('exact match and missing labels retain their semantics',()=>{
 const labels=[{name:'env',value:'*prod'}];
 const matches=(query, input=labels)=>queryMatches(input,parseQuery(query).filters);
 assert.equal(matches('cpu{env=="*"}'),false);
 assert.equal(matches('cpu{env!=="*"}'),true);
 assert.equal(matches('cpu{env=="*prod"}'),true);
 assert.equal(matches('cpu{env="*"}',[]),false);
 assert.equal(matches('cpu{env!="*"}',[]),true);
});
test('queryMany applies wildcard and negated wildcard before fetching history',async t=>{
 const savedFetch=globalThis.fetch, savedLocation=globalThis.location;
 t.after(()=>{globalThis.fetch=savedFetch;if(savedLocation===undefined)delete globalThis.location;else globalThis.location=savedLocation;});
 let requests=0;
 globalThis.fetch=async url=>{
  requests++;
  assert.equal(url.searchParams.get('line'),'15');
  return {ok:true,json:async()=>({timestamp_ms:100,lines:[{points:[{timestamp_ms:10,values:['42']}]}]})};
 };
 globalThis.location={href:'http://localhost/actors/metrics'};
 const catalog={common_labels:[],lines:[{id:15,name:'users',labels:[{name:'pool',value:'*prod'}],
  fields:[{name:'user.load',labels:[]}],frontend:'group',readable:true}]};
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics'});
 const query=source=>client.queryMany([{id:'a',...parseQuery(source)}],{catalog});

 const excluded=await query('user.load{pool!="*"}');
 assert.equal(requests,0);
 assert.deepEqual(excluded.series,[]);

 const included=await query('user.load{pool="*"}');
 assert.equal(requests,1);
 assert.equal(included.series.length,1);
 assert.equal(included.series[0].points[0].value,42);
});

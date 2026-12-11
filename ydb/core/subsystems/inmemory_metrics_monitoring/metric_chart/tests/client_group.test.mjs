import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createInMemoryMetricsClient,formatQuery,parseQuery,metricMatcher} from '../client.js';
test('same metric in different participants remains separate and filters by participant labels',async()=>{
 globalThis.location={href:'http://localhost/actors/metrics'};
 const fields=['System','User'].map(pool=>({name:'cpu',labels:[{name:'pool',value:pool}]}));
 const catalog={common_labels:[],lines:[{id:1,name:'pools',labels:[],fields,frontend:'group',readable:true}]};
 let requests=0;globalThis.fetch=async()=>{requests++;return {ok:true,json:async()=>({timestamp_ms:100,lines:[{points:[{timestamp_ms:10,values:['1.23','0.57']}]}]})};};
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics'});
 const all=await client.queryMany([{id:'a',metric:'cpu',filters:[]}],{catalog});
 assert.equal(all.series.length,2);assert.notEqual(all.series[0].key,all.series[1].key);
 assert.equal(all.series[0].points[0].raw,'1.23');assert.equal(all.series[1].points[0].raw,'0.57');assert.equal(requests,1);
 const user=await client.queryMany([{id:'a',metric:'cpu',filters:[{label:'pool',op:'==',value:'User'}]}],{catalog});
 assert.equal(user.series.length,1);assert.equal(user.series[0].points[0].raw,'0.57');
});

test('counter names round-trip through the query editor',()=>{
 for(const metric of ['monium.tx_proxy/Allocations','monium.read-latency','monium.Read latency (ms)']){
  const query={metric,filters:[{label:'pool',op:'==',value:'User'}]};
  assert.deepEqual(parseQuery(formatQuery(query)),query);
 }
});

test('service queries select sensors by label and old sensor names still resolve',()=>{
 const field=(service,sensor,extra=[])=>({name:'monium.'+service,labels:[
  {name:'counters',value:service},{name:'sensor',value:sensor},...extra]});
 const fields=[field('utils','tx_proxy/Allocations'),field('other','tx_proxy/Allocations'),
  field('utils','latency',[{name:'histogram_type',value:'rate'},{name:'upper_bound',value:'10'}])];
 const lines=[{fields}];
 assert.deepEqual(fields.filter(metricMatcher('monium.utils',lines)),[fields[0],fields[2]]);
 assert.deepEqual(fields.filter(metricMatcher('monium.tx_proxy/Allocations',lines)),fields.slice(0,2));
 assert.deepEqual(fields.filter(metricMatcher('monium.histogram_rate.latency',lines)),[fields[2]]);
 assert.deepEqual(parseQuery('monium.utils{"sensor"=="tx_proxy/Allocations"}'),
  {metric:'monium.utils',filters:[{label:'sensor',op:'==',value:'tx_proxy/Allocations'}]});
});

test('display limit applies to live labeled series and their history spans storage pages',async()=>{
 globalThis.location={href:'http://localhost/actors/metrics'};
 const field=id=>({name:'monium.utils',labels:[{name:'sensor',value:'ElapsedMicrosecByActivity'},{name:'activity',value:String(id)}]});
 const page=(id,fields,closedAt)=>({id,name:'monium.page.'+id,fields,labels:[],frontend:'group',readable:true,closed:closedAt!==undefined,closed_at_ms:closedAt});
 const indices=Array.from({length:16},(_,i)=>i);
 const lines=[page(1,[field(0)],5000),page(2,indices.map(i=>field(i+100)),20000),
  page(3,[field(1),field(0)],45000),page(4,[field(0),field(1),...indices.slice(2).map(field)])];
 const data={3:[[15000,['21','11']],[30000,['22','12']]],4:[[30000,['13','23']],[60000,['14','24']]]};
 const seen=[];globalThis.fetch=async url=>{
  const id=Number(url.searchParams.get('line'));seen.push(id);
  return {ok:true,json:async()=>({timestamp_ms:65000,lines:[{points:data[id].map(([timestamp_ms,values])=>({timestamp_ms,values:id===4?[...values,...indices.slice(2).map(String)]:values}))}]})};
 };
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics'});
 const {series,limited}=await client.queryMany([{id:'A',metric:'monium.utils',filters:[]}],{catalog:{begin_ms:10000,timestamp_ms:65000,lines}});
 assert.equal(series.length,16);assert.ok(limited);assert.deepEqual(seen.sort(),[3,4]);
 assert.deepEqual(series[0].points.map(p=>p.value),[11,13,null,14]);
 assert.deepEqual(series[1].points.map(p=>p.value),[21,23,null,24]);
 assert.equal(series[0].closed,false);
});

test('pool histories select the requested pool across a node restart',async()=>{
 globalThis.location={href:'http://localhost/actors/metrics'};
 const metric='inmemory_metrics.pool.used_chunks';
 const line=(id,pool,closed)=>({id,name:'inmemory_metrics.pool.stats',fields:[{name:metric,labels:[]}],
  labels:[{name:'pool',value:pool}],closed,closed_at_ms:2000,frontend:'group',readable:true});
 const catalog={begin_ms:0,timestamp_ms:60000,lines:[line(1,'system',true),line(2,'default',false),line(3,'system',false)]};
 const requested=[];
 globalThis.fetch=async url=>{
  const id=Number(url.searchParams.get('line'));requested.push(id);
  return {ok:true,json:async()=>({timestamp_ms:60000,lines:[{points:[{timestamp_ms:id===1?1500:55000,values:[id]}]}]})};
 };
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics?page=pool&pool=system'});
 const {series}=await client.queryMany([{id:'A',metric,filters:[{label:'pool',op:'==',value:'system'}]}],{catalog});
 assert.deepEqual(requested,[1,3]);
 assert.equal(series.length,1);
 assert.deepEqual(series[0].points.map(point=>point.value),[1,3]);
});

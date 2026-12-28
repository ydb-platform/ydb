import {test} from 'node:test';
import assert from 'node:assert/strict';
import {prepareChartKitSeries} from '../chart.js';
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
  labels:[{name:'pool',value:pool}],closed,closed_at_ms:2000,frontend:'on_change',readable:true});
 const catalog={begin_ms:0,timestamp_ms:60000,lines:[line(1,'system',true),line(2,'default',false),line(3,'system',false)]};
 const requested=[];
 globalThis.fetch=async url=>{
  const id=Number(url.searchParams.get('line'));requested.push(id);
  return {ok:true,json:async()=>({timestamp_ms:60000,lines:[{...catalog.lines.find(line=>line.id===id),points:[{timestamp_ms:id===1?1500:55000,values:[id]}]}]})};
 };
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics?page=pool&pool=system'});
 const {series}=await client.queryMany([{id:'A',metric,filters:[{label:'pool',op:'==',value:'system'}]}],{catalog});
 assert.deepEqual(requested,[1,3]);
 assert.equal(series.length,1);
 assert.deepEqual(series[0].points.map(p=>[p.time,p.value]),[[1500,1],[2001,null],[55000,3]]);
 const valueAt=t=>prepareChartKitSeries(series,t,t+1).graphs[0].data[1];
 assert.equal(valueAt(2000),1);
 assert.equal(valueAt(6000),null);
 assert.equal(valueAt(59000),3);
});


test('overlapping writer lifetimes keep their coverage through quiet periods',async()=>{
 globalThis.location={href:'http://localhost/actors/metrics'};
 const metric='inmemory_metrics.lines';
 const lines=[[1,1000,30000],[2,2000,5000],[3,20000,32000],[4,40000,null]].map(([id,start,end])=>({
  id,name:metric,fields:[{name:metric,labels:[]}],labels:[],frontend:'on_change',closed:end!==null,
  closed_at_ms:end,points:[{timestamp_ms:start,values:[id]}]
 }));
 globalThis.fetch=async url=>({ok:true,json:async()=>({timestamp_ms:50000,lines:[lines[Number(url.searchParams.get('line'))-1]]})});
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics'});
 const {series}=await client.queryMany([{id:'A',metric,filters:[]}],{catalog:{begin_ms:0,timestamp_ms:50000,lines}});
 assert.deepEqual(series[0].points.filter(p=>p.value===null).map(p=>p.time),[32001]);
});

test('restart during a batch discards earlier histories and reselects from the new pool catalog',async()=>{
 globalThis.location={href:'http://localhost/actors/metrics'};
 const metric='inmemory_metrics.pool.lines',query={id:'A',metric,filters:[]};
 const line=(id,pool)=>({id,name:metric,labels:[{name:'pool',value:pool}],fields:[{name:metric,labels:[]}],frontend:'on_change'});
 const catalog=(instance_id,history_lines)=>({instance_id,begin_ms:0,timestamp_ms:100,lines:[],history_lines});
 const initial=catalog('old',[line(1,'first'),line(2,'second')]),next=catalog('new',[line(2,'first')]);
 const requests=[];
 globalThis.fetch=async url=>{
  assert.equal(url.searchParams.get('pool'),'system');
  const id=url.searchParams.get('line');requests.push(id);
  const detail={instance_id:id==='1'?'old':'new',timestamp_ms:100,lines:[{points:[{timestamp_ms:50,values:[requests.length]}]}]};
  return {ok:true,json:async()=>id?detail:next};
 };
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics?page=pool&pool=system'});
 const result=await client.queryMany([query],{catalog:initial});
 assert.equal(result.catalog,next);
 assert.deepEqual(requests,['1','2',null,'2']);
 assert.deepEqual(result.series.map(s=>[s.labels,s.points[0].value]),[['pool=first',4]]);
});

test('a second instance change fails the batch after one catalog retry',async()=>{
 globalThis.location={href:'http://localhost/actors/metrics'};
 const metric='cpu',line={id:1,name:metric,fields:[{name:metric,labels:[]}],labels:[]};
 let requests=0;
 globalThis.fetch=async()=>({ok:true,json:async()=>({instance_id:String(++requests),timestamp_ms:100,lines:[line]})});
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics'});
 await assert.rejects(client.queryMany([{id:'A',metric,filters:[]}]),/instance changed/i);
 assert.equal(requests,4);
});

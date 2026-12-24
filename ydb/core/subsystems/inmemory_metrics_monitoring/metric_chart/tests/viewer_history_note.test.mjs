import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import assert from 'node:assert/strict';
import {runInNewContext} from 'node:vm';
import {createInMemoryMetricsClient} from '../client.js';

// Keep one copy of the loaded Viewer's draw handler across successive responses.
const source=readFileSync(new URL('../../viewer.cpp',import.meta.url),'utf8');
const draw=source.slice(source.indexOf(' function draw(){'),source.indexOf(' function drawChart('));
function viewer(){
 const notes=[],node={replaceChildren(){},append(){},classList:{toggle(){}},style:{setProperty(){}}};
 const page={fixed:[10,20],charts:[],loadedQueries:[],limited:false,legend(){},updateSettingsTargets(){},drawChart(){},
  $:id=>id==='notes'?{replaceChildren:()=>{notes.length=0;},append:value=>notes.push(value)}:node,text:(_,s)=>s};
 runInNewContext(draw,page);
 globalThis.location={href:'http://localhost/actors/metrics'};
 const client=createInMemoryMetricsClient({endpoint:'/actors/metrics'});
 return async(...rows)=>{
  const catalog={lines:rows.map((_,i)=>({id:i+1,name:'line'+i,labels:[],fields:[{name:'metric',labels:[]}]}))};
  globalThis.fetch=async url=>{
   const [count,truncated]=rows[Number(url.searchParams.get('line'))-1];
   const points=Array.from({length:count},(_,i)=>({timestamp_ms:i,values:['1']}));
   return {ok:true,json:async()=>({timestamp_ms:count,lines:[{truncated,points}]})};
  };
  page.series=(await client.queryMany([{id:1,metric:'metric',filters:[]}],{catalog})).series;
  page.draw();return notes.join(' ');
 };
}
for(const counts of [[1000,65536],[65536,1000]]){
 test(`loaded Viewer follows truncated responses ${counts.join(' -> ')}`,async()=>{
  const render=viewer();
  for(const n of counts){assert.match(await render([n,true]),new RegExp(n.toLocaleString('en-US')+' points'));}
  assert.equal(await render([999,false]),'');
 });
}
test('only truncated lines participate; differing counts have no numeric warning',async()=>{
 const render=viewer();
 assert.match(await render([999,false],[1000,true],[1000,true]),/1,000 points/);
 const mixed=await render([65536,true],[1000,true]);
 assert.match(mixed,/truncated/i);assert.doesNotMatch(mixed,/\d/);
});

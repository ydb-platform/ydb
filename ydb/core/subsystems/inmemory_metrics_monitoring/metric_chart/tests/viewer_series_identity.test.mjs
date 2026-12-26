import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {runInNewContext} from 'node:vm';
import {createInMemoryMetricsClient} from '../client.js';
import {formatMetricValue,formatSeriesName,seriesStats} from '../chart.js';

const source=readFileSync(new URL('../../viewer.cpp',import.meta.url),'utf8');
function section(start,stop){
 const a=source.indexOf(start),b=source.indexOf(stop,a);
 assert.ok(a>=0&&b>a);
 return source.slice(a,b);
}
const code=section(' const text=(tag',' const client=')+
 section(' function showMetadata(data)',' function draw(){')+
 section(' async function refresh(){',' function updateSettingsTargets(')+
 section(' function loadLineSettings(){',' function storeSettings(')+
 section(" $('line-target').addEventListener", " $('root').addEventListener")+'\nthis.getVisible=visible;';
const metric='actor_system.pool.cpu_cores',now=1700000000000;
const label=(name,value)=>({name,value});
function catalogLine(id,pools,reverseLabels=false){
 const labels=[label('node','1'),label('host','n1')];
 return {id,name:'actor_system.pool',frontend:'raw',readable:true,labels:reverseLabels?labels.reverse():labels,
  fields:pools.map(pool=>{
   const labels=[label('pool',pool),label('zone','A  B')];
   return {name:metric,labels:reverseLabels?labels.reverse():labels};
  })};
}
const valueByPool={User:11,Batch:22,Other:33};
function pool(field){return field.labels.find(l=>l.name==='pool').value;}
function network(t){
 let line;
 const requests=[];
 const mock=t.mock;
 mock.method(globalThis,'fetch',async url=>{
  const id=url.searchParams.get('line');requests.push(id);
  if(id)assert.equal(id,String(line.id));
  const points=[{timestamp_ms:now,values:line.fields.map(field=>String(valueByPool[pool(field)]))}];
  return {ok:true,json:async()=>({timestamp_ms:now,lines:[id?{...line,points}:line]})};
 });
 const previous=globalThis.location;
 globalThis.location={href:'http://localhost/actors/metrics'};
 t.after(()=>{if(previous===undefined)delete globalThis.location;else globalThis.location=previous;});
 return {client:createInMemoryMetricsClient({endpoint:'/actors/metrics'}),requests,set(next){line=next;}};
}
function viewer(net){
 const nodes=new Map();
 const element=()=>({value:'',children:[],style:{},dataset:{},checked:false,
  setAttribute(name,value){this[name]=value;},removeAttribute(name){delete this[name];},checkValidity:()=>true,
  addEventListener(type,handler){this[type]=handler;},
  append(...children){for(const node of children)node.parentElement=this;this.children.push(...children);},
  prepend(node){node.parentElement=this;this.children.unshift(node);},replaceChildren(){this.children=[];},
  after(...nodes){const parent=this.parentElement;for(const node of nodes)node.parentElement=parent;parent.children.splice(parent.children.indexOf(this)+1,0,...nodes);},
  remove(){const siblings=this.parentElement.children;siblings.splice(siblings.indexOf(this),1);},
  querySelectorAll(selector){
   if(selector==='.imm-label-heading')return this.children.filter(node=>node.className==='imm-label-heading');
   assert.equal(selector,'button[data-sort]');
   return this.children.flatMap(node=>node.children).filter(node=>node.dataset.sort);
  },
 });
 const $=id=>{if(!nodes.has(id))nodes.set(id,element());return nodes.get(id);};
 const settingsFor=()=>({legend:true,type:'line',format:'{label:pool}'});
 const state={$,client:net.client,series:[],begin:now-1000,end:now,sort:'name',direction:1,version:0,timer:null,controller:null,fixed:null,
  limited:false,lastToggle:null,hidden:new Set(),lineSettings:new Map(),editors:[],
  appliedQueries:[{id:1,metric,filters:[]}],settingsFor,AbortController,clearTimeout,formatMetricValue,formatSeriesName,seriesStats,
  document:{createElement:element},draw(){state.legend();}};
 element().append($('series-heading'));
 $('period').value=300;
 runInNewContext(code,state);
 function row(p){return state.getVisible().find(s=>s.labelValues.some(l=>l.name==='pool'&&l.value===p));}
 function check(p){return $('legend').children.find(r=>r.children[1].textContent===row(p)?.display)?.children[0].children[0];}
 return {refresh:()=>state.refresh(),row,visible:p=>check(p).checked,
  rename(p,name){$('line-target').value=row(p).key;$('line-target').change();$('line-format').value=name;$('line-format').input();},
  hide(p){const box=check(p);box.checked=false;box.click({shiftKey:false});},
 };
}

test('Viewer keeps User name and Batch visibility through reordered fields and a new line ID',async t=>{
 const net=network(t),view=viewer(net);
 net.set(catalogLine(15,['User','Batch']));await view.refresh();
 view.rename('User','User CPU');view.hide('Batch');
 net.set(catalogLine(16,['Batch','User']));await view.refresh();
 assert.equal(view.row('User').display,'User CPU');assert.equal(view.row('Batch').display,'Batch');
 assert.equal(view.visible('User'),true);assert.equal(view.visible('Batch'),false);
 assert.equal(view.row('User').points[0].value,11);assert.equal(view.row('Batch').points[0].value,22);
 await view.refresh();
 assert.equal(view.row('User').display,'User CPU');assert.equal(view.visible('Batch'),false);
 assert.deepEqual(net.requests,[null,'15',null,'16',null,'16']);
});
test('replacement Other does not inherit the User override or hidden state',async t=>{
 const net=network(t),view=viewer(net);
 net.set(catalogLine(15,['User','Batch']));await view.refresh();
 view.rename('User','User CPU');view.hide('User');view.hide('Batch');
 net.set(catalogLine(16,['Other','Batch']));await view.refresh();
 assert.equal(view.row('User'),undefined);
 assert.equal(view.row('Other').display,'Other');assert.equal(view.visible('Other'),true);
 assert.equal(view.visible('Batch'),false);assert.equal(view.row('Other').points[0].value,33);
});
test('identical labels keep separate occurrences when another field changes position',async t=>{
 const net=network(t),queries=[{id:1,metric,filters:[]}];
 net.set(catalogLine(15,['User','Batch','User']));
 const before=(await net.client.queryMany(queries)).series;
 net.set(catalogLine(16,['Batch','User','User'],true));
 const after=(await net.client.queryMany(queries)).series;
 assert.equal(new Set(before.map(s=>s.key)).size,3);
 assert.deepEqual(after.map(s=>s.key),[before[1].key,before[0].key,before[2].key]);
});

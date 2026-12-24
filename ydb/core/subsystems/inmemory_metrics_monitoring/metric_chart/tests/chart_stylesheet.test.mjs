import assert from 'node:assert/strict';
import {test} from 'node:test';
import {createMetricChart} from '../chart.js';

// Track link insertions and dispatch stylesheet events without accessing the network.
function documentFixture(t){
 const links=new Set(),requests=[];
 const previous={document:globalThis.document,ResizeObserver:globalThis.ResizeObserver};
 globalThis.ResizeObserver=class{observe(){} disconnect(){}};
 globalThis.document={
  querySelector(selector){
   assert.equal(selector,'link[data-metric-chartkit]');
   return [...links].find(link=>Object.hasOwn(link.dataset,'metricChartkit'))??null;
  },
  createElement(tag){
   assert.equal(tag,'link');
   return Object.assign(new EventTarget(),{dataset:{},remove(){links.delete(this);}});
  },
  head:{append(link){links.add(link);requests.push(link);}},
 };
 t.after(()=>{for(const [name,value] of Object.entries(previous)){
  if(value===undefined)delete globalThis[name];else globalThis[name]=value;
 }});
 return {links,requests,create(){return createMetricChart({clientWidth:800,
  classList:{add(){},remove(){}},style:{setProperty(){}},replaceChildren(){},
 });}};
}

test('failed CSS can load when the chart is recreated',t=>{
 const page=documentFixture(t),first=page.create();
 assert.equal(page.requests.length,1);
 page.requests[0].dispatchEvent(new Event('error'));
 first.destroy();
 const second=page.create();
 assert.equal(page.requests.length,2);
 assert.notEqual(page.requests[0],page.requests[1]);
 assert.equal(page.requests[0].href,page.requests[1].href);
 assert.equal(new URL(page.requests[1].href).pathname.endsWith('/chartkit.css'),true);
 page.requests[1].dispatchEvent(new Event('load'));
 second.destroy();page.create().destroy();
 assert.deepEqual([...page.links],[page.requests[1]]);
 assert.equal(page.requests.length,2);
});
test('concurrent charts and later charts share a successful stylesheet',t=>{
 const page=documentFixture(t),a=page.create(),b=page.create();
 assert.equal(page.requests.length,1);
 page.requests[0].dispatchEvent(new Event('load'));
 a.destroy();b.destroy();page.create().destroy();
 assert.deepEqual([...page.links],page.requests);
 assert.equal(page.requests.length,1);
});
test('each error discards one shared link without scheduling retries',async t=>{
 const page=documentFixture(t);
 const a=page.create(),b=page.create();
 page.requests[0].dispatchEvent(new Event('error'));
 await new Promise(resolve=>setImmediate(resolve));
 assert.equal(page.requests.length,1);
 assert.equal(page.links.size,0);
 const c=page.create(),d=page.create();
 assert.equal(page.requests.length,2);
 // A late event from the previous element cannot remove the replacement.
 page.requests[0].dispatchEvent(new Event('error'));
 assert.deepEqual([...page.links],[page.requests[1]]);
 page.requests[1].dispatchEvent(new Event('error'));
 await new Promise(resolve=>setImmediate(resolve));
 assert.equal(page.requests.length,2);
 assert.equal(page.links.size,0);
 for(const chart of [a,b,c,d])chart.destroy();
});

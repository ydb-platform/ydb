// Run with node --test from any directory. Stub DOM and chart engine, no rendering.
import {test,after} from 'node:test';
import assert from 'node:assert/strict';
import {copyFileSync,mkdtempSync,writeFileSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';
const dir=mkdtempSync(join(tmpdir(),'metric-time-'));
after(()=>rmSync(dir,{recursive:true,force:true}));
copyFileSync(new URL('../chart.js',import.meta.url),join(dir,'chart.mjs'));
writeFileSync(join(dir,'package.json'),'{"type":"module"}');
const plotWidth=800;
writeFileSync(join(dir,'chartkit.js'),`export function mountChartKit(host,{libraryConfig},ready){
 host.config=libraryConfig;
 const plot=host.plot=globalThis.__plot(),[begin,end]=libraryConfig.scales.x.range();
 ready({uplot:{over:plot,valToPos:()=>0,posToVal:px=>begin+px/800*(end-begin)}});
}`);
const {createMetricChart}=await import(pathToFileURL(join(dir,'chart.mjs')));
const exports_=Object.keys(await import(pathToFileURL(join(dir,'chart.mjs'))));

function element(tag='div'){
 return {tag,children:[],style:{setProperty(){}},dataset:{},hidden:false,textContent:'',className:'',listeners:{},clientWidth:plotWidth,clientHeight:200,
  append(...n){this.children.push(...n);},prepend(...n){this.children.unshift(...n);},replaceChildren(...n){this.children=n;},
  setAttribute(){},remove(){},classList:{add(){},remove(){},toggle(){}},addEventListener(type,fn){this.listeners[type]=fn;},setPointerCapture(){},
  getBoundingClientRect(){return {left:0,top:0,width:plotWidth,height:200};},
  get offsetWidth(){return 100;},get offsetHeight(){return 50;},
  querySelector(sel){return this.find(sel);},find(sel){for(const c of this.children){if(c.tag===sel)return c;const r=c.find&&c.find(sel);if(r)return r;}return null;}};
}
globalThis.__plot=()=>element('div');
globalThis.innerWidth=1024;globalThis.innerHeight=768;
globalThis.ResizeObserver=class{observe(){} disconnect(){}};
globalThis.document={querySelector:()=>true,createElement:tag=>element(tag),body:element('body')};

// Expected strings come from the same locale as the code under test.
const withMs={hour:'numeric',minute:'numeric',second:'numeric',fractionalSecondDigits:3};
const expectedAxis=t=>new Date(t).toLocaleTimeString(undefined,withMs);
const expectedTooltip=t=>new Date(t).toLocaleString(undefined,{year:'numeric',month:'numeric',day:'numeric',...withMs});
const T=1699999850000;
const points=begin=>Array.from({length:11},(_,i)=>({time:begin+i*100,value:i,raw:String(i)}));

async function mount(begin,end){
 const container=element('div');container.append=function(n){this.host=n;};
 const chart=createMetricChart(container);
 chart.setData({begin,end,series:[{key:'a',display:'A',color:'#000',points:points(begin)}]});
 await new Promise(resolve=>setImmediate(resolve));
 return {chart,container,plot:container.host.plot};
}
const axisLabels=(container,ticks)=>container.host.config.axes.x.values(null,ticks);
function tooltipTextAt(plot,fraction){
 plot.listeners.pointermove({clientX:plotWidth*fraction,clientY:100});
 const tip=globalThis.document.body.children.at(-1).children[0];
 return tip.find('strong').textContent;
}

test('X axis labels differ by milliseconds when ticks are closer than a second',async()=>{
 const begin=T+100,end=T+900,{chart,container}=await mount(begin,end);
 const ticks=Array.from({length:9},(_,i)=>begin+i*100);
 const labels=axisLabels(container,ticks);
 assert.equal(new Set(labels).size,9);
 assert.deepEqual(labels,ticks.map(expectedAxis));
 chart.destroy();
});

test('ticks of 500 ms still get milliseconds',async()=>{
 const begin=T,end=T+5000,{chart,container}=await mount(begin,end);
 const ticks=Array.from({length:11},(_,i)=>begin+i*500);
 const labels=axisLabels(container,ticks);
 assert.equal(new Set(labels).size,11);
 assert.deepEqual(labels,ticks.map(expectedAxis));
 chart.destroy();
});

test('tooltip shows milliseconds at 20% and 80% of an 800 ms window and of a 5 s window',async()=>{
 for(const [begin,end] of [[T+100,T+900],[T,T+5000]]){
  const {chart,plot}=await mount(begin,end);
  assert.equal(tooltipTextAt(plot,0.2),expectedTooltip(begin+0.2*(end-begin)));
  assert.equal(tooltipTextAt(plot,0.8),expectedTooltip(begin+0.8*(end-begin)));
  chart.destroy();
 }
});

test('wide windows keep second precision on the axis and in the tooltip',async()=>{
 const begin=T,end=T+3600000,{chart,container,plot}=await mount(begin,end);
 const ticks=Array.from({length:7},(_,i)=>begin+i*600000);
 const labels=axisLabels(container,ticks);
 assert.deepEqual(labels,ticks.map(t=>new Date(t).toLocaleTimeString()));
 assert.equal(new Set(labels).size,7);
 // A fractional time just below the next second stays in the second the axis shows.
 const header=tooltipTextAt(plot,0.5);
 assert.equal(header,new Date(begin+1800000).toLocaleString());
 chart.destroy();
});

test('ticks one second apart keep second precision, 999 ms apart get milliseconds',async()=>{
 const begin=T,end=T+10000,{chart,container,plot}=await mount(begin,end);
 const secondTicks=Array.from({length:11},(_,i)=>begin+i*1000);
 assert.deepEqual(axisLabels(container,secondTicks),secondTicks.map(t=>new Date(t).toLocaleTimeString()));
 // The tooltip follows the last tick step: no fraction, and a time just below the next second stays in the shown second.
 assert.equal(tooltipTextAt(plot,0.5),new Date(begin+5000).toLocaleString());
 const subSecondTicks=Array.from({length:11},(_,i)=>begin+i*999);
 assert.deepEqual(axisLabels(container,subSecondTicks),subSecondTicks.map(expectedAxis));
 assert.equal(tooltipTextAt(plot,0.5),expectedTooltip(begin+5000));
 chart.destroy();
});

test('a second rendering on the same chart does not reuse the previous tick step',async()=>{
 const begin=T,end=T+3600000,{chart,container,plot}=await mount(begin,end);
 axisLabels(container,Array.from({length:7},(_,i)=>begin+i*600000));
 chart.setData({begin:begin+100,end:begin+900,series:[{key:'a',display:'A',color:'#000',points:points(begin+100)}]});
 await new Promise(resolve=>setImmediate(resolve));
 // Before the new axis is drawn the tooltip already uses the sub-second precision of the new window.
 assert.equal(tooltipTextAt(container.host.plot,0.2),expectedTooltip(begin+100+0.2*800));
 chart.destroy();
});

test('no helper is exported for tests only',()=>{
 assert.deepEqual(exports_.filter(k=>/Time|TICK|MILLISECOND/.test(k)),[]);
});

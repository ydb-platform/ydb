import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import assert from 'node:assert/strict';
import {runInNewContext} from 'node:vm';
import {formatSeriesName, prepareChartKitSeries} from '../chart.js';

// Run the Viewer handlers with small stand-ins for the inputs, then inspect the real graph specification.
const source=readFileSync(new URL('../../viewer.cpp',import.meta.url),'utf8');
function section(start,stop){
 const a=source.indexOf(start),b=source.indexOf(stop,a);
 assert.ok(a>=0&&b>a);
 return source.slice(a,b);
}
const load=section(' function loadLineSettings(){',' function storeSettings(');
const handlers=section(" $('line-target').addEventListener", " $('root').addEventListener");
const visible=section(' const visible=',' const client=');

function fixture(type){
 const listeners=new Map(),controls=new Map(),lineSettings=new Map();
 const series=[{key:'s',queryId:1,metric:'cpu',name:'cpu',labels:'',color:'#2678bc',step:true,
  points:[{time:0,value:1},{time:10,value:2}]}];
 const $=name=>{
  if(!controls.has(name))controls.set(name,{value:'',checkValidity:()=>true,
   addEventListener:(event,callback)=>listeners.set(name+':'+event,callback)});
  return controls.get(name);
 };
 $('line-target').value='s';
 const settingsFor=()=>({type,format:'{metric}'});
 const context={$,series,lineSettings,settingsFor,formatSeriesName};
 let active,graph;
 function draw(){
  active=context.getVisible()[0];
  graph=prepareChartKitSeries([{...active,type:active.type||type}],0,10);
  context.loadLineSettings();
 }
 runInNewContext(load+handlers+visible+'\nthis.getVisible=visible;',Object.assign(context,{draw}));
 draw();
 return {get row(){return active;},get graph(){return graph;},control:$,
  change(name,value){$(name).value=value;listeners.get(name+':input')();},
  reset(){listeners.get('line-reset:click')();}};
}

function assertUnoutlinedArea(view){
 assert.equal(view.row.width,undefined);
 assert.equal(view.graph.graphs[0].lineWidth,0);
 assert.equal(view.graph.graphs[0].color,'transparent');
 assert.equal(view.graph.bands[0].fill,'#2678bc');
}

test('renaming an inherited stacked area leaves it unoutlined and opaque',()=>{
 const view=fixture('area');
 assert.equal(view.control('line-width').disabled,true);
 assertUnoutlinedArea(view);
 view.change('line-format','Custom {metric}');
 assert.equal(view.row.display,'Custom cpu');
 assertUnoutlinedArea(view);
});

test('Reset clears the formatting override without adding an outline',()=>{
 const view=fixture('area');
 view.change('line-format','Custom {metric}');
 assert.equal(view.row.display,'Custom cpu');
 view.reset();
 assert.equal(view.row.display,'cpu');
 assertUnoutlinedArea(view);
});

test('an explicit Lines width survives rename and Reset restores the default',()=>{
 const view=fixture('line');
 assert.equal(view.control('line-width').disabled,false);
 view.change('line-width','5');
 view.change('line-format','Custom {metric}');
 assert.equal(view.row.width,5);
 assert.equal(view.graph.graphs[0].lineWidth,5);
 view.reset();
 assert.equal(view.row.width,undefined);
 assert.equal(view.graph.graphs[0].lineWidth,2);
});

test('an invalid width does not block editing the name',()=>{
 const view=fixture('line');
 view.control('line-width').checkValidity=()=>false;
 view.change('line-width','7');
 assert.equal(view.row.width,undefined);
 view.change('line-format','Custom {metric}');
 assert.equal(view.row.display,'Custom cpu');
 assert.equal(view.row.width,undefined);
});

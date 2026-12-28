import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import assert from 'node:assert/strict';
import {runInNewContext} from 'node:vm';
import {defaultChartSettings} from '../chart.js';

// Exercise the Viewer's input, target selection and reset handlers without a browser.
const source=readFileSync(new URL('../../viewer.cpp',import.meta.url),'utf8');
function section(start,stop){
 const a=source.indexOf(start),b=source.indexOf(stop,a);
 assert.ok(a>=0&&b>a);
 return source.slice(a,b);
}
const script=section(' let charts=[],chartSettings=', ' let editors=')+
 section(' function loadSettings(){'," $('toggle-legend').addEventListener");
function viewer(){
 const controls=new Map();let draws=0;
 function $(name){
  if(!controls.has(name))controls.set(name,{value:'',options:[],replaceChildren(){},checkValidity:()=>true,
   addEventListener(event,fn){this[event]=fn;}});
  return controls.get(name);
 }
 $('separate').checked=true;
 const context={$,defaultChartSettings,series:[],draw(){draws++;context.loadSettings();}};
 runInNewContext(script+'\nthis.settingsFor=settingsFor;',context);
 return {
  select(id){$('settings-target').value=String(id);$('settings-target').change();},
  set(bound,value){const input=$('y-'+bound);input.value=String(value);input.input();},
  limits(id){const {min,max}=context.settingsFor(id);return [min,max];},
  reset(){$('settings-reset').click();},
  get error(){return $('settings-error').textContent;},get draws(){return draws;},
 };
}

test('a conflicting shared minimum leaves every chart unchanged until corrected',()=>{
 const v=viewer();v.select(1);v.set('max',50);v.select('all');
 for(const min of [60,50]){
  v.set('min',min);
  assert.ok(v.error);assert.equal(v.draws,1);
  assert.deepEqual(v.limits(1),[null,50]);assert.deepEqual(v.limits(2),[null,null]);
 }
 v.set('min',40);assert.equal(v.error,'');
 assert.deepEqual(v.limits(1),[40,50]);assert.deepEqual(v.limits(2),[40,null]);
});
test('a conflicting shared maximum is rejected even if only the second query conflicts',()=>{
 const v=viewer();v.select(1);v.set('min',10);v.select(2);v.set('min',60);
 v.select('all');v.set('max',50);assert.ok(v.error);
 assert.deepEqual(v.limits(1),[10,null]);assert.deepEqual(v.limits(2),[60,null]);
 v.select(2);v.reset();v.select('all');v.set('max',50);
 assert.deepEqual(v.limits(1),[10,50]);assert.deepEqual(v.limits(2),[null,50]);
});
test('query input respects inherited limits and global reset clears overrides',()=>{
 const v=viewer();v.select('all');v.set('min',60);v.select(1);v.set('max',50);
 assert.ok(v.error);assert.deepEqual(v.limits(1),[60,null]);
 v.set('max',70);assert.deepEqual(v.limits(1),[60,70]);
 v.select('all');v.reset();assert.deepEqual(v.limits(1),[null,null]);
});
test('an explicit Auto override does not inherit the new minimum',()=>{
 const v=viewer();v.select('all');v.set('min',40);v.select(1);v.set('min','');v.set('max',50);
 v.select('all');v.set('min',60);assert.equal(v.error,'');
 assert.deepEqual(v.limits(1),[null,50]);assert.deepEqual(v.limits(2),[60,null]);
});

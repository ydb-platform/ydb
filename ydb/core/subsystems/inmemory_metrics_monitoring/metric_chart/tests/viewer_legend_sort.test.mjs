import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {runInNewContext} from 'node:vm';

const source=readFileSync(new URL('../../viewer.cpp',import.meta.url),'utf8');
function section(start,stop,from=0){
 const a=source.indexOf(start,from),b=source.indexOf(stop,a);
 assert.ok(a>=0&&b>a);
 return source.slice(a,b);
}
const legend=source.indexOf(' function legend(){');
assert.ok(legend>=0);
// Execute the Viewer comparator and numeric conversion verbatim, without a DOM.
const code=section(' function numeric(v){',' const visible=')+
 section(' const labelOrder=',' function legend(){')+
 section('  const byLabel=','  $(\'legend\').replaceChildren()',legend);
function order(values,sort,direction){
 const list=Object.entries(values).map(([id,value])=>({id,stat:{last:value},cells:new Map([['pool',value]])}));
 runInNewContext(code,{list,sort,direction});
 return list.map(row=>row.id);
}

test('legend sorts adjacent exact integers above 2^53 in both directions',()=>{
 const values={large:'9007199254740993',small:'9007199254740992',missing:null};
 assert.deepEqual(order(values,'last',1),['small','large','missing']);
 assert.deepEqual(order(values,'last',-1),['large','small','missing']);
});
test('legend sorts mixed integer and fractional stats in both directions with nulls last',()=>{
 const values={missing:null,large:'9007199254740993',fraction:'2.5',integer:'2',numeric:2.25};
 assert.deepEqual(order(values,'last',1),['integer','numeric','fraction','large','missing']);
 assert.deepEqual(order(values,'last',-1),['large','fraction','numeric','integer','missing']);
});
test('legend label sorting remains natural and keeps missing values last',()=>{
 const values={large:'pool10',missing:undefined,small:'pool2'};
 assert.deepEqual(order(values,'label:pool',1),['small','large','missing']);
 assert.deepEqual(order(values,'label:pool',-1),['large','small','missing']);
});

import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createInMemoryMetricsClient,parseQuery,queryMatches} from '../client.js';

// Reference matcher: a regular expression over code points.
function reference(value,pattern){
 return pattern.split('|').some(part=>{
  const source=Array.from(part).map(c=>c==='?'?'.':c==='*'?'.*':c.replace(/[.*+?^${}()|[\]\\]/g,'\\$&')).join('');
  return new RegExp('^(?:'+source+')$','u').test(value);
 });
}

test('globMatch agrees with a code point reference on all 6240 pairs',()=>{
 const letters=['a','\u044f','\u{10400}'],masks=[...letters,'?','*'];
 const expand=(alphabet,max)=>{const all=[''];for(let n=1;n<=max;n++){for(const prefix of all.filter(s=>Array.from(s).length===n-1))for(const c of alphabet)all.push(prefix+c);}return all;};
 const values=expand(letters,3),globs=expand(masks,3);
 assert.equal(values.length,40);assert.equal(globs.length,156);assert.equal(values.length*globs.length,6240);
 const mismatches=[];
 for(const value of values)for(const pattern of globs){const filters=parseQuery('m{x="'+pattern+'"}').filters;
  if(queryMatches([{name:'x',value}],filters)!==reference(value,pattern))mismatches.push([value,pattern]);}
 assert.deepEqual(mismatches,[]);
});

test('? matches one code point outside the BMP and ?? does not',()=>{
 const labels=[{name:'pool',value:'\u{10400}'}];
 assert.equal(queryMatches(labels,parseQuery('m{pool="?"}').filters),true);
 assert.equal(queryMatches(labels,parseQuery('m{pool="??"}').filters),false);
 assert.equal(queryMatches(labels,parseQuery('m{pool="*"}').filters),true);
 assert.equal(queryMatches(labels,parseQuery('m{pool="?*"}').filters),true);
 assert.equal(queryMatches(labels,parseQuery('m{pool!="?"}').filters),false);
 assert.equal(queryMatches(labels,parseQuery('m{pool!="??"}').filters),true);
 // A code point is never split: the surrogate halves of one character are not two matches.
 assert.equal(queryMatches([{name:'pool',value:'\u044f\u{10400}'}],parseQuery('m{pool="??"}').filters),true);
 assert.equal(queryMatches([{name:'pool',value:'\u044f\u{10400}'}],parseQuery('m{pool="*???"}').filters),false);
});

async function query(filter){
 globalThis.location={href:'http://localhost/actors/metrics'};
 let requests=0;
 globalThis.fetch=async()=>{requests++;return {ok:true,json:async()=>({timestamp_ms:100,lines:[{points:[{timestamp_ms:10,values:['42']}]}]})};};
 const catalog={common_labels:[],lines:[{id:15,name:'users',labels:[{name:'pool',value:'\u{10400}'}],fields:[{name:'user.load',labels:[]}],frontend:'group',readable:true}]};
 const {series}=await createInMemoryMetricsClient({endpoint:'/actors/metrics'}).queryMany([{id:'a',...parseQuery('user.load{'+filter+'}')}],{catalog});
 return {series,requests};
}

test('queryMany: pool="?" returns the line with a non-BMP label, "??" returns nothing',async()=>{
 const one=await query('pool="?"');
 assert.equal(one.series.length,1);assert.equal(one.series[0].points[0].value,42);assert.equal(one.requests,1);
 const none=await query('pool="??"');
 assert.deepEqual(none.series,[]);assert.equal(none.requests,0);
 const any=await query('pool="*"');
 assert.equal(any.series.length,1);assert.equal(any.requests,1);
});

test('queryMany: negated masks behave the opposite way',async()=>{
 const excluded=await query('pool!="?"');
 assert.deepEqual(excluded.series,[]);assert.equal(excluded.requests,0);
 const kept=await query('pool!="??"');
 assert.equal(kept.series.length,1);assert.equal(kept.series[0].points[0].value,42);assert.equal(kept.requests,1);
});

test('exact comparison is unchanged for non-BMP labels',async()=>{
 const same=await query('pool=="\u{10400}"');
 assert.equal(same.series.length,1);assert.equal(same.requests,1);
 const other=await query('pool=="\u044f"');
 assert.deepEqual(other.series,[]);assert.equal(other.requests,0);
});

import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import assert from 'node:assert/strict';
import {runInNewContext} from 'node:vm';

// Pool pages use the registry's effective geometry, not a local estimate.
const source=readFileSync(new URL('../../overview.js',import.meta.url),'utf8');
const panel=source.slice(source.indexOf('const $='),source.indexOf("$('root').closest"))+
 source.slice(source.indexOf('const labels='),source.indexOf('async function refresh()'));
function poolGeometry({memory_bytes,chunk_size_bytes,max_lines,free_chunks,used_chunks}){
 const pool=Object.freeze({name:'system',prefixes:['inmemory_metrics.'],memory_bytes,chunk_size_bytes,max_lines,free_chunks,used_chunks,
  total_chunks:free_chunks+used_chunks,open_lines:0,closed_lines:0});
 // Deliberately different global configuration; the selected pool owns the displayed limits.
 const config=Object.freeze({memory_bytes:65536,chunk_size_bytes:4096,max_lines:2});
 const elements=new Map();let allocation;
 const document={
  createElement:()=>({}),createDocumentFragment:()=>({}),
  getElementById(id){
   if(!elements.has(id))elements.set(id,{value:'',children:[],replaceChildren(...nodes){this.children=nodes;},append(...nodes){this.children.push(...nodes);}});
   return elements.get(id);
  },
 };
 runInNewContext(panel+'\ndrawPool();',{document,data:{config,pools:[pool],lines:[]},poolPage:false,poolName:'system',selectedLine:null,
  allocation:{setData(value){allocation=value;}}});
 const cells=elements.get('imo-config').children.map(node=>node.textContent);
 return {limit:cells[cells.indexOf('Line limit')+1],capacity:allocation.capacity,free:allocation.free};
}

test('pool allocation and line limit use the effective geometry, not just free chunks',()=>{
 assert.deepEqual(poolGeometry({memory_bytes:64*1024,chunk_size_bytes:4096,max_lines:8,free_chunks:6,used_chunks:10}),{limit:'8',capacity:16,free:6});
 assert.deepEqual(poolGeometry({memory_bytes:6*8192,chunk_size_bytes:8192,max_lines:3,free_chunks:6,used_chunks:0}),{limit:'3',capacity:6,free:6});
});
test('one chunk and an empty pool display the reported zero line limit',()=>{
 assert.deepEqual(poolGeometry({memory_bytes:4096,chunk_size_bytes:4096,max_lines:0,free_chunks:1,used_chunks:0}),{limit:'0',capacity:1,free:1});
 assert.deepEqual(poolGeometry({memory_bytes:0,chunk_size_bytes:4096,max_lines:0,free_chunks:0,used_chunks:0}),{limit:'0',capacity:0,free:0});
});
test('pool geometry does not derive capacity from the configured memory budget',()=>{
 assert.deepEqual(poolGeometry({memory_bytes:2**44,chunk_size_bytes:4096,max_lines:0,free_chunks:0,used_chunks:0}),{limit:'0',capacity:0,free:0});
});
test('explicit line limits are not capped or marked automatic',()=>{
 assert.deepEqual(poolGeometry({memory_bytes:65536,chunk_size_bytes:4096,max_lines:4096,free_chunks:16,used_chunks:0}),{limit:(4096).toLocaleString(),capacity:16,free:16});
});

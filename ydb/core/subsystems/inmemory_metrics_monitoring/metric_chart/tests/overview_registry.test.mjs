import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import assert from 'node:assert/strict';
import {runInNewContext} from 'node:vm';

// Run the registry panel with a minimal DOM and capture its displayed configuration.
const source=readFileSync(new URL('../../overview.js',import.meta.url),'utf8');
const panel=source.slice(source.indexOf('const $='),source.indexOf("$('root').closest"))+
 source.slice(source.indexOf('const labels='),source.indexOf('async function refresh()'));
function lineLimit(memory_bytes,chunk_size_bytes,max_lines,free_chunks,used_chunks=0){
 const config=Object.freeze({memory_bytes,chunk_size_bytes,max_lines,allowed_prefixes:[]});
 const elements=new Map();
 const document={
  createElement:()=>({}),
  getElementById(id){
   if(!elements.has(id))elements.set(id,{value:'',children:[],replaceChildren(){this.children=[];},append(...nodes){this.children.push(...nodes);}});
   return elements.get(id);
  },
 };
 const stats={memory_used_bytes:used_chunks*chunk_size_bytes,used_chunks,free_chunks};
 runInNewContext(panel+'\ndrawRegistry();',{document,data:{config,stats,lines:[]},allocation:{setData(){}}});
 const cells=elements.get('imo-config').children.map(node=>node.textContent);
 assert.equal(config.max_lines,max_lines);
 return cells[cells.indexOf('Line limit')+1];
}

test('automatic line limit uses half the total number of chunks, not just free chunks',()=>{
 assert.equal(lineLimit(64*1024,4096,0,6,10),'8 (auto)');
 assert.equal(lineLimit(32*1024,4096,0,8),'4 (auto)');
 assert.equal(lineLimit(8*4096-1,4096,0,0,7),'3 (auto)');
 assert.equal(lineLimit(6*8192,8192,0,6),'3 (auto)');
});
test('one chunk and an empty registry both have a zero automatic limit',()=>{
 assert.equal(lineLimit(4096,4096,0,1),'0 (auto)');
 assert.equal(lineLimit(0,4096,0,0),'0 (auto)');
 assert.equal(lineLimit(65536,0,0,0),'0 (auto)');
});
test('automatic limit follows the registry when the configured chunk count exceeds ui32',()=>{
 // 16 TiB divided by 4096 is 2^32, but the backend stores ChunkCount as ui32.
 assert.equal(lineLimit(2**44,4096,0,0),'0 (auto)');
});
test('explicit line limits are not capped or marked automatic',()=>{
 assert.equal(lineLimit(65536,4096,8,16),'8');
 assert.equal(lineLimit(65536,4096,4096,16),'4096');
});

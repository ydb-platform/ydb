import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {runInNewContext} from 'node:vm';

const source=readFileSync(new URL('../../overview.js',import.meta.url),'utf8');
function section(start,end){
 const first=source.indexOf(start),last=source.indexOf(end,first+start.length);
 assert.ok(first>=0&&last>first);
 return source.slice(first,last);
}
// Only the line table is evaluated; pool navigation is outside this fixture.
const code=section('const $=',"$('root').closest")+
 section('const labels=','function drawRegistry()')+
 section("$('refresh').addEventListener", "$('now').addEventListener")+'\ndrawLines();';

// The catalog publishes at most 128 fields, not the original count.
function catalogLine(id,total){
 return {id,name:'group '+id,labels:[],frontend:'group',readable:true,
  fields:Array.from({length:Math.min(total,128)},(_,i)=>({name:'m'+i})),fields_truncated:total>128};
}
function overview(lines){
 const nodes=new Map();
 const element=(tag)=>({tag,style:{},value:'',children:[],
  setAttribute(name,value){this[name]=value;},
  addEventListener(type,handler){this[type]=handler;},
  append(...children){this.children.push(...children);},prepend(child){this.children.unshift(child);},
  replaceChildren(...children){this.children=children.flatMap(child=>child.tag==='fragment'?child.children:[child]);},after(node){this.sibling=node;nodes.set(node.id,node);},
 });
 for(const id of ['refresh','filter','lines','hide-closed','empty'])nodes.set('imo-'+id,element(id));
 const state={data:{lines},selectedLine:null,poolPage:false,refresh(){},URLSearchParams,
  document:{getElementById:id=>nodes.get(id)??null,createElement:element,createDocumentFragment:()=>element('fragment')},
  allocation:{getColor(){return '#000';},highlight(){}},
 };
 runInNewContext(code,state);
 const filter=nodes.get('imo-filter');
 return {rows:()=>nodes.get('imo-lines').children,note:()=>filter.sibling,
  search(value){filter.value=value;filter.input();},
  redraw(lines){state.data={lines};state.drawLines();},
 };
}

test('Series counts are exact for both 127 and 128 fields without truncation',()=>{
 const page=overview([catalogLine(1,127),catalogLine(2,128)]);
 assert.deepEqual(page.rows().map(row=>String(row.children[3].textContent)),['127','128']);
 assert.equal(page.note(),undefined);
 page.search('m127');
 assert.deepEqual(page.rows().map(row=>row.children[0].textContent),[2]);
});
test('Series shows only a lower bound for 129 or more fields when 128 were sent',()=>{
 const page=overview([catalogLine(1,129),catalogLine(2,240)]);
 assert.deepEqual(page.rows().map(row=>String(row.children[3].textContent)),['128+','128+']);
 assert.equal(page.rows()[0].children[2].children.length,128);
 assert.equal(page.note().hidden,false);
});
test('the notice survives an empty search for a field not sent by the server',()=>{
 const page=overview([catalogLine(1,129)]);
 page.search('m128');
 assert.equal(page.rows().length,0);
 const note=page.note();
 assert.equal(note?.hidden,false);
 assert.match(note.textContent,/search only covers the fields returned by the server/);
 page.search('m127');
 assert.equal(page.rows().length,1);
 assert.equal(page.note(),note);
});
test('the notice clears after refresh without truncated lines',()=>{
 const page=overview([catalogLine(1,129)]);
 page.search('m128');
 page.redraw([catalogLine(2,128)]);
 assert.equal(page.rows().length,0);
 assert.equal(page.note()?.hidden,true);
});

test('pool catalog shows the exact field count independently of the unique metric names',()=>{
 const line={...catalogLine(1,128),field_count:240,fields:[{name:'shared'},{name:'other'}]};
 const page=overview([line]);
 assert.equal(page.rows()[0].children[3].textContent,240);
 assert.equal(page.rows()[0].children[2].children.length,2);
 assert.equal(page.note(),undefined);
 page.search('other');
 assert.equal(page.rows().length,1);
});

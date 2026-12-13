// Independent finite relational model; no Rust refinement claim.
function verify(mutant="none") {
 const ops=[];
 for(const table of ["p","o"]) for(const id of [1,2]){
  ops.push({table,id,kind:"delete"});
  for(const key of ["a","b"]) for(const parent of table==="o"?[1,2]:[0])
   for(const kind of ["insert","replace"]) ops.push({table,id,key,parent,kind});
 }
 const batches=ops.map(op=>[op]);
 for(const a of ops) for(const b of ops) batches.push([a,b]);
 const initial={p:[],o:[],pi:[],oi:[]};
 const canonical=s=>JSON.stringify(s);
 const sorted=a=>a.sort((x,y)=>x.id-y.id);
 const byKey=a=>a.map(x=>[x.key,x.id]).sort((x,y)=>x[0].localeCompare(y[0]));
 const view=s=>({p:s.p,o:s.o,pi:s.pi,oi:s.oi});
 function oracle(s,batch){
  const p=s.p.map(x=>({...x})),o=s.o.map(x=>({...x}));
  for(const op of batch){
   const r=op.table==="p"?p:o,i=r.findIndex(x=>x.id===op.id);
   if(op.kind==="delete"){if(i<0)return null;r.splice(i,1);continue;}
   if((op.kind==="insert"&&i>=0)||(op.kind==="replace"&&i<0))return null;
   if(r.some(x=>x.key===op.key&&x.id!==op.id))return null;
   const row={id:op.id,key:op.key,parent:op.parent};
   if(i<0)r.push(row);else r[i]=row;
  }
  if(o.some(x=>!p.some(y=>y.id===x.parent)))return null;
  return {p:sorted(p),o:sorted(o),pi:byKey(p),oi:byKey(o)};
 }
 function indexed(s,batch){
  const p=new Map(s.p.map(x=>[x.id,x])),o=new Map(s.o.map(x=>[x.id,x]));
  const pi=new Map(s.pi),oi=new Map(s.oi);
  const result=()=>({p:sorted([...p.values()]),o:sorted([...o.values()]),pi:[...pi].sort(),oi:[...oi].sort()});
  const fail=()=>({ok:false,state:mutant==="partial_publish"?result():s});
  for(const op of batch){
   const r=op.table==="p"?p:o,index=op.table==="p"?pi:oi,old=r.get(op.id);
   if(op.kind==="delete"){if(!old)return fail();r.delete(op.id);if(mutant!=="stale_index")index.delete(old.key);continue;}
   if((op.kind==="insert"&&old)||(op.kind==="replace"&&!old))return fail();
   if(mutant!=="allow_duplicate"&&index.has(op.key)&&index.get(op.key)!==op.id)return fail();
   if(old&&mutant!=="stale_index")index.delete(old.key);
   r.set(op.id,{id:op.id,key:op.key,parent:op.parent});index.set(op.key,op.id);
  }
  if(mutant!=="ignore_fk"&&[...o.values()].some(x=>!p.has(x.parent)))return fail();
  return {ok:true,state:result()};
 }
 const queue=[{s:initial,trace:[]}],seen=new Set([canonical(initial)]);
 let checked=0,accepted=0,rejected=0;
 for(let i=0;i<queue.length;i++){
  const {s,trace}=queue[i];
  for(const batch of batches){
   const expected=oracle(s,batch),got=indexed(s,batch);checked++;
   if(got.ok!==Boolean(expected)||canonical(view(got.state))!==canonical(expected||s))
    return {ok:false,checked,trace:[...trace,batch],expected,got};
   if(got.ok){accepted++;const key=canonical(got.state);if(!seen.has(key)){seen.add(key);queue.push({s:got.state,trace:[...trace,batch]});}}else rejected++;
  }
 }
 return {ok:true,states:seen.size,checked,accepted,rejected,operations:ops.length,batches:batches.length};
}
const baseline=verify(),mutants=["partial_publish","stale_index","allow_duplicate","ignore_fk"].map(name=>({name,...verify(name)}));
console.log(JSON.stringify({baseline,mutants},null,2));
if(!baseline.ok||mutants.some(m=>m.ok))throw Error("relational model gate failed");

// Finite explicit-state WAL contract model. Run: node formal/wal-model.mjs
function verify(mutant="none") {
  // Two accounts initially [2,0], two request IDs, two amounts, both directions.
  const requests=[];
  for(let id=1;id<=2;id++) for(let from=0;from<=1;from++) for(let amount=1;amount<=2;amount++) requests.push({id,from,amount});
  const same=(a,b)=>JSON.stringify(a)===JSON.stringify(b);
  const rows=log=>{
    const r=[2,0],seen=new Set();
    for(const t of log) {
      if(seen.has(t.id)||r[t.from]<t.amount) throw Error("invalid replay");
      seen.add(t.id);r[t.from]-=t.amount;r[1-t.from]+=t.amount;
    }
    return r;
  };
  const initial={stable:[],live:[],ack:[],phase:"idle",pending:null};
  const queue=[{s:initial,trace:[]}],seen=new Set([JSON.stringify(initial)]);
  let edges=0;const coverage={};
  function invariant(s) {
    const r=rows(s.stable),l=rows(s.live);
    if(r[0]+r[1]!==2||l[0]+l[1]!==2) throw Error("conservation");
    if(!same(s.live,s.stable.slice(0,s.live.length))) throw Error("publication before durability");
    for(const t of s.ack) if(!s.stable.some(x=>same(x,t))) throw Error("acknowledged commit lost");
    if(s.phase==="idle"&&!same(s.stable,s.live)) throw Error("idle stale visibility");
    if(s.phase==="poison" && s.pending!==null) throw Error("poison retained active request");
  }
  function next(s) {
    const out=[];
    const add=(name,patch)=>out.push([name,{...s,...patch}]);
    if(s.phase==="idle") {
      for(const t of requests) {
        const old=s.live.find(x=>x.id===t.id);
        if(old) {
          if(same(old,t)) {
            add("duplicate",{});
          } else if(mutant==="accept_conflict") {
            add("conflict",{stable:[...s.stable,t],live:[...s.live,t]});
          } else add("conflict",{});
        } else if(rows(s.live)[t.from]<t.amount) add("reject",{});
        else add("stage",{phase:"staged",pending:t});
      }
    }
    if(s.phase==="staged") {
      add("append",{phase:"appended"});
      add("partial-failure",{phase:"poison",pending:null});
      add("crash-before-append",{phase:"idle",pending:null});
      if(mutant==="publish_before_sync") add("premature-publish",{live:[...s.live,s.pending]});
    }
    if(s.phase==="appended") {
      add("sync",{phase:"synced",stable:[...s.stable,s.pending]});
      add("sync-failure-lost",{phase:"poison",pending:null});
      add("sync-failure-survived",{phase:"poison",pending:null,stable:[...s.stable,s.pending]});
      add("crash-unsynced-lost",{phase:"idle",pending:null});
      add("crash-unsynced-survived",{phase:"idle",pending:null,stable:[...s.stable,s.pending],live:[...s.stable,s.pending]});
      if(mutant==="ack_before_sync") add("premature-ack",{ack:[...s.ack,s.pending]});
    }
    if(s.phase==="synced") {
      add("publish",{phase:"published",live:s.stable});
      add("crash-after-sync",{phase:"idle",live:s.stable,pending:null});
    }
    if(s.phase==="published") {
      add("ack",{phase:"idle",ack:[...s.ack,s.pending],pending:null});
      add("crash-before-ack",{phase:"idle",pending:null});
    }
    if(s.phase==="poison") {
      add("recover",{phase:"idle",live:s.stable});
      if(mutant==="stale_recover") add("recover-stale",{phase:"idle"});
    }
    if(s.phase==="idle"&&s.stable.length) {
      add("restart",{live:s.stable});
      if(mutant==="lose_synced") add("bad-restart",{stable:[],live:[]});
    }
    return out;
  }
  for(let i=0;i<queue.length;i++) {
    const {s,trace}=queue[i];
    try {invariant(s)} catch(e) {return {ok:false,reason:e.message,trace,states:seen.size,edges};}
    for(const [action,n] of next(s)) {
      edges++;coverage[action]=(coverage[action]||0)+1;
      const k=JSON.stringify(n);
      if(!seen.has(k)) {seen.add(k);queue.push({s:n,trace:[...trace,action]});}
    }
  }
  return {ok:true,states:seen.size,edges,coverage};
}
const baseline=verify();
const mutants=["accept_conflict","publish_before_sync","ack_before_sync","stale_recover","lose_synced"].map(name=>({name,...verify(name)}));
console.log(JSON.stringify({baseline,mutants},null,2));
if(!baseline.ok||mutants.some(m=>m.ok)) throw Error("WAL model gate failed");

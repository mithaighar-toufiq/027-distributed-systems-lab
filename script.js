
"use strict";
var N=5,LS_CFG="tousi027.config";
function loadCfg(){try{var v=JSON.parse(localStorage.getItem(LS_CFG));return v||{};}catch(e){return{};}}
var cfg=Object.assign({electBase:1200,heartbeat:300,speed:1},loadCfg());
function saveCfg(){try{localStorage.setItem(LS_CFG,JSON.stringify(cfg));}catch(e){}}
var now=0,running=true,msgCount=0,partitioned=false,messages=[],events=[];
function randTimeout(){return cfg.electBase+Math.random()*cfg.electBase*0.8;}
function makeNode(id){return{id:id,state:"follower",term:0,votedFor:null,log:[],commitIndex:0,lastApplied:0,kv:{},
 deadline:randTimeout(),votes:new Set(),nextIndex:{},matchIndex:{},lastHeartbeat:0,down:false};}
var nodes=[];for(var i=0;i<N;i++)nodes.push(makeNode(i));
function ev(msg){events.push("[t="+Math.round(now)+"ms] "+msg);if(events.length>300)events=events.slice(-300);renderEvents();}
function canSend(a,b){if(nodes[a].down||nodes[b].down)return false;
 if(!partitioned)return true;var ga=a<2?0:1,gb=b<2?0:1;return ga===gb;}
function send(from,to,type,payload){if(!canSend(from,to))return false;
 messages.push({from:from,to:to,type:type,payload:payload,at:now+30+Math.random()*40});msgCount++;return true;}
function lastLog(n){return n.log.length?n.log[n.log.length-1]:{index:0,term:0};}
function majority(){return Math.floor(N/2)+1;}
function becomeFollower(n,term){if(term>n.term){n.term=term;n.votedFor=null;}
 if(n.state!=="follower")ev("N"+(n.id+1)+" steps down to follower (term "+n.term+")");
 n.state="follower";n.deadline=now+randTimeout();}
function startElection(n){
 n.state="candidate";n.term++;n.votedFor=n.id;n.votes=new Set([n.id]);n.deadline=now+randTimeout();
 ev("N"+(n.id+1)+" starts election for term "+n.term+" (votes itself)");
 var ll=lastLog(n);
 nodes.forEach(function(p){if(p.id!==n.id)send(n.id,p.id,"RequestVote",{term:n.term,lastLogIndex:ll.index,lastLogTerm:ll.term});});
 if(n.votes.size>=majority())becomeLeader(n);
}
function becomeLeader(n){
 n.state="leader";n.lastHeartbeat=0;
 /* Raft: a leader cannot commit a previous term's entry directly, so it
    appends a no-op entry in its own term; committing that also commits
    everything before it (e.g. writes stranded by a partition/heal). */
 var noop={index:lastLog(n).index+1,term:n.term,key:"_noop",value:"term"+n.term};
 n.log.push(noop);
 nodes.forEach(function(p){n.nextIndex[p.id]=noop.index;n.matchIndex[p.id]=p.id===n.id?noop.index:0;});
 ev("N"+(n.id+1)+" becomes LEADER of term "+n.term+" ("+n.votes.size+"/"+N+" votes), appends no-op at index "+noop.index);
 sendHeartbeats(n);
}
function sendHeartbeats(leader){
 leader.lastHeartbeat=now;
 nodes.forEach(function(p){if(p.id===leader.id)return;
  var next=leader.nextIndex[p.id]||1;
  var prevIndex=next-1;
  var prevTerm=prevIndex>0?(leader.log[prevIndex-1]?leader.log[prevIndex-1].term:0):0;
  var entries=leader.log.slice(next-1);
  send(leader.id,p.id,"AppendEntries",{term:leader.term,prevLogIndex:prevIndex,prevLogTerm:prevTerm,entries:entries,leaderCommit:leader.commitIndex});
 });
}
function applyCommitted(n){
 while(n.lastApplied<n.commitIndex){n.lastApplied++;var e=n.log[n.lastApplied-1];
  if(e&&e.key!=="_noop"){n.kv[e.key]=e.value;}}
}
function advanceCommit(leader){
 for(var idx=lastLog(leader).index;idx>leader.commitIndex;idx--){
  var entry=leader.log[idx-1];if(!entry||entry.term!==leader.term)continue;
  var count=0;nodes.forEach(function(p){if((leader.matchIndex[p.id]||0)>=idx)count++;});
  if(count>=majority()){leader.commitIndex=idx;applyCommitted(leader);
   ev("Leader N"+(leader.id+1)+" commits index "+idx+" ("+entry.key+"="+entry.value+") — replicated on "+count+"/"+N);
   sendHeartbeats(leader);break;}
 }
}
function deliver(m){
 var n=nodes[m.to],from=nodes[m.from],p=m.payload;
 if(n.down)return;
 if(m.type==="RequestVote"){
  if(p.term<n.term){send(n.id,m.from,"VoteReply",{term:n.term,granted:false});return;}
  if(p.term>n.term)becomeFollower(n,p.term);
  var ll=lastLog(n);
  var upToDate=(p.lastLogTerm>ll.term)||(p.lastLogTerm===ll.term&&p.lastLogIndex>=ll.index);
  var grant=upToDate&&(n.votedFor===null||n.votedFor===m.from);
  if(grant){n.votedFor=m.from;n.deadline=now+randTimeout();ev("N"+(n.id+1)+" votes for N"+(m.from+1)+" in term "+p.term);}
  send(n.id,m.from,"VoteReply",{term:n.term,granted:grant});
 }else if(m.type==="VoteReply"){
  if(p.term>n.term){becomeFollower(n,p.term);return;}
  if(n.state!=="candidate"||p.term!==n.term)return;
  if(p.granted){n.votes.add(m.from);ev("N"+(n.id+1)+" has "+n.votes.size+"/"+N+" votes in term "+n.term);
   if(n.votes.size>=majority())becomeLeader(n);}
 }else if(m.type==="AppendEntries"){
  if(p.term<n.term){send(n.id,m.from,"AppendReply",{term:n.term,success:false});return;}
  becomeFollower(n,p.term);n.deadline=now+randTimeout();
  if(p.prevLogIndex>0){var prev=n.log[p.prevLogIndex-1];
   if(!prev||prev.term!==p.prevLogTerm){
    send(n.id,m.from,"AppendReply",{term:n.term,success:false,hint:n.log.length+1});return;}}
  var idx=p.prevLogIndex;
  p.entries.forEach(function(e){idx++;var existing=n.log[idx-1];
   if(existing&&existing.term!==e.term){n.log=n.log.slice(0,idx-1);existing=null;
    ev("N"+(n.id+1)+" truncates conflicting log from index "+idx);}
   if(!existing)n.log.push({index:e.index,term:e.term,key:e.key,value:e.value});});
  var newCommit=Math.min(p.leaderCommit,lastLog(n).index);
  if(newCommit>n.commitIndex){n.commitIndex=newCommit;applyCommitted(n);}
  send(n.id,m.from,"AppendReply",{term:n.term,success:true,matchIndex:p.prevLogIndex+p.entries.length});
 }else if(m.type==="AppendReply"){
  if(p.term>n.term){becomeFollower(n,p.term);return;}
  if(n.state!=="leader"||p.term!==n.term)return;
  if(p.success){n.matchIndex[m.from]=Math.max(n.matchIndex[m.from]||0,p.matchIndex);
   n.nextIndex[m.from]=(n.matchIndex[m.from]||0)+1;advanceCommit(n);}
  else{n.nextIndex[m.from]=Math.max(1,Math.min((n.nextIndex[m.from]||1)-1,p.hint||1));
   ev("Leader N"+(n.id+1)+" backs up nextIndex for N"+(m.from+1)+" to "+n.nextIndex[m.from]);
   sendHeartbeats(n);}
 }
}
function tick(dt){
 now+=dt;
 var due=messages.filter(function(m){return m.at<=now;});
 messages=messages.filter(function(m){return m.at>now;});
 due.sort(function(a,b){return a.at-b.at;}).forEach(deliver);
 nodes.forEach(function(n){if(n.down)return;
  if(n.state==="leader"){if(now-n.lastHeartbeat>=cfg.heartbeat)sendHeartbeats(n);}
  else if(now>=n.deadline){ev("N"+(n.id+1)+" election timeout (no heartbeat)");startElection(n);}
 });
}
function step(ms){var remaining=ms;while(remaining>0){var d=Math.min(25,remaining);tick(d);remaining-=d;}render();}
function getLeader(){var ls=nodes.filter(function(n){return n.state==="leader"&&!n.down;});
 return ls.length?ls.sort(function(a,b){return b.term-a.term;})[0]:null;}
function clientWrite(key,value){
 key=String(key||"").trim();value=String(value||"").trim();
 if(!/^[A-Za-z0-9_-]+$/.test(key))return{ok:false,error:"Key must be letters, numbers, - or _ (no spaces). Example: color"};
 if(!value)return{ok:false,error:"Value cannot be empty."};
 if(value.length>80)return{ok:false,error:"Value too long (max 80 characters)."};
 var leader=getLeader();
 if(!leader)return{ok:false,error:"No leader right now — an election is in progress. Wait a moment and retry."};
 var entry={index:lastLog(leader).index+1,term:leader.term,key:key,value:value};
 leader.log.push(entry);leader.matchIndex[leader.id]=entry.index;
 ev("Client write "+key+"="+value+" -> leader N"+(leader.id+1)+" appends index "+entry.index+" (term "+entry.term+")");
 sendHeartbeats(leader);advanceCommit(leader);render();
 return{ok:true,index:entry.index,leader:leader.id};
}
function kill(id){var n=nodes[id];if(n.down)return;n.down=true;ev("N"+(id+1)+" KILLED (log of "+n.log.length+" entries kept on disk)");render();}
function restart(id){var n=nodes[id];if(!n.down)return;n.down=false;n.state="follower";n.deadline=now+randTimeout();
 ev("N"+(id+1)+" restarted as follower (term "+n.term+", log "+n.log.length+" entries)");render();}
function setPartition(on){partitioned=!!on;
 ev(on?"NETWORK PARTITION: [N1,N2] cannot talk to [N3,N4,N5]":"Network HEALED: all nodes connected");render();}
function forceElection(){var c=nodes.filter(function(n){return !n.down&&n.state!=="leader";})[0]||nodes.filter(function(n){return !n.down;})[0];
 if(c){ev("Manual trigger: N"+(c.id+1)+" election timer fired");startElection(c);render();}}
function reset(){now=0;msgCount=0;partitioned=false;messages=[];events=[];nodes=[];for(var i=0;i<N;i++)nodes.push(makeNode(i));
 ev("Cluster reset: 5 followers, empty logs, term 0");buildCards();render();}
/* ---------- UI ---------- */
function $(id){return document.getElementById(id);}
function esc(s){return String(s).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;");}
var POS=[[260,52],[448,150],[376,292],[144,292],[72,150]];
function buildSvg(){
 var s="";
 for(var a=0;a<N;a++)for(var b=a+1;b<N;b++)
  s+='<line id="link-'+a+'-'+b+'" x1="'+POS[a][0]+'" y1="'+POS[a][1]+'" x2="'+POS[b][0]+'" y2="'+POS[b][1]+'" stroke="#ddd3bf" stroke-width="2"/>';
 for(var i=0;i<N;i++)
  s+='<g><circle id="dot-'+i+'" cx="'+POS[i][0]+'" cy="'+POS[i][1]+'" r="34" fill="#fff" stroke="#0e7c7b" stroke-width="3"/>'
    +'<text x="'+POS[i][0]+'" y="'+(POS[i][1]-2)+'" text-anchor="middle" font-size="16" font-weight="700" fill="#1d2733">N'+(i+1)+'</text>'
    +'<text id="dotlabel-'+i+'" x="'+POS[i][0]+'" y="'+(POS[i][1]+16)+'" text-anchor="middle" font-size="10" fill="#68737d">follower</text></g>';
 $("clusterSvg").innerHTML=s;
}
function buildCards(){
 $("nodeCards").innerHTML=nodes.map(function(n){
  return '<div class="node" id="card-'+n.id+'"><h3>N'+(n.id+1)+' <span class="pill" id="pill-'+n.id+'">follower</span></h3>'
  +'<div class="kv" id="meta-'+n.id+'"></div><div class="logchips" id="chips-'+n.id+'"></div>'
  +'<div class="kv" id="kv-'+n.id+'"></div><div class="kv" id="cons-'+n.id+'"></div>'
  +'<div class="row" style="margin-top:10px"><button type="button" class="small warn" data-kill="'+n.id+'">Kill</button>'
  +'<button type="button" class="small ghost" data-restart="'+n.id+'">Restart</button></div></div>';
 }).join("");
 Array.prototype.forEach.call(document.querySelectorAll("[data-kill]"),function(b){b.addEventListener("click",function(){kill(+b.getAttribute("data-kill"));});});
 Array.prototype.forEach.call(document.querySelectorAll("[data-restart]"),function(b){b.addEventListener("click",function(){restart(+b.getAttribute("data-restart"));});});
}
function consistency(n,leader){
 if(n.down)return"DOWN — not receiving updates";
 if(!leader)return"no leader — state unknown";
 if(n.id===leader.id)return"LEADER — source of truth";
 if(JSON.stringify(n.log)===JSON.stringify(leader.log)&&n.commitIndex===leader.commitIndex)return"SYNCED with leader";
 if(n.log.length<leader.log.length)return"LAGGING — "+(leader.log.length-n.log.length)+" entries behind";
 return"DIVERGED — will be truncated/repaired by leader";
}
function render(){
 var leader=getLeader();
 nodes.forEach(function(n){
  var card=$("card-"+n.id);if(!card)return;
  card.className="node"+(n.down?" down":n.state==="leader"?" leader":"");
  var pill=$("pill-"+n.id);pill.textContent=n.down?"down":n.state;pill.className="pill "+(n.down?"down":n.state);
  $("meta-"+n.id).textContent="term "+n.term+" · votedFor "+(n.votedFor===null?"—":"N"+(n.votedFor+1))+" · commit "+n.commitIndex+" · log "+n.log.length;
  $("chips-"+n.id).innerHTML=n.log.length?n.log.map(function(e){
    return '<span class="chip'+(e.index<=n.commitIndex?" committed":"")+'">#'+e.index+" t"+e.term+" "+esc(e.key)+"="+esc(e.value)+"</span>";}).join(""):'<span class="kv">empty log</span>';
  $("kv-"+n.id).textContent="kv: "+(Object.keys(n.kv).length?Object.keys(n.kv).map(function(k){return k+"="+n.kv[k];}).join(", "):"(empty)");
  $("cons-"+n.id).textContent=consistency(n,leader);
  var dot=$("dot-"+n.id);
  if(dot){dot.setAttribute("fill",n.down?"#ddd":n.state==="leader"?"#0e7c7b":n.state==="candidate"?"#f3d27a":"#fff");
   dot.setAttribute("stroke",n.down?"#b3261e":"#0e7c7b");
   $("dotlabel-"+n.id).textContent=n.down?"down":n.state+" · t"+n.term;}
 });
 for(var a=0;a<N;a++)for(var b=a+1;b<N;b++){var l=$("link-"+a+"-"+b);
  if(l){var ok=canSend(a,b);l.setAttribute("stroke",ok?"#cbbfa3":"#e4572e");l.setAttribute("stroke-dasharray",ok?"":"6 5");}}
 $("stLeader").textContent=leader?"N"+(leader.id+1):"—";
 $("stTerm").textContent=leader?leader.term:Math.max.apply(null,nodes.map(function(n){return n.term;}));
 $("stCommit").textContent=leader?leader.commitIndex:0;
 $("stMsgs").textContent=msgCount;
 $("netNote").textContent=partitioned?"Network: PARTITIONED — [N1,N2] | [N3,N4,N5]. Minority cannot commit.":"Network: fully connected.";
}
function renderEvents(){var el=$("events");if(el){el.textContent=events.join("\n");el.scrollTop=el.scrollHeight;}}
function showErr(m){$("errBox").textContent=m;$("errBox").className="err show";$("okBox").className="okmsg";}
function showOk(m){$("okBox").textContent=m;$("okBox").className="okmsg show";$("errBox").className="err";}
$("writeBtn").addEventListener("click",function(){
 var r=clientWrite($("wKey").value,$("wVal").value);
 if(!r.ok)showErr(r.error);else showOk("Write accepted by leader N"+(r.leader+1)+" at log index "+r.index+". Watch it replicate and commit (green chips).");
});
$("pauseBtn").addEventListener("click",function(){running=!running;$("pauseBtn").textContent=running?"Pause":"Resume";});
$("electBtn").addEventListener("click",forceElection);
$("resetBtn").addEventListener("click",reset);
$("partBtn").addEventListener("click",function(){setPartition(true);});
$("healBtn").addEventListener("click",function(){setPartition(false);});
$("speedSel").addEventListener("change",function(){cfg.speed=parseFloat($("speedSel").value);saveCfg();});
$("electRange").addEventListener("input",function(){cfg.electBase=parseInt($("electRange").value,10);$("electVal").textContent=cfg.electBase;saveCfg();});
$("hbRange").addEventListener("input",function(){cfg.heartbeat=parseInt($("hbRange").value,10);$("hbVal").textContent=cfg.heartbeat;saveCfg();});
$("electRange").value=cfg.electBase;$("electVal").textContent=cfg.electBase;
$("hbRange").value=cfg.heartbeat;$("hbVal").textContent=cfg.heartbeat;$("speedSel").value=String(cfg.speed);
buildSvg();buildCards();
ev("Cluster started: 5 followers, waiting for first election timeout…");
render();
setInterval(function(){if(running)step(50*cfg.speed);},50);
window.DistLab={nodes:function(){return nodes;},step:step,clientWrite:clientWrite,kill:kill,restart:restart,
 setPartition:setPartition,forceElection:forceElection,reset:reset,getLeader:getLeader,
 setConfig:function(c){Object.assign(cfg,c);saveCfg();},getConfig:function(){return cfg;},
 isPartitioned:function(){return partitioned;},events:function(){return events;},now:function(){return now;}};

// Maru docs home page: hero animation, how-it-works steps, setup chooser, pool sizing.
(function(){
const $=id=>document.getElementById(id);
if(!$('hero'))return;
const RMO=matchMedia('(prefers-reduced-motion: reduce)').matches;
const KC=['#c2610f','#e08a3c','#eeb27a','#f6d6b3'];
const T=(x,y,t,o={})=>`<text x="${x}" y="${y}" font-size="${o.s||12}" font-weight="${o.w||600}" fill="${o.f||'#121a33'}" text-anchor="${o.a||'start'}"${o.m?' font-family="JetBrains Mono,monospace"':''}>${t}</text>`;
const R=(x,y,w,h,f,o={})=>`<rect x="${x}" y="${y}" width="${w}" height="${h}" rx="${o.rx??6}" fill="${f}"${o.st?` stroke="${o.st}" stroke-width="${o.sw||1.5}"`:''}${o.d?` stroke-dasharray="${o.d}"`:''}${o.op!=null?` opacity="${o.op}"`:''}/>`;
const PL=(p,c,w,o={})=>`<polyline points="${p.map(q=>q.join(',')).join(' ')}" fill="none" stroke="${c}" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round"${o.d?` stroke-dasharray="${o.d}"`:''}${o.op!=null?` opacity="${o.op}"`:''}/>`;
const clamp=v=>Math.max(0,Math.min(1,v));
function along(p,f){let L=0;const s=[];for(let i=1;i<p.length;i++){const d=Math.hypot(p[i][0]-p[i-1][0],p[i][1]-p[i-1][1]);s.push(d);L+=d;}
  let d=clamp(f)*L,i=0;while(i<s.length-1&&d>s[i]){d-=s[i];i++;}const a=p[i],b=p[i+1],k=s[i]?d/s[i]:1;return[a[0]+(b[0]-a[0])*k,a[1]+(b[1]-a[1])*k];}

/* ---------- hero ---------- */
const hero=$('hero');
const ENG=[{n:'A',cx:96},{n:'B',cx:256},{n:'C',cx:416}];
const LEN=[['6.5K',6505,301,82],['8K',8191,388,100],['16K',16381,897,179],['32K',32767,2284,339]];
let li=3,PRE=2284,LOAD=339;const BW=122,px=ms=>ms/2284*BW;
const SLOT=(c,r)=>[40+c*34,318+r*34];
const GREY=[0,1,2,10,11,17,18,26,27,28,33];
const XS=[5,6,7,8];
const gpu=(e,i)=>[ENG[e].cx-61+i*20+8,96];
const lane=e=>[[ENG[e].cx+40,140],[ENG[e].cx+40,160],[570,160],[570,140]];
const kvPath=(e,i)=>{const[sx,sy]=SLOT(XS[i],0);return[gpu(e,i),[ENG[e].cx-30,150],[ENG[e].cx-30,250],[sx+13,sy+13]];};
let mode='on',t0=0,raf=0;
const plan=()=>mode==='on'?[{e:0,k:'pre',s:300},{e:1,k:'load',s:PRE+2400},{e:2,k:'load',s:PRE+4900}]:[{e:0,k:'pre',s:300},{e:1,k:'pre',s:PRE+600},{e:2,k:'pre',s:2*PRE+900}];
const endT=()=>mode==='on'?PRE+8000:3*PRE+2200;
const sec=ms=>(ms/1000).toFixed(2)+' s';
function heroStatic(){let s='';
  ENG.forEach(g=>{s+=PL([[g.cx-30,140],[g.cx-30,250]],'rgba(255,255,255,.16)',10)+PL(lane(ENG.indexOf(g)),'#ffd666',2,{d:'2 6',op:.6});});
  s+=T(76,212,'KV bytes',{s:11,f:'#c9d3ff'})+T(300,178,'keys and locations',{s:11,f:'#ffd666',a:'middle'});
  s+=R(20,250,610,170,'rgba(255,255,255,.07)',{rx:14,st:'rgba(255,255,255,.3)',sw:1})+T(40,280,'Shared KV pool',{s:15,w:700,f:'#fff'})+T(40,300,'shared CXL · node DRAM or CXL · memory node over RDMA',{s:12,w:500,f:'#b8c4ff'});
  s+='<g id="hdyn"></g>';hero.innerHTML=s;}
function heroFrame(t){const P=plan();let s='';
  const st={gpuFill:[0,0,0],bar:[null,null,null],chip:[0,0,0],pool:[0,0,0,0],commit:false,hit:false,cat:''};
  for(const ev of P){const{e,s:a}=ev;if(t>=a-200)st.chip[e]=1;
    if(ev.k==='pre'){const f=clamp((t-a)/PRE);st.gpuFill[e]=Math.floor(f*4+1e-9);st.bar[e]={w:px(PRE)*f,c:'#e08a3c',lab:f>=1?'TTFT '+sec(PRE)+' · prefill':t>=a?'prefill…':''};
      if(mode==='on'&&e===0){for(let i=0;i<4;i++){const b=a+PRE+150+i*130,f2=(t-b)/650;if(f2>=0&&f2<1)s+=`<rect x="${along(kvPath(0,i),f2)[0]-7}" y="${along(kvPath(0,i),f2)[1]-7}" width="14" height="14" rx="2" fill="${KC[i]}" stroke="rgba(0,0,0,.35)"/>`;if(f2>=1)st.pool[i]=1;}
        const r=a+PRE+1250,f3=(t-r)/500;if(f3>=0&&f3<1)s+=dot(lane(0),f3,'REGISTER ×4');if(f3>=1)st.commit=true;}}
    else{const f1=(t-a-100)/450,f2=(t-a-550)/450;if(f1>=0&&f1<1)s+=dot(lane(e),f1,'LOOKUP');if(f2>=0&&f2<1)s+=dot(lane(e).slice().reverse(),f2,'hit ×4');if(f1>=0&&t<a+2400)st.hit=true;
      let n=0;for(let i=0;i<4;i++){const b=a+1000+i*130,f=(t-b)/650,p=kvPath(e,i).slice().reverse();if(f>=0&&f<1){const q=along(p,f);s+=`<rect x="${q[0]-7}" y="${q[1]-7}" width="14" height="14" rx="2" fill="${KC[i]}" stroke="rgba(0,0,0,.35)"/>`;}if(f>=1)n++;}
      st.gpuFill[e]=n;const b0=a+2050,f=clamp((t-b0)/LOAD);if(t>=b0)st.bar[e]={w:px(LOAD)*f,c:'#2447d6',lab:f>=1?'TTFT '+sec(LOAD)+' · load':''};}}
  for(let c=0;c<17;c++)for(let r=0;r<2;r++){const[x,y]=SLOT(c,r),i=r?-1:XS.indexOf(c);let f='rgba(255,255,255,.12)',op=1;
    if(GREY.includes(c+r*17))f='#7d8bb8';if(i>=0&&st.pool[i]){f=KC[i];op=st.commit?1:.5;}s+=R(x,y,26,26,f,{rx:4,op});}
  if(st.commit)s+=R(SLOT(5,0)[0]-4,SLOT(5,0)[1]-4,4*34+0,34,'none',{rx:6,st:'#fff',sw:1.5});
  ENG.forEach((g,e)=>{const x=g.cx-75;s+=R(x,34,150,106,'#fff',{rx:12})+T(x+14,58,'Engine '+g.n,{s:15,w:700})+T(x+14,76,'vLLM + Maru',{s:11.5,w:500,f:'#545e78'});
    for(let i=0;i<4;i++)s+=R(g.cx-61+i*20,88,16,16,i<st.gpuFill[e]?KC[i]:'#e6eaf5',{rx:3});
    s+=T(g.cx+26,100,'GPU',{s:10.5,w:500,f:'#8a93ad'});
    s+=R(g.cx-61,112,BW,9,'#e6eaf5',{rx:4});const b=st.bar[e];if(b){s+=R(g.cx-61,112,Math.max(b.w,b.w>0?3:0),9,b.c,{rx:4});s+=T(g.cx-61,134,b.lab,{s:11,w:600,f:b.c==='#2447d6'?'#2447d6':'#a35210'});}
    if(st.chip[e])s+=R(g.cx-58,6,116,20,'#ffd666',{rx:10})+T(g.cx,20,LEN[li][0]+'-token prompt',{s:11,w:700,a:'middle'});});
  s+=R(505,34,128,106,'#d4f3e2',{rx:12,st:'#3c8a5c',d:'5 3'})+T(517,58,'MaruServer',{s:14,w:700})+T(517,75,'key → location',{s:11.5,w:500,f:'#36564a'});
  if(mode==='off')s+=T(517,106,'not used',{s:11.5,w:500,f:'#6b8a7a'});
  else if(st.commit)s+=R(513,90,112,24,'#fff',{rx:5,st:st.hit?'#2447d6':'#b7d9c6',sw:st.hit?2.5:1})+T(569,106,'X0–X3 → p5–p8',{s:10.5,m:1,a:'middle'});
  $('hdyn').innerHTML=s;}
function dot(p,f,lab){const[x,y]=along(p,f),w=lab.length*6.4+14;return`<circle cx="${x}" cy="${y}" r="5.5" fill="#ffd666" stroke="#7a6410"/><rect x="${x-w/2}" y="${y-27}" width="${w}" height="18" rx="9" fill="#ffd666"/>`+T(x,y-14,lab,{s:10.5,w:700,a:'middle'});}
function play(){cancelAnimationFrame(raf);const E=endT();if(RMO){heroFrame(E);return;}t0=performance.now();
  const loop=n=>{const t=n-t0;heroFrame(Math.min(t,E));if(t<E)raf=requestAnimationFrame(loop);};raf=requestAnimationFrame(loop);}
function setLen(i){li=i;[,,PRE,LOAD]=LEN[i];document.querySelectorAll('[data-len]').forEach(b=>b.setAttribute('aria-pressed',+b.dataset.len===i));
  $('hero').setAttribute('aria-label',`Engine A runs prefill on a ${LEN[i][1].toLocaleString('en-US')}-token prompt for ${sec(PRE)} and stores its KV in a shared pool, registering the keys with MaruServer. Engines B and C look the keys up and load the KV in ${sec(LOAD)} each.`);
  $('herocap').textContent=`TTFT is the time from receiving a request to its first output token. Bars and animation run at the measured times: Llama-3.1-8B on vLLM 0.22.1, ${LEN[i][1].toLocaleString('en-US')}-token prompt, median of 5 prompts. Prefill takes ${PRE.toLocaleString('en-US')} ms; loading the KV that another engine stored on a memory node (CXL DRAM over RoCE) takes ${LOAD} ms, ${(PRE/LOAD).toFixed(1)}× less. Packet motion is illustrative.`;play();}
document.querySelectorAll('[data-len]').forEach(b=>b.onclick=()=>setLen(+b.dataset.len));
function setMode(m){mode=m;$('m-on').setAttribute('aria-pressed',m==='on');$('m-off').setAttribute('aria-pressed',m==='off');play();}
$('m-on').onclick=()=>setMode('on');$('m-off').onclick=()=>setMode('off');$('replay').onclick=play;
heroStatic();setLen(3);

/* ---------- how it works ---------- */
const how=$('how');
const PART={sys:['#9fb3c8','sys'],X1:[KC[0],'X·1'],X2:[KC[1],'X·2'],X3:[KC[2],'X·3'],Q1:['#ff7aa2','Q1'],Q2:['#7bd88f','Q2']};
const REQS=[{n:'Request 1',p:['sys','X1','X2','X3','Q1'],k:['a1f0','7c22','93be','0d4e','5f10'],y:84},{n:'Request 2',p:['sys','X1','X2','X3','Q2'],k:['a1f0','7c22','93be','0d4e','e2b7'],y:206}];
const STEPS=[
 'The connector splits each prompt into fixed-size chunks. Each chunk\'s key hashes the chunk together with the key before it, so two prompts that start the same way share every key up to their first different chunk.',
 'Engine A finds no stored keys and runs prefill. It copies the new KV straight from GPU memory into five pool pages, then registers each key\'s location with MaruServer. The KV bytes never pass through the server.',
 'Engine B receives request 2 and asks MaruServer where its five keys are. The first four were registered by engine A, so it gets four locations; the fifth key is new.',
 'Engine B copies the four chunks from the pool into GPU memory and runs prefill only for the last chunk. It then stores that chunk the same way engine A did, so the next request can reuse it.'];
let step=0,auto=true,timer=0;
const HA=[[520,92],[600,92]],HB=[[520,268],[556,268],[556,150],[600,150]],KA=[[520,128],[578,128],[578,236],[600,236]],KB=[[520,300],[600,300]];
function howDraw(){const k=step;let s='';
  s+=R(16,16,322,368,'#fff',{rx:12})+T(34,46,'Prompts → chunk keys',{s:15,w:700});
  REQS.forEach((q,ri)=>{s+=T(34,q.y-12,q.n,{s:12,w:700,f:'#545e78'});
    q.p.forEach((p,i)=>{const x=34+i*58,hit=(k===2||k===3)&&ri===1&&i<4,miss=(k>=2)&&ri===1&&i===4,act=k===0||(k===1&&ri===0)||ri===1&&k>=2;
      s+=R(x,q.y,52,34,PART[p][0],{rx:6,op:act?1:.4,st:hit?'#2447d6':miss?'#c0392b':null,sw:3})+T(x+26,q.y+22,PART[p][1],{s:12,a:'middle',f:'#121a33'});
      const same=k===0&&i<4;s+=T(x+26,q.y+54,q.k[i],{s:11.5,m:1,a:'middle',f:same?'#2447d6':i===4&&k===0?'#c0392b':'#545e78',w:same?700:400});});});
  s+=T(34,312,'key(n) = hash(key(n−1), chunk n)',{s:12,m:1,f:'#36415a'})+T(34,336,'Same prefix → same keys',{s:13,f:'#36415a'})+T(34,358,'First different chunk → new keys after it',{s:13,f:'#36415a'});
  const on=(a)=>a.includes(k)?1:.15;
  s+=PL(KA,'rgba(255,255,255,.85)',8,{op:on([1])})+PL(KB,'rgba(255,255,255,.85)',8,{op:on([3])})+PL(HA,'#ffd666',2.5,{d:'2 6',op:on([1])})+PL(HB,'#ffd666',2.5,{d:'2 6',op:on([2])});
  if(k===1)s+=T(560,84,'REGISTER ×5',{s:11,w:700,f:'#ffd666',a:'middle'})+T(585,186,'KV',{s:11,w:700,f:'#fff'});
  if(k===2)s+=T(560,142,'LOOKUP ×5',{s:11,w:700,f:'#ffd666',a:'middle'});
  if(k===3)s+=T(560,292,'KV ×4',{s:11,w:700,f:'#fff',a:'middle'});
  [['Engine A',56,1],['Engine B',232,3]].forEach(([n,y,me])=>{const busy=(me===1&&k===1)||(me===3&&k===3);
    s+=R(368,y,152,96,busy?'#fff2e2':'#fff',{rx:12,st:busy?'#e08a3c':null,sw:2})+T(382,y+24,n,{s:15,w:700})+T(382,y+42,'vLLM · MaruHandler',{s:11.5,w:500,f:'#545e78'});
    for(let i=0;i<5;i++){let f='#e6eaf5';const src=me===1?REQS[0]:REQS[1];
      if(me===1&&k>=1)f=PART[src.p[i]][0];if(me===3&&k===3)f=PART[src.p[i]][0];
      s+=R(382+i*24,y+56,18,18,f,{rx:3,st:me===3&&k===3&&i===4?'#e08a3c':null,sw:2});}
    s+=T(382,y+90,me===1&&k===1?'prefill 5 chunks':me===3&&k===3?'load 4 · prefill 1':'GPU KV',{s:11,w:600,f:busy?'#a35210':'#8a93ad'});});
  s+=R(600,16,344,180,'#d4f3e2',{rx:12,st:'#3c8a5c',d:'6 4'})+T(616,42,'MaruServer · catalog',{s:15,w:700})+T(616,60,'key → location (no KV bytes)',{s:11.5,w:500,f:'#36564a'});
  if(k>=1)REQS[0].k.forEach((key,i)=>{const y=72+i*23,hit=k>=2&&i<4;s+=R(612,y,320,19,'#fff',{rx:4,st:hit?'#2447d6':'#b7d9c6',sw:hit?2:1})+T(622,y+14,`${key}  →  page p${i}`,{s:11.5,m:1});});
  else s+=T(616,100,'empty',{s:12,w:500,f:'#6b8a7a'});
  s+=R(600,216,344,168,'rgba(255,255,255,.08)',{rx:12,st:'rgba(255,255,255,.3)',sw:1})+T(616,242,'Memory pool',{s:15,w:700,f:'#fff'})+T(616,260,'pages of the chosen store',{s:11.5,w:500,f:'#b8c4ff'});
  for(let i=0;i<16;i++){const c=i%8,r=Math.floor(i/8),x=616+c*40,y=280+r*46;let f='rgba(255,255,255,.12)';if(i<5&&k>=1)f=PART[REQS[0].p[i]][0];if(i===5&&k===3)f=PART.Q2[0];
    s+=R(x,y,32,32,f,{rx:4,op:i===5&&k===3?.55:1,st:k===3&&i<4?'#fff':null,sw:2})+T(x+16,y+44,'p'+i,{s:10,w:500,f:'#9aa6d0',a:'middle'});}
  how.innerHTML=s;$('hownow').textContent=STEPS[k];
  for(let i=0;i<4;i++)$('st'+i).setAttribute('aria-current',i===k?'step':'false');}
for(let i=0;i<4;i++)$('st'+i).onclick=()=>{auto=false;clearInterval(timer);step=i;howDraw();};
howDraw();if(!RMO)timer=setInterval(()=>{if(!auto)return;step=(step+1)%4;howDraw();},5200);

/* ---------- setups ---------- */
const D='source/';
const box=(x,y,w,h,t,sub,o={})=>R(x,y,w,h,o.f||'#fff',{rx:10,st:o.st,d:o.d})+T(x+w/2,y+(sub?h/2-2:h/2+5),t,{s:o.s||13,w:700,a:'middle',f:o.tf||'#121a33'})+(sub?T(x+w/2,y+h/2+14,sub,{s:10.5,w:500,a:'middle',f:o.sf||'#545e78'}):'');
const grp=(x,y,w,h,t,c)=>R(x,y,w,h,'rgba(255,255,255,.06)',{rx:12,st:c||'rgba(255,255,255,.35)',sw:1})+T(x+12,y+20,t,{s:12,w:700,f:c||'#c9d3ff'});
const thick=(p,lab,lx,ly)=>PL(p,'#e08a3c',6)+(lab?T(lx,ly,lab,{s:11,w:700,f:'#f6c08c'}):'');
const thin=p=>PL(p,'#ffd666',2,{d:'2 6'});
const CAT=(sub)=>box(334,110,96,64,'MaruServer',sub,{f:'#d4f3e2',st:'#3c8a5c',d:'5 3'});
const svc=(x,y,w,h,t,sub,dash)=>box(x,y,w,h,t,sub,{f:'#f1ebff',st:'#a78bfa',d:dash?'5 3':null,s:12,tf:'#4c1d95',sf:'#6d28d9'});
const own=(x,y1,y2)=>PL([[x,y1],[x,y2]],'#c4b5fd',1.5);
const SU=[
 {svg:grp(10,10,140,80,'Host A')+box(24,36,112,40,'vLLM')+grp(170,10,140,80,'Host B')+box(184,36,112,40,'vLLM')+box(10,108,300,28,'CXL switch','',{f:'#2c3a4f',tf:'#fff',s:12})+box(10,154,300,46,'Shared CXL pool','mapped directly by every host',{f:'#e9eef3'})+thick([[80,76],[80,108]],'map',88,98)+thick([[240,76],[240,108]])+thick([[160,136],[160,154]])+own(100,200,222)+svc(10,222,180,48,'Resource Manager','allocates CXL memory')+CAT('--backend cxl'),
  alt:'CXL memory pool: the vLLM engine on host A and on host B maps the shared CXL pool behind a CXL switch directly. The Resource Manager allocates the memory of the pool to every host. MaruServer runs as maru-server --backend cxl.',
  facts:[['Engines that share','Every host that maps the same CXL pool'],['You run','<code>maru-resource-manager</code> and <code>maru-server --backend cxl</code>'],['When the pool is full','A new region cannot be allocated, so that store is skipped'],['Works with','vLLM, LMCache, SGLang HiCache, NVIDIA Dynamo'],['Needs','CXL memory exposed as <code>/dev/dax*</code> on each host; BIOS setup for CXL']],
  go:['Shared CXL',D+'getting_started/deployments/shared_cxl.html']},
 {svg:grp(10,10,300,270,'GPU node')+box(30,38,116,40,'vLLM 1')+box(174,38,116,40,'vLLM 2')+box(30,122,260,46,'DRAM or local CXL pool','',{f:'#e9eef3'})+thick([[88,78],[88,122]],'map, copy',96,104)+thick([[232,78],[232,122]])+own(92,168,196)+own(228,168,196)+svc(30,196,124,48,'maru-storage','--role gpu')+svc(166,196,124,48,'Resource Manager','allocates CXL memory',1)+CAT('--backend node'),
  alt:'Local memory pool: vLLM 1 and vLLM 2 map and copy KV to the DRAM or local CXL pool on the node. maru-storage --role gpu runs on the node and owns the pool; when the pool is local CXL, the Resource Manager on the node allocates its memory. MaruServer runs as maru-server --backend node.',
  facts:[['Engines that share','All engines on this GPU node'],['You run',"<code>maru-server --backend node</code> and <code>maru-storage --role gpu</code>; add the Resource Manager for local CXL"],['When the pool is full','New stores are skipped; stored keys stay'],['Works with','vLLM (<code>MaruKVConnector</code>), NVIDIA Dynamo through its vLLM workers'],['Needs','An NVIDIA GPU; a CXL device only for <code>local_cxl</code>']],
  go:['Quick start',D+'getting_started/quick_start.html']},
 {svg:grp(10,10,140,122,'GPU node A')+box(20,34,120,32,'vLLM')+svc(46,76,94,46,'maru-storage','--role gpu')+grp(170,10,140,122,'GPU node B')+box(180,34,120,32,'vLLM')+svc(180,76,94,46,'maru-storage','--role gpu')+grp(10,160,300,120,'','#c4b5fd')+T(160,180,'Memory node',{s:12,w:700,f:'#c4b5fd',a:'middle'})+box(24,188,272,34,'DRAM or CXL pool','',{f:'#e9eef3'})+thick([[30,66],[30,188]],'RDMA',38,150)+thick([[290,66],[290,188]])+own(94,222,228)+own(234,222,228)+svc(24,228,140,44,'maru-storage','--role memory')+svc(172,228,124,44,'Resource Manager','allocates CXL memory',1)+CAT('--backend node'),
  alt:'RDMA memory pool: the vLLM engine on GPU node A and on GPU node B transfers KV over RDMA to the DRAM or CXL pool on the memory node. Each GPU node runs maru-storage --role gpu; the memory node runs maru-storage --role memory, which owns the pool, and, when the pool is CXL, the Resource Manager allocates its memory. MaruServer runs as maru-server --backend node.',
  facts:[['Engines that share','Every GPU node that uses the same memory node'],['You run','<code>maru-server --backend node</code>, <code>maru-storage --role gpu</code> on each GPU node, <code>maru-storage --role memory</code> on the memory node'],['When the pool is full','Unpinned keys are evicted, least recently used first, across all writers'],['Works with','vLLM (<code>MaruKVConnector</code>), NVIDIA Dynamo through its vLLM workers'],['Needs','RDMA NICs and NIXL/UCX on GPU and memory nodes; no CXL on GPU nodes']],
  go:['Memory node over RDMA',D+'getting_started/deployments/memory_node.html']}];
function setSu(i){const u=SU[i];$('mini').innerHTML=u.svg;$('mini').setAttribute('aria-label',u.alt);$('facts').innerHTML=u.facts.map(([a,b])=>`<dt>${a}</dt><dd>${b}</dd>`).join('');
  $('start').textContent='Start here: '+u.go[0];$('start').href=u.go[1];for(let j=0;j<3;j++)$('su'+j).setAttribute('aria-pressed',j===i);}
for(let j=0;j<3;j++)$('su'+j).onclick=()=>setSu(j);setSu(1);


/* ---------- sizing ---------- */
const MOD=[['Qwen3-0.6B',28,8,128],['Llama-3.1-8B',32,8,128],['Qwen3-8B',36,8,128],['Qwen3-32B',64,8,128],['Llama-3.1-70B',80,8,128]];
const POOL=[['16 GiB',16],['256 GiB',256],['1 TiB',1024],['4 TiB',4096]];
let cm=1,cp=2;const GiB=2**30;
const fmtG=b=>b>=1024*GiB?(b/1024/GiB).toFixed(b>=10*1024*GiB?0:1)+' TiB':b>=GiB?(b/GiB).toFixed(b>=10*GiB?0:1)+' GiB':(b/2**20).toFixed(0)+' MiB';
const fmtT=t=>t>=1024?(t/1024).toFixed(t%1024?1:0)+'K':String(t);
$('c-model').innerHTML=MOD.map((m,i)=>`<button data-i="${i}">${m[0]}</button>`).join('');
$('c-pool').innerHTML=POOL.map((m,i)=>`<button data-i="${i}">${m[0]}</button>`).join('');
function calc(){const[mn,L,H,D]=MOD[cm],bpt=L*H*D*2*2;
  const tok=Math.round(2**+$('c-len').value/256)*256,n=Math.max(1,Math.round(10**+$('c-n').value));
  const per=tok*bpt,need=per*n,cap=POOL[cp][1]*GiB,fit=Math.floor(cap/per),ok=need<=cap;
  $('c-len-o').textContent=fmtT(tok)+' tokens';$('c-n-o').textContent=n.toLocaleString('en-US');
  $('c-fit').textContent=ok?fmtG(need):fmtG(need-cap)+' short';$('c-fit').className='num'+(ok?'':' bad');
  $('c-msg').innerHTML=ok?`of the ${POOL[cp][0]} pool holds all ${n.toLocaleString('en-US')} prefixes; ${fmtG(cap-need)} stays free.`:`The ${POOL[cp][0]} pool holds ${fit.toLocaleString('en-US')} of the ${n.toLocaleString('en-US')} prefixes.`;
  const sc=Math.max(need,cap)*1.04,pc=v=>(v/sc*100).toFixed(2)+'%';
  $('c-track').innerHTML=`<span class="need" style="width:${pc(Math.min(need,cap))}"></span>`+(ok?'':`<span class="over" style="left:${pc(cap)};width:${pc(need-cap)}"></span>`)+`<span class="cap" style="left:${pc(cap)}"></span>`;
  $('c-max').textContent=fmtG(sc);
  $('c-per').textContent=`${mn}: ${(bpt/1024).toFixed(0)} KiB of KV per token (${L} layers × ${H} KV heads × ${D} × 2 × 2 bytes), so one ${fmtT(tok)}-token prefix holds ${fmtG(per)}. Orange is the KV you want to keep, the black line is the pool size.`;
  document.querySelectorAll('#c-model button').forEach(b=>b.setAttribute('aria-pressed',+b.dataset.i===cm));
  document.querySelectorAll('#c-pool button').forEach(b=>b.setAttribute('aria-pressed',+b.dataset.i===cp));}
$('c-model').onclick=e=>{const b=e.target.closest('button');if(b){cm=+b.dataset.i;calc();}};
$('c-pool').onclick=e=>{const b=e.target.closest('button');if(b){cp=+b.dataset.i;calc();}};
$('c-len').oninput=calc;$('c-n').oninput=calc;calc();

/* ---------- copy ---------- */
document.querySelectorAll('.code button').forEach(b=>b.onclick=async()=>{try{await navigator.clipboard.writeText(b.nextElementSibling.textContent);b.textContent='Copied';}catch(e){b.textContent='Select and copy';}setTimeout(()=>b.textContent='Copy',1600);});

/* ---------- results ---------- */
const TT=[['16K',118,316],['32K',207,705],['64K',405,1546],['128K',784,3032]];
$('ttft').innerHTML=TT.map(([n,m,l])=>`<div class="row"><span>${n}</span><div class="bar"><div><b style="width:${m/3032*100}%;background:var(--blue)"></b></div><em>${m} ms</em></div><div class="bar"><div><b style="width:${l/3032*100}%;background:#c9cfdd"></b></div><em>${l.toLocaleString('en-US')} ms</em></div></div>`).join('');
const TP=[['Maru',173.7,'var(--blue)'],['LMCache P2P',121.7,'#c9cfdd'],['Recompute',13.6,'#e08a3c']];
$('tpj').innerHTML=TP.map(([n,v,c])=>`<div class="row" style="grid-template-columns:7.5em minmax(0,1fr)"><span style="grid-row:auto;font-size:14px">${n}</span><div class="bar"><div><b style="width:${v/173.7*100}%;background:${c}"></b></div><em>${v} tok/J</em></div></div>`).join('');

/* ---------- docs map ---------- */
const MAP=[
 ['Learn','What Maru stores and how it moves',[['How Maru works','design_doc/architecture_overview.html'],['Memory model','design_doc/memory_model.html'],['KV cache management','design_doc/kv_cache_management.html'],['Consistency and safety','design_doc/consistency_and_safety.html']]],
 ['Deploy','Get a pool running',[['Installation','getting_started/installation.html'],['Quick start','getting_started/quick_start.html'],['Shared CXL','getting_started/deployments/shared_cxl.html'],['Memory node over RDMA','getting_started/deployments/memory_node.html'],['CXL system setup','getting_started/bios_setup.html']]],
 ['Connect an engine','Settings per serving framework',[['vLLM','integration/vllm.html'],['LMCache','integration/lmcache.html'],['SGLang HiCache','integration/sglang.html'],['NVIDIA Dynamo','integration/dynamo.html'],['Supported models','integration/supported_models.html']]],
 ['Operate','Watch, tune and recover',[['Pool capacity and recovery on the node backend','design_doc/node_storage_service.html'],['Prefetch hints','design_doc/read_hints.html'],['maru-rm-ctl','api_reference/maru_rm_ctl.html'],['Examples','getting_started/examples/index.html']]],
 ['Reference','APIs and internals',[['Python API','api_reference/api.html'],['Configuration','api_reference/config.html'],['Handler plugins','api_reference/plugins.html'],['MaruServer','design_doc/maru_server.html'],['Resource Manager','design_doc/maru_resource_manager.html'],['MaruFS (proposal)','design_doc/maru_fs.html']]]];
$('map').innerHTML=MAP.map(([h,p,ls])=>`<div><h3>${h}</h3><p>${p}</p><ul>${ls.map(([n,u])=>`<li><a href="${D+u}">${n}</a></li>`).join('')}</ul></div>`).join('');
})();

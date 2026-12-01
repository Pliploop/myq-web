"use strict";
(() => {
 const $ = id => document.getElementById(id);
 const S = {snapshot:null,connection:null,demo:false,active:false,range:"24h",partition:"all",job:"all",metric:"gpu_percent",priority:"fairshare",activity:"outcomes",index:null,samples:[],points:[],outcomes:[],cache:new Map(),epoch:0,charts:[],resolution:900,detail:null};
 const NS="http://www.w3.org/2000/svg", colors=["var(--accent)","var(--amber)","var(--green)","var(--text)"];
 const finite = n => typeof n==="number" && Number.isFinite(n);
 const fmt = (n,d=1) => finite(n)?new Intl.NumberFormat(undefined,{maximumFractionDigits:d}).format(n):"—";
 const text = (id,value) => {$(id).textContent=String(value);};
 const date = value => {const n=Date.parse(/[zZ]|[+-]\d\d:\d\d$/.test(value||"")?value:value+"Z");return Number.isFinite(n)?n/1000:null;};
 const node = (tag,content,className) => {const e=document.createElement(tag);if(content!==undefined)e.textContent=content;if(className)e.className=className;return e;};
 const svgNode = (tag,attributes) => {const e=document.createElementNS(NS,tag);for(const [k,v] of Object.entries(attributes||{}))e.setAttribute(k,String(v));return e;};
 const mean = values => {values=values.filter(finite);return values.length?values.reduce((a,b)=>a+b,0)/values.length:null;};
 const median = values => {values=values.filter(finite).sort((a,b)=>a-b);return values.length?(values[Math.floor((values.length-1)/2)]+values[Math.floor(values.length/2)])/2:null;};
 const duration = n => !finite(n)?"—":n>=86400?fmt(n/86400)+"d":n>=3600?fmt(n/3600)+"h":fmt(n/60,0)+"m";
 function windowRange(){
  const end=S.customEnd||Date.now()/1000;
  const spans={"1h":3600,"6h":21600,"24h":86400,"7d":604800,"30d":2592000};
  return S.range==="custom"?[S.customStart||end-86400,S.customEnd||end]:[end-spans[S.range],end];
 }
 function values(sample){return S.partition==="all"?sample.totals:sample.partitions?.[S.partition];}
 function sourceJob(){return S.detail?.job||S.snapshot?.jobs.find(j=>j.id===S.job);}
 function pointObjects(data){
  if(!Array.isArray(data.fields)||!Array.isArray(data.points)||data.points.length>600000)throw Error("Invalid job history");
  return data.points.map(row=>Object.fromEntries(data.fields.map((k,i)=>[k,row[i]])));
 }
 function status(value){text("profile-status",value);}
 function reset(){S.epoch++;S.index=null;S.samples=[];S.points=[];S.outcomes=[];S.detail=null;S.cache.clear();S.job="all";}
 async function read(path,limit=6000000){
  if(S.cache.has(path))return S.cache.get(path);
  const c=S.connection;if(!c)throw Error("Connect your private data repository or open a Profile history bundle.");
  const url="https://api.github.com/repos/"+c.repo.split("/").map(encodeURIComponent).join("/")+"/contents/"+path.split("/").map(encodeURIComponent).join("/")+"?ref="+encodeURIComponent(c.branch);
  const response=await fetch(url,{headers:{Accept:"application/vnd.github.raw+json",Authorization:"Bearer "+c.token},cache:"no-store",signal:AbortSignal.timeout(20000)});
  if(!response.ok)throw Error(response.status===404?"Profile history has not been published yet.":"History request returned "+response.status+". Check repository access.");
  const raw=await response.text();if(raw.length>limit)throw Error("History file is unexpectedly large.");
  const result=JSON.parse(raw);
  if(result.schema_version!==1||result.user!==S.snapshot?.user)throw Error("History does not match this queue snapshot.");
  if(c!==S.connection)throw Error("Connection changed");
  S.cache.set(path,result);return result;
 }
 async function limited(items,fn){
  const result=new Array(items.length);let next=0;
  await Promise.all(Array.from({length:Math.min(4,items.length)},async()=>{while(next<items.length){const i=next++;result[i]=await fn(items[i]);}}));return result;
 }
 function validateIndex(index){
  if(!Array.isArray(index.days)||index.days.length>100||!index.days.every(d=>/^\d{4}-\d{2}-\d{2}$/.test(d))||!Array.isArray(index.hours)||index.hours.length>60||!index.hours.every(h=>/^\d{4}-\d{2}-\d{2}T\d{2}$/.test(h))||!Array.isArray(index.jobs)||index.jobs.length>50000)throw Error("Unsupported history index");
  return index;
 }
 async function loadHistory(force=false){
  if(!S.active)return;
  const epoch=++S.epoch;
  if(S.demo){makeDemo();render();return;}
  if(!S.snapshot){status("Connect a snapshot or choose View demo on Queue to explore Profile.");render();return;}
  if(!S.connection){
   if(S.snapshot.profile_history){const h=S.snapshot.profile_history;S.index=h.index;S.samples=h.samples||[];S.outcomes=h.outcomes||[];S.points=h.job_history&&S.job===h.job_history.job?.id?pointObjects(h.job_history):[];S.detail=h.job_history||null;status("Local Profile bundle · "+(S.index?.retention_days||30)+"-day retention");}
   else status("This local snapshot contains current metrics only. Connect the data repository for recorded history.");
   render();return;
  }
  status("Loading private history…");
  try{
   if(force){S.cache.delete("history/index.json");S.cache.delete("history/outcomes.json");}
   const index=validateIndex(await read("history/index.json"));if(epoch!==S.epoch)return;S.index=index;
   const [start,end]=windowRange();
   const raw=end-start<=21600&&start>=date((index.hours[0]||"9999-01-01T00")+":00:00Z");
   const files=(raw?index.hours:index.days).filter(key=>{const a=date(key+(raw?":00:00Z":"T00:00:00Z"));return a<=end&&a+(raw?3600:86400)>start;}).map(key=>"history/"+(raw?"raw/":"daily/")+key+".json");
   if(force){for(const path of files.slice(-2))S.cache.delete(path);if(S.job!=="all")S.cache.delete("history/jobs/"+S.job+".json");}
   const [chunks,outcomes,job]=await Promise.all([limited(files,path=>read(path)),read("history/outcomes.json"),S.job!=="all"?read("history/jobs/"+S.job+".json",16000000):Promise.resolve(null)]);
   if(epoch!==S.epoch)return;
   S.samples=chunks.flatMap(c=>{if(!Array.isArray(c.samples)||c.samples.length>10000)throw Error("Invalid history samples");return c.samples;}).sort((a,b)=>a.t-b.t);
   S.resolution=raw?60:900;S.outcomes=Array.isArray(outcomes.jobs)?outcomes.jobs:[];S.detail=job;S.points=job?pointObjects(job):[];
   const unavailable=S.snapshot.profile?.errors||[];
   status(unavailable.length?unavailable.join(" · "):"Recorded history · missing readings appear as gaps.");
   render();
  }catch(error){if(epoch===S.epoch){status(error.message);S.samples=[];S.points=[];render();}}
 }
 function chart(id,series,options={}){
  const target=$(id);target.replaceChildren();
  const [start,end]=windowRange(),width=Math.max(250,target.clientWidth||450),height=215,left=55,right=16,top=14,bottom=34,w=width-left-right,h=height-top-bottom;
  const all=series.flatMap(s=>s.points.filter(p=>p[0]>=start&&p[0]<=end&&finite(p[1])));
  if(!all.length){target.append(node("div",options.empty||"No observations in this window.","chart-empty"));return;}
  let max=options.max||all.reduce((m,p)=>Math.max(m,p[1]),0)*1.1;if(max<=0)max=1;
  const svg=svgNode("svg",{viewBox:`0 0 ${width} ${height}`,role:"img","aria-label":options.label||"History chart",tabindex:"0"});
  const title=svgNode("title");title.textContent=options.label||"History chart";svg.append(title);
  const x=t=>left+(t-start)/(end-start)*w,y=n=>top+(options.invert?n/max:1-n/max)*h;
  for(let i=0;i<3;i++){
   const value=max*i/2,yy=y(value);svg.append(svgNode("line",{x1:left,x2:width-right,y1:yy,y2:yy,class:"chart-grid"}));
   const label=svgNode("text",{x:left-8,y:yy+4,"text-anchor":"end"});label.textContent=options.tick?options.tick(value):fmt(value,value<1?3:0);svg.append(label);
  }
  const tickCount=width<380?2:3;
  for(let i=0;i<tickCount;i++){
   const t=start+(end-start)*i/(tickCount-1),label=svgNode("text",{x:x(t),y:height-7,"text-anchor":i===0?"start":i===tickCount-1?"end":"middle"});
   label.textContent=new Date(t*1000).toLocaleString(undefined,end-start>172800?{month:"short",day:"numeric"}:end-start>=86400?{month:"short",day:"numeric",hour:"2-digit",minute:"2-digit"}:{hour:"2-digit",minute:"2-digit"});svg.append(label);
  }
  series.forEach((s,index)=>{
   let path="",last=null;
   for(const [t,value] of s.points){
    if(t<start||t>end)continue;
    if(!finite(value)){last=null;continue;}
    const xx=x(t),yy=y(value),gap=last&&t-last[0]>(options.gap||S.resolution*2.5);
    path+=(!last||gap?"M":options.step?"H":"L")+xx.toFixed(2)+(last&&!gap&&options.step?"V":" ")+yy.toFixed(2)+" ";
    // An isolated observation must remain visible without inventing a line.
    if(!last||gap)svg.append(svgNode("circle",{cx:xx,cy:yy,r:2,fill:colors[index%colors.length]}));
    last=[t,value];
   }
   svg.append(svgNode("path",{d:path,fill:"none",stroke:colors[index%colors.length],"stroke-width":1.7,...(index===2?{"stroke-dasharray":"4 3"}:{})}));
  });
  const cursor=svgNode("line",{x1:left,x2:left,y1:top,y2:top+h,class:"chart-cursor",visibility:"hidden"});svg.append(cursor);
  const readout=node("div","Hover or use ← / → to inspect observations.","chart-readout");readout.setAttribute("aria-live","polite");
  const times=[...new Set(series.flatMap(s=>s.points.filter(p=>p[0]>=start&&p[0]<=end).map(p=>p[0])))].sort((a,b)=>a-b);let selected=times.length-1;
  const inspect=index=>{selected=Math.min(times.length-1,Math.max(0,index));const t=times[selected];cursor.setAttribute("x1",x(t));cursor.setAttribute("x2",x(t));cursor.setAttribute("visibility","visible");const details=series.map(s=>{const p=s.points.find(p=>p[0]===t);return s.name+": "+(finite(p?.[1])?(options.value?options.value(p[1]):fmt(p[1])):"unavailable");});readout.textContent=new Date(t*1000).toLocaleString()+" · "+details.join(" · ");};
  svg.addEventListener("pointermove",event=>{const rect=svg.getBoundingClientRect(),t=start+Math.max(0,Math.min(1,((event.clientX-rect.left)/rect.width*width-left)/w))*(end-start);let best=0;for(let i=1;i<times.length;i++)if(Math.abs(times[i]-t)<Math.abs(times[best]-t))best=i;inspect(best);});
  svg.addEventListener("keydown",e=>{if(e.key==="ArrowLeft"||e.key==="ArrowRight"){e.preventDefault();inspect(selected+(e.key==="ArrowLeft"?-1:1));}});
  target.append(svg,readout);
 }
 function legend(id,names){$(id).replaceChildren();names.forEach((name,i)=>{const span=node("span"),mark=node("i");mark.style.background=colors[i%colors.length];span.append(mark,node("span",name));$(id).append(span);});}
 function options(id,items,value){const el=$(id);el.replaceChildren();for(const [v,label] of items){const o=node("option",label);o.value=v;el.append(o);}el.value=items.some(i=>i[0]===value)?value:"all";}
 const metrics={
  gpu_percent:{label:"GPU activity · % per observed GPU",suffix:"%",max:100,note:"Instantaneous device samples, averaged across observed allocated GPUs. Missing devices are excluded and remain unavailable."},
  cpu_percent:{label:"CPU efficiency · % of allocated core-time",suffix:"%",max:100,note:"CPU-time change / elapsed time / allocated cores. A first or reset sample has no interval estimate."},
  rss_bytes:{label:"RAM accounting · GiB",scale:1073741824,suffix:" GiB",note:"Sum of task-average RSS × task count across reported active steps; partial accounting is possible."},
  gpu_memory_bytes:{label:"GPU memory · GiB",scale:1073741824,suffix:" GiB",note:"Sampled memory usage summed across observed allocated GPUs."},
  gpu_peak_percent:{label:"GPU activity peak · % per task",suffix:"%",note:"Slurm task high-water marks. These are peaks, not live utilization; multi-GPU tasks can exceed 100%."},
  gpu_memory_peak_bytes:{label:"GPU memory peak · GiB per task",scale:1073741824,suffix:" GiB",note:"Highest Slurm GPU-memory task high-water mark. Not instantaneous memory usage."},
  gpu_power_watts:{label:"GPU power · watts",suffix:" W",note:"Sampled board power summed across observed allocated GPUs."},
  gpu_temperature_c:{label:"GPU temperature · °C",suffix:" °C",note:"Hottest observed allocated GPU at each sample."},
  gpus:{label:"Allocated GPUs · device count",suffix:"",note:"Resources allocated by Slurm; this is not utilization."},
  cpus:{label:"Allocated CPUs · core count",suffix:"",note:"CPU cores allocated by Slurm; this is not CPU efficiency."}
 };
 function filteredPoints(){const [start,end]=windowRange();return S.points.filter(p=>p.t>=start&&p.t<=end);}
 function metricPoints(key){
  const field={gpu_percent:"gpu_percent",gpu_memory_peak_bytes:"gpu_memory_peak_bytes"}[key]||key;
  return S.job!=="all"?filteredPoints().map(p=>[p.t,finite(p[field])?p[field]:null,null,p.gpu_percent==null&&p.cpu_percent==null?300:60]):S.samples.map(s=>[s.t,values(s)?.[key]??null,values(s)?.coverage_seconds??null,s.expected_interval_seconds||(s.source==="backfill"?300:60)]);
 }
 function integral(points,windowStart,windowEnd,limit){
  let total=0,covered=0;
  for(let i=0;i<points.length;i++){
   const [t,value]=points[i],end=Math.min(windowEnd,points[i+1]?.[0]??t);
   const gap=end-t,expected=points[i][3]||60;
   const dt=finite(points[i][2])?Math.min(points[i][2],Math.max(0,Math.min(windowEnd,t+900)-Math.max(windowStart,t))):gap<=expected*1.5?Math.max(0,end-Math.max(windowStart,t)):0;
   if(finite(value)&&dt>0){total+=value*dt;covered+=dt;}
  }
  return {total,covered};
 }
 function render(){
  const snapshot=S.snapshot,[start,end]=windowRange();
  document.querySelectorAll("[data-range]").forEach(b=>b.setAttribute("aria-pressed",String(b.dataset.range===S.range)));
  $("profile-custom").hidden=S.range!=="custom";
  const catalog=S.index?.jobs||snapshot?.jobs||[];
  const partitions=[...new Set([...catalog.map(j=>j.partition),...(snapshot?.jobs||[]).map(j=>j.partition)])].filter(Boolean).sort();
  options("profile-partition",[["all","All partitions"],...partitions.map(p=>[p,p])],S.partition);
  const candidates=catalog.filter(j=>S.partition==="all"||j.partition===S.partition).slice(0,2000);
  options("profile-job",[["all","All jobs"],...candidates.map(j=>[j.id,j.name+" / "+j.id])],S.job);
  const selected=sourceJob(),pending=(snapshot?.jobs||[]).filter(j=>j.state==="PENDING"&&(S.partition==="all"||j.partition===S.partition)).sort((a,b)=>a.partition.localeCompare(b.partition)||b.priority-a.priority||a.id.localeCompare(b.id));
  const outcomes=S.outcomes.filter(j=>(S.partition==="all"||j.partition===S.partition)&&(S.job==="all"||j.id===S.job));
  const ended=outcomes.filter(j=>date(j.end)>=start&&date(j.end)<=end);
  const started=outcomes.filter(j=>date(j.start)>=start&&date(j.start)<=end);
  const liveStarted=(snapshot?.jobs||[]).filter(j=>(S.partition==="all"||j.partition===S.partition)&&(S.job==="all"||j.id===S.job)&&!outcomes.some(o=>o.id===j.id)&&finite(date(j.start))&&date(j.start)>=start&&date(j.start)<=end);
  const waits=[...started,...liveStarted].map(j=>{const a=date(j.submit),b=date(j.start);return finite(a)&&finite(b)&&b>=a?b-a:null;});
  const gpuHours=integral(metricPoints("gpus"),start,end,S.job==="all"?S.resolution*1.5:180);
  text("profile-gpu-hours",gpuHours.covered?fmt(gpuHours.total/3600):"—");
  text("profile-coverage",gpuHours.covered?"allocated · "+fmt(100*gpuHours.covered/(end-start),0)+"% time coverage":"allocated · awaiting history");
  text("profile-cpu-efficiency",finite(mean(metricPoints("cpu_percent").map(p=>p[1])))?fmt(mean(metricPoints("cpu_percent").map(p=>p[1])))+"%":"—");
  text("profile-completed",S.index||S.demo?ended.filter(j=>j.state==="COMPLETED").length:"—");
  text("profile-failed",S.index||S.demo?ended.filter(j=>j.state!=="COMPLETED").length+" failed / cancelled / timed out":"final accounting outcomes");
  text("profile-median-wait",duration(median(waits)));
  const m=metrics[S.metric];text("profile-resource-unit",m.label);text("profile-resource-note",m.note);
  const pts=metricPoints(S.metric).map(([t,v])=>[t,finite(v)?v/(m.scale||1):null]);
  chart("profile-resource-chart",[{name:m.label.split(" · ")[0],points:pts}],{label:m.label,max:m.max,value:v=>fmt(v)+m.suffix,step:["gpus","cpus"].includes(S.metric),gap:S.job==="all"?S.resolution*2.5:180,empty:S.metric==="gpu_percent"?"No sampled GPU activity in this window. GPU peaks are available separately.":"No observations for this metric in the selected window."});
  let counts;
  if(S.job==="all")counts=["running","waiting","held"].map(key=>({name:key,points:S.samples.map(s=>[s.t,values(s)?.[key]??null])}));
  else counts=["Running","Waiting","Held"].map((name,i)=>({name,points:filteredPoints().map(p=>[p.t,i===0?(p.state==="RUNNING"?1:0):i===1?(p.state==="PENDING"&&p.priority>0?1:0):(p.state==="PENDING"&&p.priority===0?1:0)])}));
  chart("profile-count-chart",counts,{label:"Running, waiting and held job counts",step:true,gap:S.job==="all"?S.resolution*2.5:1200});
  renderPriority();
  $("profile-waiting-jobs").replaceChildren();text("profile-waiting-count",pending.length);
  for(const job of pending.slice(0,S.waitingExpanded?pending.length:12)){const row=node("tr");row.classList.toggle("selected",job.id===S.job);const first=node("td"),button=node("button",job.name);button.type="button";button.onclick=()=>{S.job=job.id;S.priority="score";$("profile-priority-mode").value="score";loadHistory();};first.append(button,node("code",job.id));row.append(first);for(const value of [job.partition,fmt(job.priority,0),job.queue_priority?fmt(job.queue_priority.higher,0)+" / "+fmt(job.queue_priority.tied,0):"—",job.reason])row.append(node("td",value));$("profile-waiting-jobs").append(row);}
  $("profile-show-waiting").hidden=pending.length<=12;text("profile-show-waiting",S.waitingExpanded?"Show first 12 jobs":"Show all "+pending.length+" waiting jobs");
  if(!pending.length){const row=node("tr"),cell=node("td","No pending jobs in this partition.");cell.colSpan=5;row.append(cell);$("profile-waiting-jobs").append(row);}
  $("profile-job-detail").hidden=!selected||S.job==="all";
  if(selected&&S.job!=="all"){
   const live=snapshot?.jobs.find(j=>j.id===S.job)||selected,f=live.priority_factors||{},q=live.queue_priority;
   text("profile-job-detail",selected.name+" / "+selected.id+" · "+selected.partition+" · account "+(live.account||"unavailable")+" · priority "+fmt(live.priority,0)+" · fair-share contribution "+fmt(f.fairshare,0)+" · nice adjustment "+fmt(f.nice,0)+(q?" · "+q.higher+" higher / "+q.tied+" tied pending tasks":"")+" · "+(live.reason||"No current queue reason")+". Priority ranks include blocked jobs and do not predict start order.");
  }
  renderActivity(ended,outcomes);
  text("profile-freshness",S.demo?"Demo / illustrative history":S.index?S.index.retention_days+"-day retention · collected "+new Date(date(S.index.updated_at)*1000).toLocaleTimeString():"History unavailable");
  text("profile-resolution",(S.job!=="all"?"Per-job samples; unchanged pending readings use 15-minute heartbeats":S.resolution===60?"Minute observations":"15-minute display summaries; choose 1h or 6h for minute detail")+" · gaps preserved · "+(S.index?.retention_days||30)+"-day dataset · graph times shown in your local timezone");
  $("profile-export").disabled=!S.samples.length;
 }
 function renderPriority(){
  const profile=S.snapshot?.profile||{},jobs=S.snapshot?.jobs||[];
  const shares=profile.associations||S.samples.at(-1)?.associations||[];
  const accounts=shares.filter(a=>S.partition==="all"||jobs.some(j=>j.partition===S.partition&&j.account===a.account)||S.index?.jobs.some(j=>j.partition===S.partition&&j.account===a.account));
  $("profile-accounts").replaceChildren();
  for(const a of accounts){
   const partitions=[...new Set([...jobs,...(S.index?.jobs||[])].filter(j=>j.account===a.account).map(j=>j.partition))].filter(p=>S.partition==="all"||p===S.partition).sort();
   const row=node("tr"),name=node("td",partitions.join(", ")||"Account association");name.append(node("small",a.account));row.append(name,node("td",fmt(a.fairshare,6)),node("td",finite(profile.weights?.PriorityWeightFairShare)&&finite(a.fairshare)?fmt(profile.weights.PriorityWeightFairShare*a.fairshare,0):"—"));$("profile-accounts").append(row);
  }
  if(!accounts.length){const row=node("tr"),cell=node("td","No fair-share observations for this selection.");cell.colSpan=3;row.append(cell);$("profile-accounts").append(row);}
  const weights=profile.weights||{};
  text("profile-priority-config",Object.keys(weights).length?"Fair-share weight "+fmt(weights.PriorityWeightFairShare,0)+" · age weight "+fmt(weights.PriorityWeightAge,0)+" · recalculated every "+(profile.priority_calculation_period||"unavailable")+". Account contributions precede job adjustments.":"Priority factors will appear after the next accounting refresh.");
  let series=[];
  if(S.priority==="fairshare"){
   text("profile-priority-unit","Fair-share factor by account");
   const selectedAccount=sourceJob()?.account;
   const names=accounts.filter(a=>S.job==="all"||!selectedAccount||a.account===selectedAccount).map(a=>a.account).slice(0,4);
   series=names.map(account=>({name:account,points:S.samples.map(s=>[s.t,s.associations?.find(a=>a.account===account)?.fairshare??null])}));
   chart("profile-priority-chart",series,{label:"Account fair-share history",gap:S.resolution*2.5,tick:v=>fmt(v,3),value:v=>fmt(v,6),empty:"Fair-share history starts with the Profile collector."});
  }else{
   const rank=S.priority==="rank";text("profile-priority-unit",rank?"Selected job priority rank · 1 is highest":"Selected job priority score");
   series=[{name:rank?"Priority rank":"Priority score",points:filteredPoints().map(p=>[p.t,rank?(finite(p.higher)?p.higher+1:null):p.priority])}];
   chart("profile-priority-chart",series,{label:rank?"Job priority rank history":"Job priority score history",step:true,invert:rank,gap:1200,empty:S.job==="all"?"Select a waiting job or choose one above.":"No priority observations in this window."});
  }
  legend("profile-priority-legend",series.map(s=>s.name));
 }
 function renderActivity(ended,outcomes){
  const [start,end]=windowRange(),span=end-start,step=span<=86400?3600:86400,buckets=[];
  for(let t=Math.floor(start/step)*step;t<end;t+=step)buckets.push({t:Math.max(t,start),a:t,b:t+step,jobs:ended.filter(j=>date(j.end)>=t&&date(j.end)<t+step)});
  let series;
  if(S.activity==="outcomes"){
   series=[{name:"Completed",points:buckets.map(b=>[b.t,b.jobs.filter(j=>j.state==="COMPLETED").length])},{name:"Failed / cancelled / timed out",points:buckets.map(b=>[b.t,b.jobs.filter(j=>j.state!=="COMPLETED").length])}];
   text("profile-activity-note","Final Slurm accounting states; leaving the queue alone is never counted as success.");
  }else if(S.activity==="wait"){
   series=[{name:"Median queue wait (hours)",points:buckets.map(b=>[b.t,median(outcomes.filter(j=>date(j.start)>=b.a&&date(j.start)<b.b).map(j=>{const a=date(j.submit),e=date(j.start);return finite(a)&&finite(e)&&e>=a?(e-a)/3600:null;}))])}];
   text("profile-activity-note","Submit-to-start wait for jobs with final accounting, grouped by start time. Empty buckets remain gaps.");
  }else{
   const points=metricPoints("gpus");series=[{name:"Allocated GPU-hours",points:buckets.map(b=>{const p=points.filter(p=>p[0]>=b.a&&p[0]<b.b);const value=integral(p,Math.max(start,b.a),Math.min(end,b.b),S.resolution*1.5);return [b.t,value.covered?value.total/3600:null];})}];
   text("profile-activity-note","Allocated GPU time integrated over observed intervals; collection gaps are excluded.");
  }
  chart("profile-activity-chart",series,{label:"Experiment outcomes and resource history",step:true,gap:step*2.5,empty:"No final accounting observations in this window."});legend("profile-activity-legend",series.map(s=>s.name));
 }
 function makeDemo(){
  const [start,end]=windowRange(),step=end-start<=21600?60:900;
  S.resolution=step;S.samples=[];
  const jobs=S.snapshot?.jobs||[];
  for(let t=Math.floor(start/step)*step,i=0;t<=end;t+=step,i++){
   const part={running:2,waiting:Math.max(1,Math.round(12+4*Math.sin(i/9))),held:3,cpus:32,gpus:3,gpu_percent:78+15*Math.sin(i/5),gpu_observed:3,cpu_percent:30+9*Math.cos(i/7),rss_bytes:(30+4*Math.sin(i/10))*1073741824,gpu_memory_bytes:31*1073741824,gpu_peak_percent:97,gpu_memory_peak_bytes:18*1073741824,gpu_power_watts:520+60*Math.sin(i/5),gpu_temperature_c:65+3*Math.sin(i/7)};
   S.samples.push({t,totals:part,partitions:{gpu:part,cpu:{...part,running:0,gpus:0,gpu_percent:null,gpu_observed:0,waiting:4,cpus:0}},associations:[{account:"research",fairshare:.2+.025*Math.sin(i/30)}]});
  }
  S.index={retention_days:30,updated_at:new Date().toISOString(),jobs:jobs.map(j=>({id:j.id,name:j.name,partition:j.partition,account:"research"}))};
  if(S.job!=="all"){
   const job=jobs.find(j=>j.id===S.job);S.detail={job:{...job,account:"research"}};S.points=S.samples.map((s,i)=>({t:s.t,state:job?.state||"PENDING",priority:2100+Math.floor(i/5),higher:Math.max(0,40-Math.floor(i/3)),tied:2,gpus:job?.state==="RUNNING"?1:0,cpus:job?.cpus||8,gpu_percent:job?.state==="RUNNING"?s.totals.gpu_percent:null,cpu_percent:job?.state==="RUNNING"?s.totals.cpu_percent:null,rss_bytes:job?.state==="RUNNING"?16*1073741824:null,gpu_peak_percent:97,gpu_memory_peak_bytes:18*1073741824}));
  }else{S.points=[];S.detail=null;}
  S.outcomes=Array.from({length:14},(_,i)=>({id:"demo-"+i,partition:i%3?"gpu":"cpu",state:i<12?"COMPLETED":"FAILED",submit:new Date((start+(end-start)*(i+1)/16-3*3600)*1000).toISOString(),start:new Date((start+(end-start)*(i+1)/16)*1000).toISOString(),end:new Date((start+(end-start)*(i+1)/16+600)*1000).toISOString()}));
  status("Demo / illustrative history · no cluster data");
 }
 function activate(profile){
  S.active=profile;$("queue-view").hidden=profile;$("profile-view").hidden=!profile;
  for(const [id,on] of [["queue-tab",!profile],["profile-tab",profile]]){$(id).classList.toggle("active",on);$(id).setAttribute("aria-selected",String(on));}
  document.title="myq / "+(profile?"Profile":"Queue");if(profile)loadHistory();
 }
 $("queue-tab").onclick=()=>activate(false);$("profile-tab").onclick=()=>activate(true);
 for(const [id,field] of [["profile-partition","partition"],["profile-job","job"]])$(id).onchange=()=>{S[field]=$(id).value;if(field==="partition"){S.job="all";S.detail=null;}loadHistory();};
 $("profile-metric").onchange=()=>{S.metric=$("profile-metric").value;render();};
 $("profile-priority-mode").onchange=()=>{S.priority=$("profile-priority-mode").value;render();};
 $("profile-activity-metric").onchange=()=>{S.activity=$("profile-activity-metric").value;render();};
 $("profile-show-waiting").onclick=()=>{S.waitingExpanded=!S.waitingExpanded;render();};
 document.querySelectorAll("[data-range]").forEach(button=>button.onclick=()=>{S.range=button.dataset.range;if(S.range!=="custom"){S.customStart=null;S.customEnd=null;loadHistory();}else{$("profile-custom").hidden=false;const [a,b]=windowRange();const local=t=>new Date(t*1000-new Date(t*1000).getTimezoneOffset()*60000).toISOString().slice(0,16);$("profile-from").value=local(a);$("profile-to").value=local(b);render();}});
 $("profile-apply").onclick=()=>{const a=Date.parse($("profile-from").value)/1000,b=Date.parse($("profile-to").value)/1000;if(!finite(a)||!finite(b)||b<=a||b-a>90*86400){status("Choose a valid window of at most 90 days.");return;}S.customStart=a;S.customEnd=b;loadHistory();};
 $("profile-export").onclick=()=>{
  const [start,end]=windowRange(),rows=[["timestamp_utc","partition","job_id","metric","value","basis"]];
  for(const [t,v] of metricPoints(S.metric))if(t>=start&&t<=end)rows.push([new Date(t*1000).toISOString(),S.partition,S.job,S.metric,finite(v)?v:"",S.job!=="all"?"job observation":S.resolution===60?"minute observation":"15-minute summary"]);
  const csv=rows.map(row=>row.map(v=>'"'+String(v).replaceAll('"','""')+'"').join(",")).join("\n"),url=URL.createObjectURL(new Blob([csv],{type:"text/csv;charset=utf-8"})),a=node("a");a.href=url;a.download="myq-profile-"+S.metric+".csv";a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);
 };
 let width=0;new ResizeObserver(entries=>{const next=entries[0].contentRect.width;if(next!==width){width=next;if(S.active)render();}}).observe($("profile-view"));
 globalThis.MyqProfile={update(context){const changed=S.connection!==context.connection||S.snapshot?.user!==context.snapshot?.user||S.demo!==context.demo;if(changed)reset();Object.assign(S,context);if(S.active)loadHistory(true);},state:S};
 render();
})();

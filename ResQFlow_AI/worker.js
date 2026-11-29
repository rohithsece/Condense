const {Kafka}=require('kafkajs');
const {evaluate}=require('./engine');
const http=require('node:http'),fs=require('node:fs'),crypto=require('node:crypto');
const prefix='brainly-lifeline_',positions=prefix+'ambulance-position',roads=prefix+'road-incident',output=prefix+'disruption-alert';
const kafka=new Kafka({clientId:'resqflow-v2',brokers:[process.env.KAFKA_BROKER||'20.219.168.118:9093'],ssl:false,sasl:{mechanism:'scram-sha-512',username:process.env.KAFKA_USERNAME,password:process.env.KAFKA_PASSWORD}});
const producer=kafka.producer(),consumer=kafka.consumer({groupId:prefix+'resqflow-v2-'+crypto.randomUUID()});
const trips=new Map(),incidents=new Map(),approved=new Map(),results=new Map(),decisions=[],timeline=[];
let ready=false,consumed=0,emitted=0,demoId=null,lastError='';
const coordinates={A:[12.90,80.10],B:[12.90,80.115],C:[12.915,80.13],H:[12.90,80.15]};
const segments=[['A','B',1,30],['B','H',3,30],['B','C',2,30],['C','H',2,30]];
function audit(type,id,message){timeline.unshift({timestamp:new Date().toISOString(),type,trip_id:id,message});timeline.length=Math.min(timeline.length,150);}
function traffic(id){return [...incidents.values()].filter(i=>!i.trip_id||i.trip_id===id);}
async function send(topic,event){await producer.send({topic,messages:[{key:event.trip_id||event.incident_id,value:JSON.stringify(event)}]});}
async function assess(id,trigger){
 const trip=trips.get(id),now=new Date().toISOString(),result=evaluate(trip,traffic(id),now,approved.get(id));
 const stale=Date.now()-Date.parse(trip.timestamp)>120000;
 const displays=(result.displays||[]).map(d=>({...d,active:d.active&&!stale,message:'AMBULANCE APPROACHING — GIVE WAY SAFELY — KEEP JUNCTION CLEAR'}));
 const event={event_type:'route_assessment',trip_id:id,vehicle_id:trip.vehicle_id,timestamp:now,source_timestamp:trigger.timestamp,event_id:trigger.event_id,synthetic:trip.synthetic===true,stale,...result,displays};
 await send(output,event);emitted++;const previous=results.get(id);results.set(id,event);
 if(previous?.status!==event.status)audit('assessment',id,event.status);
}
async function ingest({topic,partition,message}){
 let e;try{e=JSON.parse(message.value.toString());}catch{return;}
 if(!e||!Number.isFinite(Date.parse(e.timestamp)))return;
 const stamp=Date.parse(e.timestamp),id=e.trip_id;
 if(e.event_type==='ambulance_position'&&topic===positions&&id){
  if(stamp<Date.parse(trips.get(id)?.timestamp))return;trips.set(id,e);
  if(trips.size>200){const oldest=trips.keys().next().value;trips.delete(oldest);results.delete(oldest);approved.delete(oldest);}
 }else if(e.event_type==='road_incident'&&topic===roads&&e.incident_id&&Array.isArray(e.segment)){
  if(stamp<Date.parse(incidents.get(e.incident_id)?.timestamp))return;incidents.set(e.incident_id,e);
  if(incidents.size>500)incidents.delete(incidents.keys().next().value);
  audit('incident',id,e.type+' '+e.status+' on '+e.segment.join(' → '));
 }else if(e.event_type==='dispatch_decision'&&topic===positions&&id){
  const trip=trips.get(id);if(!trip)return;
  const current=evaluate(trip,traffic(id),new Date().toISOString(),approved.get(id));let accepted=e.decision==='reject';
  if(e.decision==='approve'&&current.status==='detour_proposed'&&JSON.stringify(e.route)===JSON.stringify(current.recommended_route)&&Date.now()-Date.parse(trip.timestamp)<=120000){approved.set(id,e.route);accepted=true;}
  decisions.unshift({...e,accepted});decisions.length=Math.min(decisions.length,100);
  audit('decision',id,(accepted?e.decision:'outdated decision refused')+' by '+(e.operator_id||'dispatcher'));
 }else return;
 consumed++;
 for(const tripId of trips.keys()){if(id&&id!==tripId)continue;await assess(tripId,{timestamp:e.timestamp,event_id:[topic,partition,message.offset,tripId].join('/')});}
}
async function scenario(action){
 const now=new Date().toISOString();
 if(action==='start'){
  demoId='DEMO-'+Date.now();
  await send(positions,{event_type:'ambulance_position',synthetic:true,vehicle_id:'SIM-01',trip_id:demoId,timestamp:now,status:'en_route',current_node:'A',destination:'H',planned_route:['A','B','H'],segments,simulated_led_nodes:['B','C'],lat:12.90,lon:80.10});return;
 }
 if(!demoId||!trips.has(demoId))throw Error('Start a demo trip first');
 if(action==='advance'||action==='refresh'){
  const trip=trips.get(demoId),route=approved.get(demoId)||trip.planned_route,index=route.indexOf(trip.current_node);
  const next=action==='refresh'?trip.current_node:route[Math.min(index+1,route.length-1)], [lat,lon]=coordinates[next];
  await send(positions,{...trip,timestamp:now,current_node:next,lat,lon,status:next==='H'?'arrived':'en_route'});return;
 }
 const types={closure:'road_closure',unknown:'road_closure',congestion:'congestion',resolve:'road_closure',offroute:'road_closure'};
 if(!types[action])throw Error('Unknown scenario');
 await send(roads,{event_type:'road_incident',synthetic:true,trip_id:demoId,incident_id:demoId+'-incident',timestamp:now,type:types[action],segment:action==='offroute'?['X','Y']:['B','H'],status:action==='resolve'?'resolved':'active',expected_reopen_at:action==='closure'?new Date(Date.now()+600000).toISOString():null,speed_kmh:action==='congestion'?15:undefined,expires_at:new Date(Date.now()+1800000).toISOString()});
}
function snapshot(){
 const now=Date.now();return {ready,consumed,emitted,lastError,demo_id:demoId,coordinates,segments,
 trips:[...trips.values()].map(t=>{const r=results.get(t.trip_id),stale=now-Date.parse(t.timestamp)>120000;return {...t,result:r?{...r,stale,displays:r.displays.map(d=>({...d,active:d.active&&!stale&&now<Date.parse(d.expires_at)}))}:null};}),incidents:[...incidents.values()],decisions,timeline};
}
async function body(req){let s='';for await(const chunk of req){s+=chunk;if(s.length>16384)throw Error('Request too large');}return JSON.parse(s||'{}');}
const server=http.createServer(async(req,res)=>{
 res.setHeader('Cache-Control','no-store');res.setHeader('X-Content-Type-Options','nosniff');
 try{
  if(req.method==='GET'&&req.url==='/'){res.setHeader('Content-Type','text/html; charset=utf-8');return res.end(fs.readFileSync(__dirname+'/dashboard.html'));}
  res.setHeader('Content-Type','application/json');
  if(req.method==='GET'&&req.url==='/api/state')return res.end(JSON.stringify(snapshot()));
  if(req.method==='GET'&&req.url==='/health'){res.statusCode=ready?200:503;return res.end(JSON.stringify({ready}));}
  if(req.method!=='POST'||!['/api/demo','/api/decision'].includes(req.url)){res.statusCode=404;return res.end('{}');}
  if(req.headers.origin&&new URL(req.headers.origin).host!==req.headers.host)throw Error('Origin refused');
  if(!ready)throw Error('Kafka connection is starting');
  const data=await body(req);
  if(req.url==='/api/demo')await scenario(data.action);
  else{
   if(!['approve','reject'].includes(data.decision))throw Error('Invalid decision');
   const result=results.get(data.trip_id),trip=trips.get(data.trip_id);
   if(!result||result.status!=='detour_proposed'||Date.now()-Date.parse(trip.timestamp)>120000)throw Error('A fresh route proposal is required');
   await send(positions,{event_type:'dispatch_decision',trip_id:data.trip_id,timestamp:new Date().toISOString(),decision:data.decision,route:result.recommended_route,operator_id:'demo-dispatcher'});
  }
  res.end(JSON.stringify({queued:true}));
 }catch(error){res.statusCode=400;res.end(JSON.stringify({error:error.message}));}
});
server.listen(Number(process.env.PORT||8080),'0.0.0.0');
async function main(){await producer.connect();await consumer.connect();await consumer.subscribe({topics:[positions,roads],fromBeginning:true});await consumer.run({eachMessage:ingest});ready=true;console.log('ResQFlow v2 ready on port '+(process.env.PORT||8080));}
main().catch(e=>{lastError='Kafka connection failed. Check deployment logs.';console.error(e.message);});
async function shutdown(){ready=false;server.close();await consumer.disconnect();await producer.disconnect();}
process.on('SIGTERM',shutdown);

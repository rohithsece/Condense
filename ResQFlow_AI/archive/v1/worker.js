const {Kafka}=require('kafkajs');
const {evaluate}=require('./engine');
const prefix='brainly-lifeline_';
const positions=prefix+'ambulance-position', roads=prefix+'road-incident', output=prefix+'disruption-alert';
const kafka=new Kafka({clientId:'resqflow',brokers:[process.env.KAFKA_BROKER||'20.219.168.118:9093'],
  ssl:false,sasl:{mechanism:'scram-sha-512',username:process.env.KAFKA_USERNAME,password:process.env.KAFKA_PASSWORD}});
const producer=kafka.producer(), consumer=kafka.consumer({groupId:prefix+'resqflow-'+require('node:crypto').randomUUID()});
const trips=new Map(), incidents=new Map(), approved=new Map();
async function main(){
  await producer.connect(); await consumer.connect();
  await consumer.subscribe({topics:[positions,roads],fromBeginning:true});
  await consumer.run({eachMessage:async({topic,partition,message})=>{
    let e;
    try { e=JSON.parse(message.value.toString()); } catch { return; }
    if (!e || !Number.isFinite(Date.parse(e.timestamp))) return;
    const id=e.trip_id, stamp=Date.parse(e.timestamp);
    if (e.event_type==='ambulance_position' && topic===positions && id) {
      if(stamp<Date.parse(trips.get(id)?.timestamp)) return;
      trips.set(id,e);
    } else if(e.event_type==='road_incident' && topic===roads && e.incident_id && Array.isArray(e.segment)){
      if(stamp<Date.parse(incidents.get(e.incident_id)?.timestamp)) return;
      incidents.set(e.incident_id,e);
    } else if(e.event_type==='dispatch_decision' && topic===positions && id && e.decision==='approve'){
      const trip=trips.get(id);
      if(!trip || !Array.isArray(e.route)) return;
      const live=[...incidents.values()].filter(i=>!i.trip_id || i.trip_id===id);
      const result=evaluate(trip,live,e.timestamp,approved.get(id));
      if(result.status!=='detour_proposed' || JSON.stringify(result.recommended_route)!==JSON.stringify(e.route)) return;
      approved.set(id,e.route);
    } else return;
    for(const [tripId,trip] of trips){
      if(id && id!==tripId) continue;
      const traffic=[...incidents.values()].filter(i=>!i.trip_id || i.trip_id===tripId);
      const at=new Date(Math.max(stamp,Date.parse(trip.timestamp),...traffic.map(i=>Date.parse(i.timestamp)))).toISOString();
      const result=evaluate(trip,traffic,at,approved.get(tripId));
      if(Date.now()-Date.parse(trip.timestamp)>120000) result.displays=result.displays.map(d=>({...d,active:false}));
      const event={event_type:'route_assessment',trip_id:tripId,vehicle_id:trip.vehicle_id,timestamp:at,
        event_id:[topic,partition,message.offset,tripId].join('/'),...result};
      await producer.send({topic:output,messages:[{key:tripId,value:JSON.stringify(event)}]});
    }
  }});
}
main().catch(e=>{console.error(e.message);process.exitCode=1;});
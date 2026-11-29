// All distances and times belong to the synthetic hackathon road network.
function evaluate(trip, incidents, timestamp, approved = trip.planned_route) {
  const start = trip.current_node, goal = trip.destination;
  const now = Date.parse(timestamp);
  if (!start || !goal || !Array.isArray(trip.segments) || !Number.isFinite(now))
    return {status:'insufficient_route_data', displays:[]};
  const edges = trip.segments.filter(([a,b,km,speed]) => a && b && km > 0 && speed > 0);
  function traverse(edge, elapsed, traffic) {
    const [a,b,km,normal] = edge;
    let speed = normal, wait = 0;
    for (const incident of traffic) {
      if (incident.expires_at && Date.parse(incident.expires_at) <= now) continue;
      if (incident.status !== 'active' || incident.segment?.[0] !== a || incident.segment?.[1] !== b) continue;
      if (incident.type === 'road_closure') {
        const reopen = Date.parse(incident.expected_reopen_at);
        if (!Number.isFinite(reopen)) return Infinity;
        wait = Math.max(wait,(reopen-now)/60000-elapsed);
      } else if (incident.speed_kmh > 0) speed = Math.min(speed,incident.speed_kmh);
      else return Infinity; // No usable estimate for this affected segment
    }
    return elapsed + wait + 60*km/speed;
  }
  function eta(path, traffic) {
    if (!path || path[0] !== start || path.at(-1) !== goal) return Infinity;
    let time = 0;
    for(let i=1;i<path.length;i++) {
      const edge=edges.find(([a,b])=>a===path[i-1] && b===path[i]);
      if (!edge) return Infinity;
      time=traverse(edge,time,traffic);
    }
    return time;
  }
  function remaining(path) {
    const index=path?.indexOf(start) ?? -1;
    return index<0 ? [] : path.slice(index);
  }
  const active=remaining(approved), baseline=eta(active,[]), current=eta(active,incidents);
  const queue=[{node:start,time:0,path:[start]}], visited=new Set();
  let best;
  while(queue.length) {
    queue.sort((a,b)=>a.time-b.time);
    const next=queue.shift();
    if(visited.has(next.node)) continue;
    visited.add(next.node);
    if(next.node===goal){best=next;break;}
    for(const edge of edges.filter(([a])=>a===next.node)){
      const arrival=traverse(edge,next.time,incidents);
      if(Number.isFinite(arrival) && !visited.has(edge[1]))
        queue.push({node:edge[1],time:arrival,path:[...next.path,edge[1]]});
    }
  }
  const detour=best && best.time<current;
  const nextNode=active[1];
  const nextEdge=edges.find(([a,b])=>a===start && b===nextNode);
  const arrival=nextEdge ? traverse(nextEdge,0,incidents) : Infinity;
  const displays=(trip.simulated_led_nodes||[]).map(node=>({
    node,simulated:true,active:node===nextNode && arrival<=2 && trip.status==='en_route',
    expires_at:new Date(now+120000).toISOString()
  }));
  return {status:trip.status==='arrived'?'arrived':!best?'no_feasible_route':detour?'detour_proposed':'keep_route',
    active_route:active,
    baseline_min:Number.isFinite(baseline)?baseline:null,current_min:Number.isFinite(current)?current:null,
    delay_min:Number.isFinite(current-baseline)?current-baseline:null,
    recommended_route:detour?best.path:active,recommended_min:best?.time??null,
    saved_min:best && Number.isFinite(current)?current-best.time:null,displays};
}
module.exports={evaluate};

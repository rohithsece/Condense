const test=require('node:test'), assert=require('node:assert/strict'), {evaluate}=require('./engine');
const t='2026-11-28T08:00:00Z', trip={current_node:'A',destination:'H',planned_route:['A','B','H'],segments:[['A','B',1,30],['B','H',3,30],['B','C',2,30],['C','H',2,30]],simulated_led_nodes:['B','C'],status:'en_route'};
const closure={segment:['B','H'],type:'road_closure',status:'active',expected_reopen_at:'2026-11-28T08:10:00Z'};
test('closure gives 8 min delay and saves 6 via C',()=>{const r=evaluate(trip,[closure],t);assert.deepEqual([r.baseline_min,r.current_min,r.recommended_min,r.saved_min],[8,16,10,6]);assert.deepEqual(r.recommended_route,['A','B','C','H']);assert.deepEqual(r.displays.map(x=>x.active),[true,false]);});
test('unknown reopening',()=>assert.equal(evaluate(trip,[{...closure,expected_reopen_at:null}],t).current_min,null));
test('off-route incident',()=>assert.equal(evaluate(trip,[{...closure,segment:['X','Y']}],t).status,'keep_route'));
test('congestion uses observed segment speed',()=>assert.equal(evaluate(trip,[{...closure,type:'congestion',speed_kmh:15}],t).current_min,14));
test('missing route',()=>assert.equal(evaluate({},[],t).status,'insufficient_route_data'));
test('approved detour updates next roadside display',()=>assert.deepEqual(evaluate({...trip,current_node:'B'},[closure],t,['A','B','C','H']).displays.map(d=>d.active),[false,false]));
// Dependency-free JS behavior checks with a minimal DOM/WebSocket test double.
// These do not replace real rendering, mouse/touch or browser-network testing.
const fs=require('fs'),vm=require('vm'),assert=require('assert'),path=require('path');
const html=fs.readFileSync(path.join(__dirname,'../static/index.html'),'utf8');
const script=html.split('<script>')[1].split('</script>')[0];
const elements=new Map(),timers=[],sockets=[],drawModes=[];
function element(){return {value:'',textContent:'',style:{},className:'',children:[],width:1200,height:750,classList:{add(){},remove(){}},setAttribute(){},append(x){this.children.push(x)},replaceChildren(){this.children=[]},setPointerCapture(){},getBoundingClientRect(){return {left:0,top:0,width:1200,height:750}},getContext(){return {clearRect(){},beginPath(){},moveTo(){},lineTo(){},stroke(){drawModes.push(this.globalCompositeOperation)},arc(){},fill(){drawModes.push(this.globalCompositeOperation)}}}}}
function get(id){if(!elements.has(id))elements.set(id,element());return elements.get(id)}
get('color').value='#16836b';get('width').value='3';get('canvas').parentElement=element();
const storage=()=>{const data=new Map();return {getItem:k=>data.get(k)||null,setItem:(k,v)=>data.set(k,v)}};
class WS{constructor(url){this.url=url;this.readyState=0;this.sent=[];sockets.push(this)}send(x){this.sent.push(JSON.parse(x))}close(){this.readyState=3;if(this.onclose)this.onclose()}}
let id=0;
const context=vm.createContext({document:{getElementById:get,createElement:element,querySelectorAll:()=>[]},location:{host:'localhost:8001',origin:'http://localhost:8001',search:''},localStorage:storage(),sessionStorage:storage(),crypto:{randomUUID:()=>`test-${++id}`},devicePixelRatio:1,URLSearchParams,WebSocket:WS,ResizeObserver:class{constructor(fn){this.fn=fn}observe(){this.fn()}},setTimeout:fn=>{timers.push(fn);return timers.length},clearTimeout(){},setInterval(){},confirm:()=>true,console});
vm.runInContext(script,context);
const ws=sockets[0];ws.readyState=1;ws.onopen();
const status={node_id:1,leader_id:3,epoch:[1,3],ready:false,role:'FOLLOWER',quorum:2,voters:[1,2,3],peers:[2,3],commit_index:0,endpoints:['http://localhost:8002','http://localhost:8003']};
ws.onmessage({data:JSON.stringify({type:'state',status,history:[]})});
get('preview').onpointerdown({button:0,pointerId:1,clientX:100,clientY:100});
get('preview').onpointermove({clientX:200,clientY:200});get('preview').onpointerup();
assert.equal(ws.sent.length,1);assert.equal(ws.sent[0].kind,'STROKE');assert.equal(ws.sent[0].data.points.length,2);
assert(get('pending').textContent.includes('awaiting'));
const stroke={...ws.sent[0],seq:1,epoch:[1,3]};
ws.onmessage({data:JSON.stringify({type:'state',status:{...status,commit_index:1},history:[stroke]})});
assert.equal(get('pending').textContent,'All changes confirmed');
// Select the eraser and draw over part of the confirmed stroke.
get('eraser').onclick();
get('width').value='10';
get('preview').onpointerdown({button:0,pointerId:1,clientX:100,clientY:100});
get('preview').onpointermove({clientX:150,clientY:150});
get('preview').onpointerup();
const erase=ws.sent.at(-1);
assert.equal(erase.kind,'ERASE');
assert.equal(erase.data.width,10);
assert.equal(erase.data.color,undefined);
assert(drawModes.includes('destination-out'));
ws.onmessage({data:JSON.stringify({type:'state',status:{...status,commit_index:2},history:[stroke,{...erase,seq:2,epoch:[1,3]}]})});
assert.equal(get('pending').textContent,'All changes confirmed');
get('pen').onclick();
get('preview').onpointerdown({button:0,pointerId:1,clientX:100,clientY:100});
get('preview').onpointerup();
assert.equal(ws.sent.at(-1).kind,'STROKE');
assert.equal(drawModes.at(-1),'source-over');
get('clear').onclick();assert.equal(ws.sent.at(-1).kind,'CLEAR');
const clear=ws.sent.at(-1);ws.onmessage({data:JSON.stringify({type:'ack',op_id:clear.op_id,ok:false,permanent:true,error:'test rejection'})});
assert.equal(get('message').textContent,'test rejection');
ws.close();timers.at(-1)();assert.equal(sockets[1].url,'ws://localhost:8002/ws');
console.log('PASS frontend logic: pen/eraser selection, erase compositing, stroke construction, pending/commit transition, clear, error handling, endpoint rotation');

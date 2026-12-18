// Cubix — servidor multiplayer sem dependências (Node 18+). Serve o jogo e faz o relay de posições e chat por WebSocket.
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const PORT=process.env.PORT||3000,GUID='258EAFA5-E914-47DA-95CA-C5AB0DC85B11',MAXP=12,rooms=new Map();let nid=1;
const server=http.createServer((q,r)=>{
 if(q.url==='/health'){r.end('ok');return}
 const f=[path.join(__dirname,'index.html'),path.join(__dirname,'public','index.html')].find(x=>fs.existsSync(x));
 fs.readFile(f||'',(e,d)=>{if(e){r.writeHead(500);r.end('erro');return}r.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});r.end(d)})});
server.on('upgrade',(q,s)=>{
 if(q.url!=='/ws'||!q.headers['sec-websocket-key']){s.destroy();return}
 s.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+crypto.createHash('sha1').update(q.headers['sec-websocket-key']+GUID).digest('base64')+'\r\n\r\n');
 const c={s,id:nid++,buf:Buffer.alloc(0),room:null,lastChat:0,seen:Date.now()};
 s.setNoDelay(true);s.on('data',d=>{c.buf=Buffer.concat([c.buf,d]);if(c.buf.length>200000){s.destroy();return}parse(c)});s.on('close',()=>leave(c));s.on('error',()=>s.destroy())});
function frame(s,data,op=1){const p=Buffer.isBuffer(data)?data:Buffer.from(data),n=p.length;let h;
 if(n<126)h=Buffer.from([128|op,n]);else if(n<65536){h=Buffer.alloc(4);h[0]=128|op;h[1]=126;h.writeUInt16BE(n,2)}else{h=Buffer.alloc(10);h[0]=128|op;h[1]=127;h.writeBigUInt64BE(BigInt(n),2)}
 if(!s.destroyed)s.write(Buffer.concat([h,p]))}
const send=(c,o)=>frame(c.s,JSON.stringify(o)),bcast=(r,o,but)=>r.p.forEach(c=>{if(c!==but)send(c,o)});
function parse(c){for(;;){const b=c.buf;if(b.length<2)return;const op=b[0]&15;let len=b[1]&127,o=2;
 if(len===126){if(b.length<4)return;len=b.readUInt16BE(2);o=4}else if(len===127){if(b.length<10)return;len=Number(b.readBigUInt64BE(2));o=10}
 if(!(b[1]&128)||len>70000){c.s.destroy();return}if(b.length<o+4+len)return;
 const m=b.slice(o,o+4),p=Buffer.from(b.slice(o+4,o+4+len));for(let i=0;i<len;i++)p[i]^=m[i&3];c.buf=b.slice(o+4+len);c.seen=Date.now();
 if(op===8){c.s.end();return}if(op===9)frame(c.s,p,10);else if(op===1)msg(c,p.toString())}}
const HEX=/^#[0-9a-f]{6}$/i,CELLS=/^([0-7][0-8][0-4][0-3])+$/;
function safeAv(a){a=a&&typeof a==='object'?a:{};const hx=v=>typeof v==='string'&&HEX.test(v)?v:'#cccccc';
 return{sk:hx(a.sk),sh:hx(a.sh),pa:hx(a.pa),own:[],eq:(Array.isArray(a.eq)?a.eq:[]).filter(i=>typeof i==='string'&&i.length<20).slice(0,12)}}
const info=c=>({id:c.id,n:c.name,av:c.av,x:c.pos.x,y:c.pos.y,z:c.pos.z,r:c.pos.r});
function msg(c,t){let m;try{m=JSON.parse(t)}catch(e){return}if(!m||typeof m!=='object')return;
 if(m.t==='join'&&!c.room){
  const code=String(m.room||'').toUpperCase().replace(/[^A-Z0-9_-]/g,'').slice(0,24);if(!code)return;let r=rooms.get(code);
  if(!r){if(rooms.size>=200||typeof m.w!=='string'||m.w.length!==8192||!CELLS.test(m.w)){send(c,{t:'err',m:'Sala não encontrada.'});return}
   r={code,w:m.w,n:String(m.gn||'Jogo').slice(0,30),p:new Map()};rooms.set(code,r)}
  if(r.p.size>=MAXP){send(c,{t:'err',m:'Sala cheia.'});return}
  c.room=r;c.name=String(m.name||'Visitante').replace(/[\u0000-\u001f]/g,' ').slice(0,14);c.av=safeAv(m.av);c.pos={x:0,y:0,z:0,r:0,a:0};r.p.set(c.id,c);
  send(c,{t:'welcome',id:c.id,room:code,w:r.w,gn:r.n,players:[...r.p.values()].filter(o=>o!==c).map(info)});bcast(r,{t:'in',p:info(c)},c);return}
 if(!c.room)return;
 if(m.t==='pos'){const n=x=>Math.max(-1000,Math.min(1000,+x||0));c.pos={x:n(m.x),y:n(m.y),z:n(m.z),r:n(m.r),a:m.a?1:0}}
 else if(m.t==='chat'){const now=Date.now();if(now-c.lastChat<700)return;c.lastChat=now;const x=String(m.m||'').replace(/[\u0000-\u001f]/g,' ').trim().slice(0,120);if(x)bcast(c.room,{t:'chat',id:c.id,n:c.name,m:x})}}
function leave(c){const r=c.room;if(!r)return;c.room=null;r.p.delete(c.id);bcast(r,{t:'out',id:c.id});if(!r.p.size&&r.code!=='PUBLICO')rooms.delete(r.code)}
const rd=v=>Math.round(v*100)/100;
setInterval(()=>rooms.forEach(r=>{if(r.p.size<2)return;const st={t:'st',p:[...r.p.values()].map(c=>[c.id,rd(c.pos.x),rd(c.pos.y),rd(c.pos.z),rd(c.pos.r),c.pos.a])};bcast(r,st)}),100);
setInterval(()=>{const now=Date.now();rooms.forEach(r=>r.p.forEach(c=>{if(now-c.seen>60000)c.s.destroy()}))},15000);
server.listen(PORT,()=>console.log('Cubix em http://localhost:'+PORT));

const http=require('http'),fs=require('fs'),crypto=require('crypto'),{WebSocketServer}=require('ws');
let db={users:{},ses:{}};try{db=JSON.parse(fs.readFileSync('db.json'))}catch{}
const store=()=>fs.writeFile('db.json',JSON.stringify(db),()=>{});

let page=fs.readFileSync(__dirname+'/index.html','utf8');
const patch=(a,b)=>{if(!page.includes(a))throw Error('index.html mismatch: '+a);page=page.replace(a,()=>b)};
patch('<head>','<head><meta name="ayastan-online">');
patch("const ses=get(sessionStorage,'rp_ses');if(ses)setTimeout(()=>enter(ses),1500);else{",
`const api=(u,b)=>fetch('/api/'+u,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(b)}).then(r=>r.json()).catch(()=>({err:'Սերվերը չի պատասխանում'}));{api('me',{}).then(r=>{if(r.me){box.remove();enter({n:r.me.first,s:r.me.last})}});`);
patch("const old=get(localStorage,'rp_acc'),h=await hash(pw.value);","const r=await api(reg?'register':'login',{first:a.n,last:a.s,pass:pw.value});if(r.err)return fail(r.err);return location.reload();let old,h;");

const userOf=req=>db.ses[/(?:^|; )s=(\w+)/.exec(req.headers.cookie||'')?.[1]];
const pub=k=>k&&{first:db.users[k].first,last:db.users[k].last};
const server=http.createServer((req,res)=>{
 const url=req.url.split('?')[0],json=(o,h={})=>{res.writeHead(200,{'content-type':'application/json',...h});res.end(JSON.stringify(o))};
 if(url==='/a.bin'||url==='/b.bin')return fs.createReadStream(__dirname+url).pipe(res);
 if(!url.startsWith('/api/')){res.writeHead(200,{'content-type':'text/html; charset=utf-8'});return res.end(page)}
 let body='';req.on('data',d=>{body+=d;if(body.length>5000)req.destroy()});
 req.on('end',()=>{try{
  if(url==='/api/me'){const k=userOf(req);return json({me:k?pub(k):null})}
  if(url==='/api/logout'){delete db.ses[/s=(\w+)/.exec(req.headers.cookie||'')?.[1]];store();return json({},{'set-cookie':'s=; Path=/; Max-Age=0'})}
  const {first,last,pass}=JSON.parse(body);
  if(![first,last].every(v=>/^[A-Za-z]{2,16}$/.test(v))||typeof pass!=='string'||pass.length<4)return json({err:'Սխալ տվյալներ'});
  const k=(first+' '+last).toLowerCase(),u=db.users[k],hash=salt=>crypto.scryptSync(pass,salt,32).toString('hex');
  if(url==='/api/register'){if(u)return json({err:'Էդ անունը զբաղված ա'});const salt=crypto.randomBytes(8).toString('hex');db.users[k]={first,last,salt,h:hash(salt)}}
  else if(!u||u.h!==hash(u.salt))return json({err:'Անունը կամ գաղտնաբառը սխալ ա'});
  const t=crypto.randomBytes(24).toString('hex');db.ses[t]=k;store();
  json({me:pub(k)},{'set-cookie':`s=${t}; Path=/; HttpOnly; Max-Age=2592000`});
 }catch{json({err:'Սխալ'})}})});

const wss=new WebSocketServer({server,maxPayload:1<<18}),players=new Map();let next=1;
const send=(p,o)=>p.ws.readyState===1&&p.ws.send(JSON.stringify(o));
const all=(o,not)=>players.forEach(p=>p!==not&&send(p,o));
const info=p=>({i:p.i,id:p.id,n:p.name,l:p.look,rd:p.car?[p.car.c,0,p.id,p.car.u]:null});
const locks=new Map(),lkList=()=>[...locks].map(([k,L])=>[k,L.id,L.n,L.d,Date.now()-L.at]);
const near=(a,b)=>a.s&&b.s&&Math.hypot(a.s.x-b.s.x,a.s.z-b.s.z)<60;
wss.on('connection',(ws,req)=>{
 const k=userOf(req);if(!k)return ws.close();
 players.forEach(o=>o.id===k&&o.ws.close());
 while(players.has(next))next=next%60000+1;
 const u=db.users[k],p={ws,i:next,id:k,name:u.first+' '+u.last,cars:new Map()};players.set(p.i,p);
 send(p,{t:'ok',id:k,i:p.i,first:u.first,last:u.last,now:Date.now(),online:players.size,lk:lkList(),da:[],p:u.p||{}});
 const others=[...players.values()].filter(o=>o!==p);
 send(p,{t:'e',a:others.map(info),r:[]});
 send(p,{t:'pk',a:others.flatMap(o=>[...o.cars.values()]),r:[]});
 all({t:'e',a:[info(p)],r:[]},p);
 ws.on('message',(raw,bin)=>{
  if(bin&&raw[0]===2){if(raw.length>40&&raw.length<16000){raw.writeUInt16BE(p.i,1);players.forEach(o=>o!==p&&near(o,p)&&o.ws.readyState===1&&o.ws.send(raw))}return}
  let m;try{m=JSON.parse(raw)}catch{return}if(!m)return;
  const put=car=>{p.cars.set(car.u,car);all({t:'pk',a:[car],r:[]},p)},drop=u=>{const x=p.cars.get(u);if(x){p.cars.delete(u);all({t:'pk',a:[],r:[x.c]},p)}};
  if(m.t==='s'){p.s=m;const c=m.c,old=p.car;
   const car=c&&{u:c.u,c:p.i+':'+c.u,o:p.id,r:p.i,i:c.id,k:c.k,p:c.p,x:m.x,y:m.y,z:m.z,h:m.h,w:0};
   const key=x=>x&&[x.c,x.i,x.k,x.p].join(),changed=key(car)!==key(old);p.car=car;
   if(car){if(changed)put(car);else p.cars.set(car.u,car)}
   if(changed){if(old&&old.u!==car?.u)put({...p.cars.get(old.u),r:0});all({t:'e',a:[info(p)],r:[]},p)}}
  else if(m.t==='car'){const {t,id,u,...d}=m;if(p.cars.size<20||p.cars.has(u))put({...d,u,i:id,c:p.i+':'+u,o:p.id,r:0})}
  else if(m.t==='cars'&&Array.isArray(m.l)){for(const u of [...p.cars.keys()])m.l.includes(u)||drop(u)}
  else if(m.t==='lock'){const L=locks.get(m.k);if(L&&L.id!==p.id)send(p,{t:'busy',k:m.k});else{locks.set(m.k,{id:p.id,n:p.name,d:m.d,at:Date.now()});all({t:'lk',a:lkList().filter(x=>x[0]===m.k),r:[]})}}
  else if(m.t==='unlock'){if(locks.get(m.k)?.id===p.id){locks.delete(m.k);all({t:'lk',a:[],r:[m.k]})}}
  else if(m.t==='fly')send(p,{t:'go'});
  else if(m.t==='clk')send(p,{t:'clk',a:m.a,now:Date.now()});
  else if(m.t==='say'&&typeof m.m==='string')all({t:'say',id:k,n:p.name,m:m.m.slice(0,120)});
  else if(m.t==='look'){p.look=m.l;all({t:'e',a:[info(p)],r:[]},p)}
  else if(m.t==='hit'){const o=players.get(m.i);o&&send(o,{...m,i:p.i})}
  else if(m.t==='save'){u.p=m.p;store()}});
 ws.on('close',()=>{players.delete(p.i);all({t:'pk',a:[],r:[...p.cars.values()].map(c=>c.c)});locks.forEach((L,k)=>{if(L.id===p.id){locks.delete(k);all({t:'lk',a:[],r:[k]})}});all({t:'e',a:[],r:[p.i]})});
});

const n=(v,a,b)=>Math.max(a,Math.min(b,Math.round(+v||0)));
setInterval(()=>players.forEach(to=>{
 const list=[...players.values()].filter(o=>o!==to&&o.s);if(!list.length||to.ws.bufferedAmount>2e4)return;
 const b=Buffer.alloc(5+22*list.length);b[0]=1;
 list.forEach((o,j)=>{const s=o.s,c=s.c||{},q=5+22*j,T=Math.PI*2;
  b.writeUInt16BE(o.i,q);b.writeInt32BE(n(s.x*100,-2e9,2e9),q+2);b.writeInt32BE(n(s.z*100,-2e9,2e9),q+6);
  b.writeUInt16BE(n((+s.y+100)*50,0,65535),q+10);b.writeUInt16BE(Math.round((((s.h%T)+T)%T)/T*65536)&65535,q+12);
  b.writeInt16BE(n(s.v*100,-32768,32767),q+14);b.writeInt8(n(c.d*100,-128,127),q+16);
  b[q+17]=(c.l&3)|(c.b?4:0)|((c.s&3)<<3)|(c.r?64:0)|(s.a?128:0);
  b.writeUInt16BE(s.w&65535,q+18);b.writeInt8(n(s.g*4,-128,127),q+20);b[q+21]=s.k&255});
 to.ws.send(b)}),66);
server.listen(process.env.PORT||3000);

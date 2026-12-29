const http=require('http'),crypto=require('crypto'),{WebSocketServer}=require('ws'),Database=require('libsql');
const {TURSO_URL,TURSO_TOKEN}=process.env;
if(!TURSO_URL||!TURSO_TOKEN){console.error('Missing TURSO_URL or TURSO_TOKEN');process.exit(1);}
const db=new Database('/tmp/wasl.db',{syncUrl:TURSO_URL,authToken:TURSO_TOKEN});db.sync();
db.exec(`CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY,name TEXT,token TEXT UNIQUE);
CREATE TABLE IF NOT EXISTS chats(id INTEGER PRIMARY KEY,name TEXT,grp INT);
CREATE TABLE IF NOT EXISTS members(chat INT,user INT,UNIQUE(chat,user));
CREATE TABLE IF NOT EXISTS reqs(f INT,t INT,UNIQUE(f,t));
CREATE TABLE IF NOT EXISTS msgs(id INTEGER PRIMARY KEY,chat INT,sender INT,text TEXT,ts INT);`);
for(const q of['users ADD avatar TEXT','users ADD bio TEXT','users ADD status TEXT','msgs ADD img TEXT'])try{db.exec('ALTER TABLE '+q)}catch{}
const all=(q,...a)=>db.prepare(q).all(...a),get=(q,...a)=>db.prepare(q).get(...a),run=(q,...a)=>db.prepare(q).run(...a);
const online=new Map(),calls=new Map(),send=(u,o)=>online.get(u)?.send(JSON.stringify(o));
const members=c=>all('SELECT u.id,u.name,u.avatar,u.bio,u.status FROM members m JOIN users u ON u.id=m.user WHERE chat=?',c);
const isMember=(c,u)=>!!get('SELECT 1 x FROM members WHERE chat=? AND user=?',c,u);
const dm=(a,b)=>get('SELECT c.id FROM chats c JOIN members x ON x.chat=c.id AND x.user=? JOIN members y ON y.chat=c.id AND y.user=? WHERE c.grp=0',a,b);
const clean=(s,n)=>String(s??'').trim().slice(0,n),image=s=>typeof s==='string'&&s.length<300000&&/^data:image\/jpeg;base64,[A-Za-z0-9+/=]+$/.test(s)?s:null;
const pub=m=>({...m,status:online.has(m.id)&&m.status!=='hidden'?m.status||'online':'offline'});
function state(u){if(!online.has(u))return;send(u,{op:'state',my:get('SELECT name,avatar,bio,status FROM users WHERE id=?',u),
 chats:all('SELECT c.* FROM chats c JOIN members m ON m.chat=c.id WHERE m.user=?',u).map(c=>({...c,live:calls.get(c.id)?.size||0,members:members(c.id).map(pub)})),
 reqs:all('SELECT u.id,u.name FROM reqs r JOIN users u ON u.id=r.f WHERE r.t=?',u)});}
const each=(c,o)=>members(c).forEach(m=>send(m.id,o)),touch=c=>members(c).forEach(m=>state(m.id));
const related=u=>all('SELECT DISTINCT b.user id FROM members a JOIN members b ON a.chat=b.chat WHERE a.user=?',u).forEach(r=>state(r.id));
function hang(u,c){const s=calls.get(c);if(!s?.delete(u))return;s.forEach(p=>send(p,{op:'left',id:u}));if(!s.size)calls.delete(c);touch(c);}
const note=(u,text)=>send(u,{op:'err',text});
const ops={
 add(me,d){const t=Number(d.code);if(t===me||!get('SELECT 1 x FROM users WHERE id=?',t))return note(me,'الكود غير صحيح');if(dm(me,t))return note(me,'مضاف عندك');
  run('INSERT OR IGNORE INTO reqs VALUES(?,?)',me,t);state(t);note(me,'انرسل الطلب');},
 answer(me,d){const f=Number(d.from);if(!run('DELETE FROM reqs WHERE f=? AND t=?',f,me).changes)return;
  if(d.ok&&!dm(me,f)){const c=Number(run('INSERT INTO chats(name,grp) VALUES(?,0)','').lastInsertRowid);for(const u of[me,f])run('INSERT INTO members VALUES(?,?)',c,u);}state(me);state(f);},
 profile(me,d){const name=clean(d.name,24);if(!name)return;run('UPDATE users SET name=?,bio=?,status=?,avatar=COALESCE(?,avatar) WHERE id=?',name,clean(d.bio,120),['online','dnd','hidden'].includes(d.status)?d.status:'online',image(d.avatar),me);state(me);related(me);note(me,'انحفظ البروفايل');},
 group(me,d){const name=clean(d.name,40);if(!name)return;const c=Number(run('INSERT INTO chats(name,grp) VALUES(?,1)',name).lastInsertRowid);run('INSERT INTO members VALUES(?,?)',c,me);state(me);},
 invite(me,d){const c=Number(d.chat),u=Number(d.user);if(!get('SELECT 1 x FROM chats WHERE id=? AND grp=1',c)||!isMember(c,me)||!dm(me,u))return;
  if(members(c).length>=25)return note(me,'الكروب وصل 25');run('INSERT OR IGNORE INTO members VALUES(?,?)',c,u);touch(c);},
 leave(me,d){const c=Number(d.chat);if(!isMember(c,me))return;const who=members(c),grp=get('SELECT grp FROM chats WHERE id=?',c).grp;hang(me,c);
  if(grp)run('DELETE FROM members WHERE chat=? AND user=?',c,me);else{who.forEach(m=>hang(m.id,c));run('DELETE FROM members WHERE chat=?',c);}who.forEach(m=>state(m.id));},
 history(me,d){const c=Number(d.chat);if(!isMember(c,me))return;send(me,{op:'history',chat:c,before:d.before||0,list:all('SELECT m.*,u.name FROM msgs m JOIN users u ON u.id=m.sender WHERE chat=? AND m.id<? ORDER BY m.id DESC LIMIT 30',c,Number(d.before)||1e15).reverse()});},
 msg(me,d){const c=Number(d.chat),text=clean(d.text,2000),img=image(d.img);if((!text&&!img)||!isMember(c,me))return;const ts=Date.now();
  const id=Number(run('INSERT INTO msgs(chat,sender,text,ts,img) VALUES(?,?,?,?,?)',c,me,text,ts,img).lastInsertRowid);
  each(c,{op:'msg',m:{id,chat:c,sender:me,text,img,ts,name:get('SELECT name FROM users WHERE id=?',me).name}});},
 del(me,d){const m=get('SELECT chat FROM msgs WHERE id=? AND sender=?',Number(d.id),me);if(!m)return;run('DELETE FROM msgs WHERE id=?',Number(d.id));each(m.chat,{op:'del',id:Number(d.id)});},
 typing(me,d){const c=Number(d.chat);if(isMember(c,me))members(c).forEach(m=>m.id!==me&&send(m.id,{op:'typing',chat:c,from:me}));},
 join(me,d,ws){const c=Number(d.chat);if(!isMember(c,me))return;if(ws.call)hang(me,ws.call);const s=calls.get(c)||new Set();calls.set(c,s);
  send(me,{op:'peers',chat:c,ids:[...s]});if(!s.size)members(c).forEach(m=>m.id!==me&&send(m.id,{op:'ring',chat:c}));s.add(me);ws.call=c;touch(c);},
 hang(me,d,ws){hang(me,ws.call);ws.call=0;},
 decline(me,d){const c=Number(d.chat);if(isMember(c,me))calls.get(c)?.forEach(p=>send(p,{op:'declined',chat:c}));},
 sig(me,d,ws){const to=Number(d.to),s=calls.get(ws.call);if(s?.has(me)&&s.has(to))send(to,{op:'sig',from:me,data:d.data});}
};
const newId=()=>{let i;do i=crypto.randomInt(100000,1000000);while(get('SELECT 1 x FROM users WHERE id=?',i));return i;};
const ice=[{urls:'stun:stun.l.google.com:19302'}],E=process.env;if(E.TURN_URL)ice.push({urls:E.TURN_URL,username:E.TURN_USER,credential:E.TURN_PASS});
const server=http.createServer((q,r)=>r.end('WASL OK'));
new WebSocketServer({server,maxPayload:400*1024}).on('connection',ws=>{let me,n=0,t=Date.now();
 ws.on('message',raw=>{try{if(Date.now()-t>1000){t=Date.now();n=0;}if(++n>150)return;const d=JSON.parse(raw);
  if(!me){if(d.op!=='hello')return;let u=d.token&&get('SELECT id,name,token FROM users WHERE token=?',String(d.token));
   if(!u){const name=clean(d.name,24);if(!name)return;u={id:newId(),name,token:crypto.randomBytes(32).toString('hex')};run('INSERT INTO users(id,name,token) VALUES(?,?,?)',u.id,u.name,u.token);}
   me=u.id;online.get(me)?.close(4000);online.set(me,ws);send(me,{op:'me',...u,ice});state(me);related(me);return;}
  if(Object.hasOwn(ops,d.op))ops[d.op](me,d,ws);}catch(e){console.error(e.message);}});
 ws.on('close',()=>{if(!me)return;if(ws.call)hang(me,ws.call);if(online.get(me)===ws){online.delete(me);related(me);}});
});
server.listen(E.PORT||3000,()=>console.log('WASL server on port '+(E.PORT||3000)));

"""TAG BATTLE v10.1: server-authoritative movement and room matchmaking."""
import asyncio, json, os, secrets, time, math, zlib, base64
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed
from websockets import broadcast

DT=1/60
PLATFORMS=[(20,680,1060,20),(140,570,310,12),(650,570,310,12),(395,460,310,12),(100,350,260,12),(740,350,260,12),(390,240,320,12),(120,175,180,12),(800,175,180,12)]
TOPS=sorted(PLATFORMS,key=lambda p:p[1]); BOTTOMS=sorted(PLATFORMS,key=lambda p:p[1]+p[3],reverse=True)
rooms={}; MAX_ROOMS=100

CHOICES=[('Ghost','Shrink','Snowball'),('Swap','Wrap','Impact'),('Speed','Mine','Recall'),('Giant','Clone','Blast')]
CDMAX=[5,12,5,12]
BLUE='#37b9ff'; RED='#ff5564'
def clamp(x,a,b): return max(a,min(b,x))
def sign(x): return (x>0)-(x<0)
def player(x,kind):
    return dict(x=x,y=650,kind=kind,vy=0,ground=False,size=30,slow=0,boost=0,ghost=0,wrap=0,resize=0,stun=0,knock=0,knockTime=0,tele=0)
def box(a): return (a['x']-a['size']/2,a['y']-a['size'],a['x']+a['size']/2,a['y'])
def overlap(a,b): return a[0]<b[2] and a[2]>b[0] and a[1]<b[3] and a[3]>b[1]
def center(a): return (a['x'],a['y']-a['size']/2)
def distance(a,b): return math.hypot(a[0]-b[0],a[1]-b[1])
def safe(a):
    h=a['size']/2; lo=20+h; hi=1100-lo; low=90+a['size']; high=680
    x=clamp(a['x'],lo,hi); y=clamp(a['y'],low,high)
    xs=[x,lo,hi]; ys=[y,low,high]
    for l,t,w,k in PLATFORMS: xs.extend((l-h,l+w+h)); ys.extend((t,t+k+a['size']))
    best=(float('inf'),x,y)
    for xx in xs:
        for yy in ys:
            if not (lo<=xx<=hi and low<=yy<=high): continue
            if any(overlap((xx-h,yy-a['size'],xx+h,yy),(l,t,l+w,t+k)) for l,t,w,k in PLATFORMS): continue
            score=(xx-x)**2+(yy-y)**2
            if score<best[0]: best=(score,xx,yy)
    a['x'],a['y']=best[1:]; a['ground']=a['vy']>=0 and any(abs(t-a['y'])<.01 and a['x']+h>l and a['x']-h<l+w for l,t,w,k in PLATFORMS)
    if a['ground'] or a['y']!=y: a['vy']=0

def physics(a, direction, jump):
    for k in ('slow','boost','ghost','wrap','resize','stun'): a[k]=max(0,a[k]-DT)
    if not a['resize']: a['size']=30
    h=a['size']/2; margin=20+h; oldx=a['x']; travel=0
    if a['knockTime']>0:
        t=min(DT,a['knockTime']); travel=a['knock']*t; a['knockTime']=max(0,a['knockTime']-t)
        if not a['knockTime']: a['knock']=0
    if not a['stun']:
        travel+=direction*300*(1.65 if a['boost'] else 1)*(.25 if a['slow'] else 1)*DT
        if jump and a['ground'] and not a['slow']: a['vy']=-650; a['ground']=False
    a['x']+=travel
    for l,t,w,k in PLATFORMS:
        if travel and a['x']+h>l and a['x']-h<l+w and a['y']-a['size']<t+k and a['y']>t:
            if travel>0 and oldx+h<=l+1: a['x']=l-h; a['knock']=a['knockTime']=0
            elif travel<0 and oldx-h>=l+w-1: a['x']=l+w+h; a['knock']=a['knockTime']=0
    if a['wrap'] and not margin<=a['x']<=1100-margin:
        a['x']=1100-margin if a['x']<margin else margin; a['wrap']=0; a['tele']+=1
    a['x']=clamp(a['x'],margin,1100-margin)
    if (a['x']==margin and a['knock']<0) or (a['x']==1100-margin and a['knock']>0): a['knock']=a['knockTime']=0
    old=a['y']; a['vy']=min(900,a['vy']+1350*DT); a['y']+=a['vy']*DT; a['ground']=False
    for l,t,w,k in (TOPS if a['vy']>=0 else BOTTOMS):
        if not (a['x']+h>l and a['x']-h<l+w): continue
        if a['vy']>=0 and old<=t<=a['y']: a['y']=t; a['vy']=0; a['ground']=True; break
        if a['vy']<0 and a['y']-a['size']<=t+k<=old-a['size']: a['y']=t+k+a['size']; a['vy']=0; break
    if a['y']<90+a['size']: a['y']=90+a['size']; a['vy']=max(0,a['vy'])

# Same platform links as the offline CPU, compressed to keep a single deployable file.
GRAPH=json.loads(zlib.decompress(base64.b64decode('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')))['30']
HOPS=[]
for goal in range(len(PLATFORMS)):
    ds=[999]*len(PLATFORMS); ds[goal]=0; queue=[goal]
    for q in queue:
        for i,edges in enumerate(GRAPH):
            if ds[i]==999 and any(e[0]==q for e in edges): ds[i]=ds[q]+1; queue.append(i)
    HOPS.append(ds)
def support(a):
    return next((i for i,(l,t,w,h) in enumerate(PLATFORMS) if abs(t-a['y'])<1 and a['x']+a['size']/2>l and a['x']-a['size']/2<l+w),-1) if a['ground'] else -1
def target_support(a):
    k=support(a)
    if k>=0: return k
    return min((i for i,(l,t,w,h) in enumerate(PLATFORMS) if t>=a['y']-1 and a['x']+a['size']/2>l and a['x']-a['size']/2<l+w),key=lambda i:PLATFORMS[i][1],default=0)
def clone_control(r):
    a=r['clone']; target=r['a']; ai=r['cloneAI']
    if not target['ghost']: ai['last']=dict(target)
    else:
        target=ai.get('last',dict(a))
        if distance(center(a),center(target))<45:
            target=dict(target,x=clamp(a['x']+(240 if a['x']<550 else -240),45,1055)); ai['last']=target
    if a['stun'] or a['knockTime']: ai['nav']=None; return 0,False
    fr=support(a); goal=target_support(target); nav=ai.get('nav')
    def move(x): return sign(x-a['x']) if abs(x-a['x'])>2.501 else 0
    if nav and nav['phase']=='travel':
        e=nav['edge']
        if (nav['t']>0 and a['ground'] and (nav['left'] or fr!=nav['from'])) or nav['t']>e[6]+18:
            if fr!=e[0]: ai['bad']=(nav['from'],e)
            ai['nav']=nav=None
        else:
            if not a['ground']: nav['left']=True
            k=nav['t']; nav['t']+=1; return (e[2] if k<e[4] else 0),bool(e[3] and k==0)
    if fr<0 or fr==goal: ai['nav']=None; return move(target['x']),False
    if not nav or nav['from']!=fr or nav['goal']!=goal:
        options=[e for e in GRAPH[fr] if HOPS[goal][e[0]]<HOPS[goal][fr]]
        if not options: return move(target['x']),False
        def cost(e):
            l,t,w,h=PLATFORMS[e[0]]
            return abs(e[1]-a['x'])/300+e[6]/60+abs(e[5]-(target['x'] if e[0]==goal else clamp(target['x'],l,l+w)))/440+(4 if ai.get('bad')==(fr,e) else 0)
        nav=ai['nav']=dict(edge=min(options,key=cost),phase='approach',**{'from':fr},goal=goal,t=0,left=False)
    e=nav['edge']; dx=move(e[1])
    if dx: return dx,False
    nav['phase']='travel'; nav['t']=1; return e[2],bool(e[3])

def event(r,name): r['events'].append(name)
def fx(r,x,y,radius,color): r['fx'].append(dict(x=x,y=y,r=radius,t=.5,color=color))
def activate(r,i):
    a,b=r['a'],r['b']; n=r['names'][i]
    if r['cd'][i]>1e-8: return False
    if n=='Mine':
        rect=(b['x']-18,b['y']-10,b['x']+18,b['y'])
        if len(r['mines'])>=3 or not b['ground'] or any(overlap(rect,m['rect']) for m in r['mines']): return False
        r['mines'].append(dict(rect=rect,t=0)); event(r,n); return True
    r['cd'][i]=CDMAX[i]; event(r,n)
    if n=='Ghost': a['ghost']=3
    elif n=='Shrink': a['size']=15; a['resize']=3
    elif n=='Snowball':
        for d in (-1,1):
            r['entitySeq']=r.get('entitySeq',0)+1
            r['shots'].append(dict(id=r['entitySeq'],x=a['x'],y=a['y']-a['size']/2,d=d,t=1.3))
    elif n=='Swap':
        for k in ('x','y','vy'): a[k],b[k]=b[k],a[k]
        for q in (a,b): q['knock']=q['knockTime']=0; safe(q); q['tele']+=1
        r['cloneAI']['nav']=None
    elif n=='Wrap': a['wrap']=5
    elif n=='Impact':
        for q in (b,r['clone']):
            if q and distance(center(a),center(q))<=250:
                q['knock']=(sign(q['x']-a['x']) or (1 if q['x']<550 else -1))*600; q['knockTime']=.5; q['stun']=max(q['stun'],.5); q['vy']=-350; q['ground']=False
        fx(r,*center(a),250,BLUE); r['cloneAI']['nav']=None
    elif n=='Speed': b['boost']=3
    elif n=='Recall': r['recall']=dict(x=b['x'],y=b['y'],t=2)
    elif n=='Giant': b['size']=60; b['resize']=4; safe(b); b['tele']+=1
    elif n=='Clone': r['entitySeq']=r.get('entitySeq',0)+1; r['clone']=player(b['x'],'clone'); r['clone']['id']=r['entitySeq']; r['clone']['y']=b['y']; safe(r['clone']); r['cloneTime']=8; r['cloneAI']={}
    elif n=='Blast': r['blast']=dict(x=b['x'],y=b['y']-b['size']/2,t=1); b['stun']=1
    return True

def update_effects(r):
    a,b=r['a'],r['b']
    for k in ('recall','blast'):
        v=r[k]
        if not v: continue
        v['t']-=DT
        if v['t']>0: continue
        if k=='recall': b['x']=v['x']; b['y']=v['y']; b['vy']=0; safe(b); b['tele']+=1; event(r,'return')
        else:
            if distance(center(a),(v['x'],v['y']))<240: a['stun']=2
            fx(r,v['x'],v['y'],240,RED); event(r,'blastHit')
        r[k]=None
    shots=[]
    for s in r['shots']:
        old=s['x']; s['x']+=s['d']*520*DT; s['t']-=DT; hit=None; nearest=float('inf')
        for q in (b,r['clone']):
            if not q: continue
            l,t,rr,bb=box(q)
            if not t<=s['y']<=bb or max(old,s['x'])<l or min(old,s['x'])>rr: continue
            entry=max(0,l-old if s['d']>0 else old-rr)
            if entry<nearest: hit=q; nearest=entry
        if hit is not None:
            if hit is r['clone']: r['clone']=None; r['cloneTime']=0
            else: b['slow']=2
            event(r,'snowHit')
        elif s['t']>0 and 20<s['x']<1080: shots.append(s)
    r['shots']=shots
    mines=[]
    for m in r['mines']:
        m['t']+=DT
        if overlap(box(a),m['rect']): a['slow']=2; event(r,'mineHit')
        else: mines.append(m)
    r['mines']=mines
    for f in r['fx']: f['t']-=DT
    r['fx']=[f for f in r['fx'] if f['t']>0]
    if r['clone']:
        r['cloneTime']-=DT
        if r['cloneTime']<=0: r['clone']=None
        else: physics(r['clone'],*clone_control(r))
    if overlap(box(a),box(b)): r['winner']='ONI WINS!'
    else:
        if r['clone'] and overlap(box(a),box(r['clone'])):
            a['stun']=max(a['stun'],1.5); r['clone']=None; r['cloneTime']=0; fx(r,*center(a),45,RED); event(r,'cloneHit')
        if r['ticks']>=r['limit']*60: r['winner']='RUNNER WINS!'

def pack(obj): return json.dumps(obj,separators=(',',':'))
async def send(ws,obj): await ws.send(pack(obj))
def room_send(r,obj): broadcast(list(r['clients'].values()),pack(obj))
def state(r,role):
    a=r['a']
    if role=='oni' and a['ghost'] and not r['winner']: a=dict(kind='runner',hidden=True,size=a['size'])
    return dict(type='state',a=a,b=r['b'],elapsed=r['ticks']/60,limit=r['limit'],winner=r['winner'],tick=r['ticks'],round=r['round'],acks={side:i['ack'] for side,i in r['inputs'].items()},moves={side:i['move'] for side,i in r['inputs'].items()},names=r['names'],cd=r['cd'],cdmax=CDMAX,shots=r['shots'],mines=[dict(r=dict(zip(('l','t','r','b'),m['rect'])),t=m['t']) for m in r['mines']],fx=r['fx'],clone=r['clone'],recall=r['recall'],blast=r['blast'],events=r['events'])
def send_state(r):
    for slot,ws in r['clients'].items(): broadcast([ws],pack(state(r,r['roles'][slot])))
    r['events']=[]
def new_input(): return dict(move=0,jump=False,skill=False,ult=False,last=time.monotonic(),seq=0,ack=0)
def other(role): return 'oni' if role=='runner' else 'runner'
def lobby(r,notice=''):
    r.update(phase='lobby',ready=False,votes=set(),updated=time.monotonic(),revision=r['revision']+1)
    publish(r,notice)
def publish(r,notice=''):
    for slot,ws in r['clients'].items():
        broadcast([ws],pack(dict(type='lobby',code=r['code'],you=slot,leader=r['leader'],players=list(r['clients']),roles=r['roles'],random=r['random'],limit=r['limit'],ready=r['ready'],revision=r['revision'],notice=notice,loadout=r['loadouts'][slot])))
def begin(r,rematch=False):
    if not rematch and r['random']:
        r['roles'][0]=secrets.choice(('runner','oni')); r['roles'][1]=other(r['roles'][0])
    runner=r['roles'].index('runner'); oni=1-runner
    names=[CHOICES[i][r['loadouts'][runner if i<2 else oni][i]] for i in range(4)]
    r.update(a=player(180,'runner'),b=player(920,'oni'),inputs={x:new_input() for x in ('runner','oni')},start=time.monotonic()+2,phase='playing',ticks=0,winner=None,votes=set(),ready=False,round=r['round']+1,names=names,cd=[3,5,0 if names[2]=='Mine' else 3,5],shots=[],mines=[],fx=[],clone=None,cloneTime=0,cloneAI={},recall=None,blast=None,events=[],entitySeq=0)
    for slot,ws in r['clients'].items():
        broadcast([ws],pack(dict(type='start',code=r['code'],role=r['roles'][slot],state=state(r,r['roles'][slot]))))
def remove_room(r,reason):
    rooms.pop(r['code'],None); r['closed']=True
    room_send(r,dict(type='ended',reason=reason))

async def handler(ws):
    path=ws.request.path.split('?')[0]
    if path!='/ws101':
        await send(ws,dict(type='error',reason='version')); await ws.close(1008,'Update to v10.1'); return
    room=None; slot=None; window=time.monotonic(); count=0
    try:
        async for raw in ws:
            now=time.monotonic()
            if now-window>=1: window=now; count=0
            count+=1
            if count>100: await ws.close(1008,'Rate limit'); break
            try: m=json.loads(raw)
            except (ValueError,TypeError): continue
            if not isinstance(m,dict): continue
            typ=m.get('type')
            if typ=='ping':
                await send(ws,dict(type='pong',id=m.get('id'))); continue
            if typ=='create' and room is None:
                if len(rooms)>=MAX_ROOMS: await send(ws,dict(type='error',reason='busy')); continue
                code=f'{secrets.randbelow(1000000):06d}'
                while code in rooms: code=f'{secrets.randbelow(1000000):06d}'
                slot=0; room=dict(code=code,clients={0:ws},leader=0,roles=['runner','oni'],random=False,limit=60,updated=now,phase='lobby',closed=False,ready=False,revision=0,round=0,votes=set(),loadouts=[[0,0,0,0],[0,0,0,0]])
                rooms[code]=room; publish(room); continue
            if typ=='join' and room is None:
                code=m.get('code'); target=rooms.get(code) if isinstance(code,str) else None
                if not target or target['closed'] or target['phase']!='lobby' or len(target['clients'])!=1:
                    await send(ws,dict(type='error',reason='not_found')); continue
                room=target; slot=1-room['leader']; room['clients'][slot]=ws; room['loadouts'][slot]=[0,0,0,0]; lobby(room); continue
            if not room or room['closed']: continue
            if typ=='leave': break
            phase=room['phase']; leader=slot==room['leader']
            if phase=='lobby':
                if typ=='config' and leader:
                    action=m.get('action'); changed=False
                    if action=='swap': room['roles'].reverse(); room['random']=False; changed=True
                    elif action=='random': room['random']=not room['random']; changed=True
                    elif action=='limit' and type(m.get('limit')) is int and m['limit'] in (30,60,120) and room['limit']!=m['limit']:
                        room['limit']=m['limit']; changed=True
                    if changed: lobby(room)
                elif typ=='loadout' and type(m.get('index')) is int and 0<=m['index']<4 and type(m.get('value')) is int and 0<=m['value']<3:
                    i=m['index']; room['loadouts'][slot][i]=m['value']; lobby(room)
                elif typ=='ready' and not leader and len(room['clients'])==2 and m.get('revision')==room['revision']:
                    room['ready']=m.get('ready') is True; room['updated']=now; publish(room)
                elif typ=='start' and leader and len(room['clients'])==2 and room['ready'] and m.get('revision')==room['revision']:
                    begin(room)
            elif phase=='playing' and typ=='input' and m.get('round')==room['round']:
                d=m.get('move'); seq=m.get('seq'); inp=room['inputs'][room['roles'][slot]]
                if type(d) is int and d in (-1,0,1) and type(seq) is int and inp['seq']<seq<2**31:
                    inp['move']=d; inp['last']=now; inp['seq']=seq; inp['jump']|=m.get('jump') is True and now>=room['start']; inp['skill']|=m.get('skill') is True and now>=room['start']; inp['ult']|=m.get('ult') is True and now>=room['start']
            elif phase=='result' and m.get('round')==room['round']:
                if typ=='lobby': lobby(room,'back')
                elif typ=='rematch':
                    room['votes'].add(slot); room['updated']=now
                    if len(room['votes'])==2 and len(room['clients'])==2: begin(room,True)
                    else: room_send(room,dict(type='votes',players=list(room['votes']),round=room['round']))
    except ConnectionClosed: pass
    finally:
        if room and not room['closed']:
            room['clients'].pop(slot,None)
            if not room['clients']: remove_room(room,'empty')
            else:
                if slot==room['leader']: room['leader']=next(iter(room['clients']))
                lobby(room,'opponent_left')

async def tick_loop():
    next_tick=time.monotonic()
    while True:
        now=time.monotonic()
        for r in list(rooms.values()):
            if r['phase']!='playing':
                if now-r['updated']>600: remove_room(r,'expired')
                continue
            if now<r['start']: continue
            r['cd']=[max(0,c-DT) for c in r['cd']]
            for side,k,base in [('runner','a',0),('oni','b',2)]:
                inp=r['inputs'][side]
                if now-inp['last']>.4: inp['move']=0; inp['jump']=inp['skill']=inp['ult']=False
                if inp['skill']: activate(r,base)
                if inp['ult']: activate(r,base+1)
                inp['skill']=inp['ult']=False
                physics(r[k],inp['move'],inp['jump']); inp['jump']=False; inp['ack']=inp['seq']
            r['ticks']+=1; update_effects(r)
            if now-r['start']>3600: remove_room(r,'expired'); continue
            if r['winner']: r['phase']='result'; r['updated']=now
            if r['ticks']%2==0 or r['winner']: send_state(r)
        next_tick+=DT
        if next_tick<time.monotonic()-.1: next_tick=time.monotonic()
        await asyncio.sleep(max(0,next_tick-time.monotonic()))

def health(connection,request):
    if request.path.split('?')[0] not in ('/ws','/ws92','/ws10','/ws101'): return connection.respond(200,'TAG BATTLE v10.1 server ready\n')

async def main():
    async with serve(handler,'0.0.0.0',int(os.getenv('PORT','8765')),process_request=health,max_size=2048,max_queue=16,ping_interval=15,ping_timeout=15):
        print('TAG BATTLE v10.1 listening',flush=True)
        await tick_loop()

if __name__=='__main__': asyncio.run(main())

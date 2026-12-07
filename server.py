"""TAG BATTLE v9.2: server-authoritative movement and room matchmaking."""
import asyncio, json, os, secrets, time
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed
from websockets import broadcast

DT=1/60
PLATFORMS=[(20,680,1060,20),(140,570,310,12),(650,570,310,12),(395,460,310,12),(100,350,260,12),(740,350,260,12),(390,240,320,12),(120,175,180,12),(800,175,180,12)]
TOPS=sorted(PLATFORMS,key=lambda p:p[1]); BOTTOMS=sorted(PLATFORMS,key=lambda p:p[1]+p[3],reverse=True)
rooms={}; MAX_ROOMS=100

def player(x,kind):
    return dict(x=x,y=650,kind=kind,vy=0,ground=False,size=30)

def physics(a, direction, jump):
    oldx=a['x']; travel=direction*300*DT; a['x']+=travel
    if jump and a['ground']: a['vy']=-650; a['ground']=False
    for l,t,w,h in PLATFORMS:
        if travel and a['x']+15>l and a['x']-15<l+w and a['y']-30<t+h and a['y']>t:
            if travel>0 and oldx+15<=l+1: a['x']=l-15
            elif travel<0 and oldx-15>=l+w-1: a['x']=l+w+15
    a['x']=max(35,min(1065,a['x']))
    old=a['y']; a['vy']=min(900,a['vy']+1350*DT); a['y']+=a['vy']*DT; a['ground']=False
    for l,t,w,h in (TOPS if a['vy']>=0 else BOTTOMS):
        if not (a['x']+15>l and a['x']-15<l+w): continue
        if a['vy']>=0 and old<=t<=a['y']:
            a['y']=t; a['vy']=0; a['ground']=True; break
        if a['vy']<0 and a['y']-30<=t+h<=old-30:
            a['y']=t+h+30; a['vy']=0; break
    if a['y']<120: a['y']=120; a['vy']=max(0,a['vy'])

def pack(obj): return json.dumps(obj,separators=(',',':'))
async def send(ws,obj): await ws.send(pack(obj))
def room_send(r,obj): broadcast(list(r['clients'].values()),pack(obj))
def state(r):
    return dict(type='state',a=r['a'],b=r['b'],elapsed=r['ticks']/60,limit=r['limit'],winner=r['winner'],tick=r['ticks'],round=r['round'],acks={side:i['ack'] for side,i in r['inputs'].items()})

def new_input(): return dict(move=0,jump=False,last=time.monotonic(),seq=0,ack=0)
def other(role): return 'oni' if role=='runner' else 'runner'
def lobby(r,notice=''):
    r.update(phase='lobby',ready=False,votes=set(),updated=time.monotonic(),revision=r['revision']+1)
    publish(r,notice)
def publish(r,notice=''):
    for slot,ws in r['clients'].items():
        broadcast([ws],pack(dict(type='lobby',code=r['code'],you=slot,leader=r['leader'],players=list(r['clients']),roles=r['roles'],random=r['random'],limit=r['limit'],ready=r['ready'],revision=r['revision'],notice=notice)))
def begin(r,rematch=False):
    if not rematch and r['random']:
        r['roles'][0]=secrets.choice(('runner','oni')); r['roles'][1]=other(r['roles'][0])
    r.update(a=player(180,'runner'),b=player(920,'oni'),inputs={x:new_input() for x in ('runner','oni')},start=time.monotonic()+2,phase='playing',ticks=0,winner=None,votes=set(),ready=False,round=r['round']+1)
    initial=state(r)
    for slot,ws in r['clients'].items():
        broadcast([ws],pack(dict(type='start',code=r['code'],role=r['roles'][slot],state=initial)))
def remove_room(r,reason):
    rooms.pop(r['code'],None); r['closed']=True
    room_send(r,dict(type='ended',reason=reason))

async def handler(ws):
    path=ws.request.path.split('?')[0]
    if path!='/ws92':
        await send(ws,dict(type='error',reason='version')); await ws.close(1008,'Update to v9.2'); return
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
                slot=0; room=dict(code=code,clients={0:ws},leader=0,roles=['runner','oni'],random=False,limit=60,updated=now,phase='lobby',closed=False,ready=False,revision=0,round=0,votes=set())
                rooms[code]=room; publish(room); continue
            if typ=='join' and room is None:
                code=m.get('code'); target=rooms.get(code) if isinstance(code,str) else None
                if not target or target['closed'] or target['phase']!='lobby' or len(target['clients'])!=1:
                    await send(ws,dict(type='error',reason='not_found')); continue
                room=target; slot=1-room['leader']; room['clients'][slot]=ws; lobby(room); continue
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
                elif typ=='ready' and not leader and len(room['clients'])==2 and m.get('revision')==room['revision']:
                    room['ready']=m.get('ready') is True; room['updated']=now; publish(room)
                elif typ=='start' and leader and len(room['clients'])==2 and room['ready'] and m.get('revision')==room['revision']:
                    begin(room)
            elif phase=='playing' and typ=='input' and m.get('round')==room['round']:
                d=m.get('move'); seq=m.get('seq'); inp=room['inputs'][room['roles'][slot]]
                if type(d) is int and d in (-1,0,1) and type(seq) is int and inp['seq']<seq<2**31:
                    inp['move']=d; inp['last']=now; inp['seq']=seq; inp['jump']|=m.get('jump') is True and now>=room['start']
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
            for side,k in [('runner','a'),('oni','b')]:
                inp=r['inputs'][side]
                if now-inp['last']>.4: inp['move']=0; inp['jump']=False
                physics(r[k],inp['move'],inp['jump']); inp['jump']=False; inp['ack']=inp['seq']
            r['ticks']+=1; a,b=r['a'],r['b']
            if abs(a['x']-b['x'])<30 and abs(a['y']-b['y'])<30: r['winner']='ONI WINS!'
            elif r['limit'] is not None and r['ticks']>=r['limit']*60: r['winner']='RUNNER WINS!'
            elif now-r['start']>3600: remove_room(r,'expired'); continue
            if r['winner']: r['phase']='result'; r['updated']=now
            if r['ticks']%3==0 or r['winner']: room_send(r,state(r))
        next_tick+=DT
        if next_tick<time.monotonic()-.1: next_tick=time.monotonic()
        await asyncio.sleep(max(0,next_tick-time.monotonic()))

def health(connection,request):
    if request.path.split('?')[0] not in ('/ws','/ws92'): return connection.respond(200,'TAG BATTLE v9.2 server ready\n')

async def main():
    async with serve(handler,'0.0.0.0',int(os.getenv('PORT','8765')),process_request=health,max_size=2048,max_queue=16,ping_interval=15,ping_timeout=15):
        print('TAG BATTLE v9.2 listening',flush=True)
        await tick_loop()

if __name__=='__main__': asyncio.run(main())

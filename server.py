"""TAG BATTLE v18.5: server-authoritative movement and room matchmaking."""
import asyncio, json, os, secrets, time, math, zlib, base64, random, hashlib, gc
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed
from websockets import broadcast

VERSION='20.22.8' # new room rules and live resume semantics
RELEASE=VERSION
PROTOCOL=19
import accounts, social
from collections import defaultdict, deque
from functools import lru_cache
DB_READY=False
# Actual global event-loop simulation work, not an estimate of network latency.
TICK_METRICS220=deque(maxlen=300)
BOT_METRICS221=deque(maxlen=300)
BOT_WORK221=BOT_MAX221=BOT_STEPS221=BOT_SEARCHES221=BOT_DEFER221=0
GC_METRICS221=deque(maxlen=300)
_GC_START221={}
_RUNTIME_PREPARED221=False

def gc_monitor221(phase,info):
    generation=info['generation']
    if phase=='start':_GC_START221[generation]=time.monotonic()
    elif generation in _GC_START221:
        now=time.monotonic();GC_METRICS221.append((now,(now-_GC_START221.pop(generation))*1000,generation))

def diagnostics220(room,slot,ws,now):
    samples=[x for x in TICK_METRICS220 if now-x[0]<=3]
    if len(samples)>1:
        span=samples[-1][0]-samples[0][0]
        hz=(len(samples)-1)/span if span>0 else 0
        costs=sorted(x[1] for x in samples)
        work=round(sum(costs)/len(costs),2)
        p95=round(costs[math.ceil(len(costs)*.95)-1],2)
        late=round(max(x[2] for x in samples),2)
    else: hz=work=p95=late=None
    bot=[x for x in BOT_METRICS221 if now-x[0]<=5]
    bot_avg=round(sum(x[1] for x in bot)/len(bot),3) if bot else None
    bot_peak=round(max(x[1] for x in bot),3) if bot else None
    bot_one=round(max(x[2] for x in bot),3) if bot else None
    max_tick=round(max(costs),2) if len(samples)>1 else None
    gc_samples=[x for x in GC_METRICS221 if now-x[0]<=5]
    transport=getattr(ws,'transport',None)
    return dict(tickHz=round(hz,1) if hz is not None else None,workMs=work,p95Ms=p95,lateMs=late,
                botMs=bot_avg,botMaxMs=bot_peak,botSingleMaxMs=bot_one,tickMaxMs=max_tick,
                gcMaxMs=round(max((x[1] for x in gc_samples),default=0),2),gcCount=len(gc_samples),
                botSteps=sum(x[3] for x in bot),botSearches=sum(x[4] for x in bot),botDeferred=sum(x[5] for x in bot),
                queueBytes=transport.get_write_buffer_size() if transport else 0,
                skipped=(room or {}).get('skipped220',{}).get(slot,0))

DB_LIMIT=asyncio.Semaphore(4)
AUTH_LIMITS={}
SOCIAL_LIMITS={}
PARTY_IDLE={}
ACTIVITY185={} # authenticated heartbeat: (activity, monotonic timestamp)

def activity185(uid,now):
    phases={'queue':'matching','select':'selecting','recover':'reconnecting','lobby':'room','playing':'playing','result':'result'}
    for r in rooms.values():
        if not r['closed'] and any(r['accounts'].get(i)==uid for i in r['clients']):
            return phases.get(r['phase'],'online')
    status,seen=ACTIVITY185.get(uid,('offline',0))
    return status if now-seen<=35 else 'offline'

def annotate_activity185(data,now):
    for f in data.get('friends',[]):
        state=activity185(f['id'],now)
        f['activity']=state if state!='offline' or not f.get('online') else 'online'
        f['online']=f['activity']!='offline'
    for f in (data.get('party') or {}).get('members',[]):
        state=activity185(f['id'],now)
        f['activity']=state if state!='offline' or not f.get('online') else 'online'
        f['online']=f['activity']!='offline'
PARTY_MOVES={} # account -> (room code, instance, expiry)

async def db_call(fn,*args):
    if not DB_READY: raise accounts.AccountError('db_unavailable')
    async with DB_LIMIT: return await asyncio.to_thread(fn,*args)

async def db_init_loop():
    global DB_READY
    while not DB_READY:
        try:
            await asyncio.to_thread(accounts.init); await asyncio.to_thread(social.init); DB_READY=True; print('Account database ready',flush=True)
        except Exception as e:
            print('Account database unavailable:',type(e).__name__,flush=True); await asyncio.sleep(20)

def account_rate(ws,m):
    now=time.monotonic(); action=m.get('action'); sensitive=action in ('register','login','recover')
    if not sensitive:
        if action not in ('leaderboard212','claim_all','claim_progression','replay_list','replay_view','history211','save_public','buy','equip','character_buy','character_equip','character_upgrade','character_skin'):return True
        token=m.get('token')
        if not accounts.valid_token(token):return False
        key=('action',accounts.digest(token));q=AUTH_LIMITS.setdefault(key,deque())
        for k in list(AUTH_LIMITS):
            if k!=key and (not AUTH_LIMITS[k] or now-AUTH_LIMITS[k][-1]>=60):del AUTH_LIMITS[k]
        while q and now-q[0]>=60:q.popleft()
        if len(AUTH_LIMITS)>10000 or len(q)>=40:return False
        q.append(now);return True
    # Render proxy headers are not trusted for authentication. Limit by address and target ID.
    addr=str(ws.remote_address[0] if ws.remote_address else 'unknown')
    forwarded=ws.request.headers.get_all('X-Forwarded-For')
    if forwarded: addr=forwarded[-1].split(',')[-1].strip()[:80]
    keys=[('ip',addr),('global','auth')]
    if action in ('login','recover') and isinstance(m.get('id'),str): keys.append(('id',str(m['id'])[:64].casefold()))
    for k in list(AUTH_LIMITS):
        if not AUTH_LIMITS[k] or now-AUTH_LIMITS[k][-1]>=60: del AUTH_LIMITS[k]
    if len(AUTH_LIMITS)>10000:return False
    for k in keys:
        q=AUTH_LIMITS.setdefault(k,deque())
        while q and now-q[0]>=60:q.popleft()
        if len(q)>=(100 if k[0]=='global' else 8):return False
    for k in keys: AUTH_LIMITS[k].append(now)
    return True

async def account_handler(ws):
    try:
        raw=await asyncio.wait_for(ws.recv(),20); m=json.loads(raw)
        if not isinstance(m,dict): raise accounts.AccountError('bad_request')
        if not account_rate(ws,m):raise accounts.AccountError('rate_limit')
        action=m.get('action')
        if isinstance(action,str) and action.startswith('social_'):
            token=m.get('token')
            if not accounts.valid_token(token): raise accounts.AccountError('auth_required')
            now=time.monotonic(); key=accounts.digest(token)
            for k,t in list(SOCIAL_LIMITS.items()):
                if now-t[0]>=60: del SOCIAL_LIMITS[k]
            t=SOCIAL_LIMITS.get(key,(now,0))
            if len(SOCIAL_LIMITS)>=10000 and key not in SOCIAL_LIMITS or t[1]>=90: raise accounts.AccountError('rate_limit')
            SOCIAL_LIMITS[key]=(t[0],t[1]+1)
            info=None
            if action in ('social_invite','social_party_room'):
                uid=(await db_call(accounts.request,dict(action='profile',token=token)))['profile']['id']
                code=m.get('code'); r=rooms.get(code) if isinstance(code,str) else None
                if not invite_room(r,uid): raise accounts.AccountError('room_unavailable')
                info=dict(uid=uid,code=code,instance=r['instance'],free=r['capacity']-len(r['clients'])-len(r['reserved']),members=list(r['accounts'].values()))
            data=await db_call(social.request,m,info)
            if action=='social_list':
                uid=data.pop('_uid')
                now=time.monotonic()
                for i,(_,t) in list(ACTIVITY185.items()):
                    if now-t>35: ACTIVITY185.pop(i,None)
                reported=m.get('activity'); ACTIVITY185[uid]=(reported if reported in ('home','practice','watching','online') else 'online',now)
                annotate_activity185(data,now)
                for i,t in list(PARTY_IDLE.items()):
                    if now-t>30: PARTY_IDLE.pop(i,None)
                for i,move in list(PARTY_MOVES.items()):
                    if move[2]<now: PARTY_MOVES.pop(i,None)
                if m.get('partyIdle') is True: PARTY_IDLE[uid]=now
                else: PARTY_IDLE.pop(uid,None)
                move=PARTY_MOVES.get(uid)
                if move and m.get('partyIdle') is True:
                    r=rooms.get(move[0]); p=data.get('party')
                    if r and r['instance']==move[1] and uid in r.get('party_pending',{}) and p and p['leader']==r.get('party_leaders',{}).get(uid):
                        data['partyMove']=dict(code=move[0],instance=move[1],mode=r['mode'])
            if action=='social_invite_accept':
                r=rooms.get(data.get('code'))
                if data.get('expired') or not invite_room(r,data.get('sender')) or r['instance']!=data['instance'] or data['uid'] in r['accounts'].values(): raise accounts.AccountError('room_unavailable')
                data=dict(code=r['code'],instance=r['instance'])
        else:
            data=await db_call(accounts.request,m)
        await send(ws,dict(ok=True,**data))
    except accounts.AccountError as e: await send(ws,dict(ok=False,reason=str(e)))
    except (ConnectionClosed,asyncio.TimeoutError): pass
    except Exception as e:
        print('Account request failed:',type(e).__name__,flush=True)
        try: await send(ws,dict(ok=False,reason='db_unavailable'))
        except ConnectionClosed: pass

def rating_context(r):
    humans={i:int(r['ratings'][i]) for i in r['clients'] if r['accounts'].get(i) and i in r['ratings']}
    oni=next((i for i in humans if r['roles'][i]=='oni'),None)
    if r.get('mode')!='match' or len(humans)<2 or oni is None:return {}
    runners=[v for i,v in humans.items() if i!=oni]
    k={2:20,3:30,4:50}[len(humans)]
    return {i:(v,sum(runners)/len(runners) if i==oni else humans[oni],k) for i,v in humans.items()}

def rating_delta218(context,won):
    own,enemy,k=context
    expected=1/(1+10**max(-12,min(12,(enemy-own)/400)))
    # Symmetric rounding and at least one point for a rated result (except floor at settlement).
    return (1 if won else -1)*max(1,math.floor(k*((1-expected) if won else expected)+.5))

def match_records218(r,abandoned=False):
    context=r.get('rating_context218',{})
    records={}
    for v in result_rows(r):
        i=v['slot'];active=i in r['clients'] and i not in r.get('departed',set()) and not abandoned
        won=bool(active and (v['escaped'] if v['role']=='runner' else r['winner']=='ONI WINS!'))
        records[i]=dict(played=int(time.time()),role=v['role'],won=won,ranked=i in context,map=r['active_map'],character=r['actors'][i].get('character','blue'),xp=(80 if won else 40) if active else 0,rating_delta=rating_delta218(context[i],won) if i in context else 0)
    return records

async def persist_match(r,awards,records=None,match_id=None):
    # Match ID and eligible accounts are frozen at the final simulation tick.
    match_id=match_id or r['match_id']; records=records if records is not None else match_records218(r)
    for delay in (0,1,3,8):
        try:
            if delay: await asyncio.sleep(delay)
            paid=await db_call(accounts.award,match_id,awards,records)
            if r.get('match_id')!=match_id:return
            r['paid_rewards']=paid;r['reward_pending']=False
            if not r['closed'] and r['phase']=='result':send_state(r)
            return
        except Exception as e: print('Reward persistence failed:',type(e).__name__,flush=True)
    if r.get('match_id')!=match_id:return
    r['reward_pending']=False;r['reward_failed']=True
    if not r['closed'] and r['phase']=='result':send_state(r)

SKIN_IDS={r:{s for s,v in accounts.PRICES.items() if v[0]==r} for r in ('runner','oni')}
def clean_skins(value):
    value=value if isinstance(value,dict) else {}
    return {r: value.get(r) if isinstance(value.get(r),str) and value[r] in SKIN_IDS[r] else ('oni' if r=='oni' else 'nige') for r in SKIN_IDS}

RECONNECT_SECONDS=60
REPLAY_MAX_FRAMES=1801
MATCH_WAIT=30
MATCH_SELECT=15
def player_name(value,slot):
    if not isinstance(value,str): value=''
    value=''.join(c for c in value if not (ord(c)<32 or 127<=ord(c)<=159 or 0x202a<=ord(c)<=0x202e or 0x2066<=ord(c)<=0x2069 or 0xd800<=ord(c)<=0xdfff)).strip()[:16]
    return value or f'Player {slot+1}'

# Balance settings: edit here, not the simulation or display code.
BALANCE = {
    'classRevision': 224,
    'skillCD': 5,
    'ultCD': 12,
    'dashCD': 7,
    'impactCD': 15,
    'ghostTime': 3,
    'ghostRange': 100,
    'shrinkTime': 3,
    'shrinkSize': 15,
    'shrinkGravity': 0.75,
    'snowTime': 1.3,
    'snowSpeed': 520,
    'snowSlow': 2,
    'wrapTime': 5,
    'impactRange': 250,
    'impactKnock': 600,
    'impactStun': 0.5,
    'impactKnockTime': 0.5,
    'impactLift': 350,
    'dashDistance': 400,
    'dashSpeed': 1000,
    'airJumps': 1,
    'shieldTime': 4,
    'shieldPenalty': 1,
    'shieldPenaltySpeed': 0.5,
    'shieldKnock': 500,
    'shieldKnockTime': 0.4,
    'shieldLift': 260,
    'shieldGrace': 0.65,
    'speedTime': 3,
    'speedMultiplier': 1.25,
    'minePlaceCD': 1,
    'mineArmCD': 3,
    'mineResetCD': 5,
    'mineContactCD': 5,
    'mineRadius': 75,
    'mineSlowTime': 2,
    'slowMultiplier': 0.25,
    'recallTime': 5,
    'anchorRange': 350,
    'anchorSpeed': 800,
    'mushroomLife': 10,
    'mushroomTime': 5,
    'mushroomJump': 2,
    'giantSize': 60,
    'giantTime': 4,
    'cloneTime': 8,
    'cloneStun': 1.5,
    'blastRange': 240,
    'blastDelay': 1,
    'blastStun': 2,
    'wallHeight': 150,
    'wallLife': 5,
    'normSpeed': 1.05, 'floaterDuration': 1.2, 'floaterRecharge': 0.8, 'kletDuration': 1.3,
    'sprinMax': 1.1, 'sprinMin': 0.8, 'sprinGauge': 1.5,
    'prideNormal': 0.8, 'prideBoost': 1.4, 'prideTime': 5, 'prideEnemySlow': 0.7, 'prideEnemyTime': 2,
    'reviraSlow': 0.65, 'reviraTime': 7, 'reviraRescueExtra': 3,
    'crystalMax': 4, 'crystalCapacity': 25, 'crystalReviveCost': 25,

    # Result scoring (whole completed seconds and distance units).
    'scoreSurvive': 1, 'scoreEscape': 200, 'scoreDistanceUnit': 100,
    'scoreVictory1': 200, 'scoreVictory2': 100, 'scoreVictory3': 50,
    'scoreNearRadius': 300, 'scoreNear': 3,
    'scoreCatch1': 300, 'scoreCatch2': 160, 'scoreCatch3': 120, 'scoreRemaining': 3,
}
RULESET_ID=hashlib.sha256((json.dumps(BALANCE,sort_keys=True)+'|projectile228|speed700|radius7|circle|rate0.7').encode()).hexdigest()[:8]
DT=1/60
GAME_RATE=0.7
REAL_STEP=DT/GAME_RATE
SHOT_SPEED=700.
SHOT_RANGE=600.
SHOT_RADIUS=7.
SHOT_WINDUP_TICKS=18
SHOT_COOLDOWN_TICKS=90
MAPS={'classic': [[20, 680, 1060, 20], [140, 570, 310, 12], [650, 570, 310, 12], [395, 460, 310, 12], [100, 350, 260, 12], [740, 350, 260, 12], [390, 240, 320, 12], [120, 175, 180, 12], [800, 175, 180, 12]], 'zigzag': [[20, 680, 1060, 20], [70, 570, 250, 12], [780, 570, 250, 12], [265, 450, 235, 12], [600, 450, 235, 12], [65, 330, 235, 12], [800, 330, 235, 12], [250, 210, 235, 12], [615, 210, 235, 12], [485, 555, 130, 12], [485, 310, 130, 12]], 'towers': [[20, 680, 1060, 20], [170, 565, 760, 12], [280, 450, 540, 12], [390, 335, 320, 12], [485, 220, 130, 12], [45, 465, 100, 12], [955, 465, 100, 12], [140, 350, 100, 12], [860, 350, 100, 12]], 'ladder': [[20, 680, 1060, 20], [95, 555, 210, 12], [440, 555, 220, 12], [795, 555, 210, 12], [225, 430, 240, 12], [635, 430, 240, 12], [55, 305, 140, 12], [310, 305, 145, 12], [645, 305, 145, 12], [905, 305, 140, 12], [45, 190, 105, 12], [250, 190, 105, 12], [495, 190, 110, 12], [745, 190, 105, 12], [950, 190, 105, 12]], 'frost': [[20, 680, 1060, 20], [90, 560, 210, 12], [800, 560, 210, 12], [250, 440, 180, 12], [650, 440, 180, 12], [80, 320, 210, 12], [810, 320, 210, 12], [250, 200, 180, 12], [650, 200, 180, 12], [455, 560, 130, 12], [455, 320, 130, 12], [70, 200, 110, 12], [920, 200, 110, 12]]}
RULES={'zigzag': {'oneWay': [3, 4, 7, 8, 9, 10], 'moving': {'9': [30, 360, 0], '10': [40, 360, 180]}}, 'frost': {'ice': [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12], 'blink': {'9': 0, '10': 180, '11': 90, '12': 270}}}
for _rule in RULES.values():
    for _name in ('moving','blink'):
        if _name in _rule: _rule[_name]={int(k):v for k,v in _rule[_name].items()}

PLATFORMS=MAPS['classic']; TOPS=PLATFORMS; BOTTOMS=PLATFORMS; WALLS=PLATFORMS; ACTIVE_IDS=set(range(len(PLATFORMS))); ACTIVE_MAP='classic'
ACTIVE_ITEMS221=tuple(enumerate(PLATFORMS))
rooms={}; MAX_ROOMS=100

CHOICES=[('Ghost','Shrink','Snowball','DashThrough','DoubleJump'),('Swap','Wrap','Impact','GuardianShield'),('Speed','Mine','Recall','Anchor','OniMushroom'),('Giant','Clone','Blast','Blockade')]
def ability_cd(n,i): return BALANCE['dashCD'] if n=='DashThrough' else BALANCE['impactCD'] if n=='Impact' else BALANCE['ultCD'] if i%2 else BALANCE['skillCD']
MINE_PLACE_CD=BALANCE['minePlaceCD']; MINE_ARM_CD=BALANCE['mineArmCD']; MINE_RESET_CD=BALANCE['mineResetCD']; MINE_CONTACT_CD=BALANCE['mineContactCD']; MINE_RADIUS=BALANCE['mineRadius']
BLUE='#37b9ff'; RED='#ff5564'
# ---------------------------------------------------------------------------
# Physics and collision
# ---------------------------------------------------------------------------
def clamp(x,a,b): return max(a,min(b,x))
def sign(x): return (x>0)-(x<0)
def player(x,kind):
    return dict(x=x,y=650,kind=kind,vy=0,ground=False,size=30,slow=0,boost=0,ghost=0,wrap=0,wrapPass=None,resize=0,stun=0,knock=0,knockTime=0,tele=0,slide=0,face=1 if x<550 else -1,dash=0,dashDir=1,anchorPull=0,anchorEnd=0,anchorX=0,anchorY=0,anchorShow=0,airJump=0,shield=0,shieldSlow=0,mushBuff=0,hallucination=0,tagGrace=0)
def box(a): return (a['x']-a['size']/2,a['y']-a['size'],a['x']+a['size']/2,a['y'])
def overlap(a,b): return a[0]<b[2] and a[2]>b[0] and a[1]<b[3] and a[3]>b[1]
BARRICADES=[]
def wall_key(p): return [p['l'],p['t'],p['w'],p['h']]
def barricade_rects(a):
    return [] if a.get('ghost',0)>0 or a.get('kind')=='oni' else [tuple(wall_key(p)) for p in BARRICADES if wall_key(p)!=a.get('wrapPass')]
def spend_wrap(a,ps,metric):
    if not a.get('wrap') or a.get('ghost',0)>0 or a.get('wrapPass'): return
    nearest=min(ps,key=metric,default=None)
    if nearest is not None and math.isfinite(metric(nearest)) and any(tuple(wall_key(p))==tuple(nearest) for p in BARRICADES):
        # A coincident natural platform still takes priority.
        if not any(tuple(p)==tuple(nearest) for p in WALLS):
            a['wrap']=0; a['wrapPass']=list(nearest)
def finish_wrap(a):
    if a.get('wrapPass') and not any(wall_key(p)==a['wrapPass'] and overlap(box(a),(p['l'],p['t'],p['r'],p['b'])) for p in BARRICADES): a['wrapPass']=None
def mushroom_pass(a): return a.get('kind')=='oni' and a.get('mushBuff',0)>1e-8
def solid_walls(a):
    base=[] if mushroom_pass(a) else WALLS
    return base+barricade_rects(a) if BARRICADES else base
def vertical_platforms(a):
    base=TOPS if a['vy']>=0 else [] if mushroom_pass(a) else BOTTOMS
    if not BARRICADES: return base
    return sorted(base+barricade_rects(a),key=(lambda p:p[1]) if a['vy']>=0 else (lambda p:p[1]+p[3]),reverse=a['vy']<0)
def embedded_in_stage(a):
    x,y,r,b=box(a)
    return any(x<l+w and r>l and y<t+h and b>t for l,t,w,h in solid_walls(a))
def can_tag(a,b):
    if a.get('dash',0)>0 or a.get('tagGrace',0)>0 or not overlap(box(a),box(b)) or embedded_in_stage(a) or embedded_in_stage(b) or any(mushroom_pass(q) and any(overlap(box(q),(l,t,l+w,t+h)) for l,t,w,h in WALLS) for q in (a,b)): return False
    x,y=box(a),box(b)
    if any(max(x[0],y[0])<l+w and min(x[2],y[2])>l and ((a['y']-a['size']/2<t)!=(b['y']-b['size']/2<t)) for i,(l,t,w,h) in enumerate(PLATFORMS) if i in ACTIVE_IDS and i in RULES.get(ACTIVE_MAP,{}).get('oneWay',[])): return False
    return True
def center(a): return (a['x'],a['y']-a['size']/2)
def distance(a,b): return math.hypot(a[0]-b[0],a[1]-b[1])
def ghost_visible(a,b): return not a.get('ghost') or distance(center(a),center(b))<BALANCE['ghostRange']
def safe(a):
    h=a['size']/2; lo=20+h; hi=1100-lo; low=90+a['size']; high=680
    x=clamp(a['x'],lo,hi); y=clamp(a['y'],low,high)
    xs=[x,lo,hi]; ys=[y,low,high];walls=solid_walls(a);size=a['size']
    # Only the same rectangles and candidate positions, without rebuilding tuples/boxes per candidate.
    bounds=[(l,t,l+w,t+k) for l,t,w,k in walls]
    for l,t,w,k in walls:xs.extend((l-h,l+w+h));ys.extend((t,t+k+size))
    best=(float('inf'),x,y)
    for xx in xs:
        if not lo<=xx<=hi:continue
        vertical=[(t,b) for l,t,r,b in bounds if xx-h<r and xx+h>l]
        dx=(xx-x)**2
        for yy in ys:
            if not low<=yy<=high:continue
            score=dx+(yy-y)**2
            if score>=best[0] or any(yy>t and yy-size<b for t,b in vertical):continue
            best=(score,xx,yy)
    a['x'],a['y']=best[1:]; a['ground']=a['vy']>=0 and any(abs(t-a['y'])<.01 and a['x']+h>l and a['x']-h<l+w for l,t,w,k in TOPS)
    if a['ground'] or a['y']!=y: a['vy']=0

def grow(a,lo,hi):return lo+(hi-lo)*(a.get('level',1)-1)/9

def max_air(a):return 2 if a.get('character')=='orange' and a.get('level',1)==10 else 1

def ceiling_contact(a):
    h=a['size']/2; y=a['y']-a['size']
    return y<=90+.01 or any(abs(y-t-k)<.01 and a['x']+h>l and a['x']-h<l+w for l,t,w,k in BOTTOMS)

def proximity224(r):
    b=r['b']; norm_oni=b.get('character')=='blue' and b.get('level',1)==10
    for a in r['actors'].values():
        a['near224']=0.;a['normSlow224']=1.
        if a['kind']=='runner' and not a.get('caught'):
            f=clamp(1-distance(center(a),center(b))/120,0,1)
            if a.get('character')=='blue' and a.get('level',1)==10:a['near224']=f
            if norm_oni:a['normSlow224']=1-.1*f

def wall_jump224(a,d):
    prev=a.get('wallDir224',0);a['wallDir224']=d
    if a.get('character')!='green' or not d or d==prev or a['ground'] or not a.get('climbing224') or not class_wall(a):return 0
    h=a['size']/2
    blocked=(d<0 and a['x']<=20+h+.5) or (d>0 and a['x']>=1080-h-.5) or any(a['y']-a['size']<t+k and a['y']>t and (abs(a['x']+h-l)<1 if d>0 else abs(a['x']-h-l-w)<1) for l,t,w,k in solid_walls(a))
    if blocked:return 0
    a['vy']=-220;a['wallJump224']=.18;a['wallJumpDir224']=d;a['climbing224']=False
    return d

def speed_multiplier2221(a):
    k=a.get('character','blue');lv=a.get('level',1);g=a.get('energy',1.)
    if k=='yellow':
        low=.90*BALANCE['sprinMin'];high=1.55*BALANCE['sprinMax'];return low+(high-low)*g
    if k=='blue':return grow(a,1.05,1.25)+(.1*a.get('near224',0) if lv==10 and a['kind']=='runner' else 0)
    if k=='purple':return grow(a,1.3,1.5) if a.get('prideBoostTime',0)>1e-8 else min(1.2,.8*1.02**min(21,a.get('prideCount224',0))) if lv==10 else .8
    if k=='orange':return .96
    if k=='pink':return grow(a,.6,.5) if a.get('reviraSlowTime',0)>1e-8 else .95
    return 1

def class_speed(a,d):
    if a.get('character')=='yellow':
        lv=a.get('level',1);g=a.get('energy',1.)
        a['energy']=clamp(g+DT*(grow(a,.6,.9) if not d and a['ground'] else -.27 if d else 0),0,1)
    mult=speed_multiplier2221(a)
    if a['kind']=='runner' and a.get('prideEnemyTime',0)>1e-8:mult*=a.get('prideSlow224',.7)
    for timer in ('prideBoostTime','reviraSlowTime','prideEnemyTime'):
        if a.get(timer,0)>0:a[timer]=max(0.,a[timer]-DT)
    return mult*a.get('normSlow224',1.)
def class_wall(a):
    h=a['size']/2
    return a['x']<=20+h+.5 or a['x']>=1080-h-.5 or any(a['y']-a['size']<t+k and a['y']>t and min(abs(a['x']+h-l),abs(a['x']-h-l-w))<1 for l,t,w,k in solid_walls(a))
def wall_toward226(a,d):
    if not d:return False
    h=a['size']/2
    if (d<0 and a['x']<=20+h+.5) or (d>0 and a['x']>=1080-h-.5):return True
    return any(a['y']-a['size']<t+k and a['y']>t and (abs(a['x']+h-l)<1 if d>0 else abs(a['x']-h-l-w)<1) for l,t,w,k in solid_walls(a))

def physics(a, direction, jump, hold=False):
    k=a.get('character','blue');lv=a.get('level',1)
    if a.get('caught'):return
    special=(k=='cyan' and (hold or jump)) or (k=='green' and (wall_toward226(a,direction) or ((hold or jump) and not direction)))
    if a['ground']:
        if k in ('cyan','green') and not special:
            a['energy']=min(1.,a.get('energy',1.)+DT/(grow(a,2.4,2.0) if k=='cyan' else 3.0))
        if k=='orange':a['extraJump']=max_air(a)
    wall_jump224(a,direction)
    mult=class_speed(a,direction)
    # Purple ignores external status modifiers; capture/rescue protection is a rule, not a status.
    if k=='purple':
        for effect in ('slow','boost','ghost','wrap','resize','stun','shield','shieldSlow','mushBuff','hallucination','knock','knockTime','dash','anchorPull','anchorShow','airJump','slide'):
            a[effect]=0
        a['wrapPass']=None
    was_shield=a.get('shield',0)
    for timer in ('slow','boost','ghost','wrap','resize','stun','shield','shieldSlow','mushBuff','hallucination','tagGrace','anchorShow'): a[timer]=max(0,a.get(timer,0)-DT)
    if was_shield>0 and a['shield']<=1e-8: a['shield']=0; a['shieldSlow']=BALANCE['shieldPenalty']
    if direction: a['face']=sign(direction)
    if not a['resize'] and a['size']!=30:
        a['size']=30
        if embedded_in_stage(a): safe(a); a['tele']+=1
    h=a['size']/2; margin=20+h; oldx=a['x']; travel=0
    if a['knockTime']>0:
        t=min(DT,a['knockTime']); travel=a['knock']*t; a['knockTime']=max(0,a['knockTime']-t)
        if not a['knockTime']: a['knock']=0
    if not a['stun'] and not a.get('anchorPull'):
        speed=240*mult*(BALANCE['speedMultiplier'] if a['boost'] else 1)*(BALANCE['slowMultiplier'] if a['slow'] else 1)*(BALANCE['shieldPenaltySpeed'] if a['shieldSlow'] else 1)
        if k!='purple' and not mushroom_pass(a) and (ice:=RULES.get(ACTIVE_MAP,{}).get('ice')) and support(a) in ice:
            a['slide']=clamp(a.get('slide',0)+direction*speed*7*DT if direction else a.get('slide',0)*math.exp(-2.6*DT),-speed*1.08,speed*1.08)
            if abs(a['slide'])<4: a['slide']=0
            travel+=a['slide']*DT
        else: a['slide']=0; travel+=direction*speed*DT
        if k!='cyan' and jump and (not a['slow'] or a['kind']=='runner') and (a['ground'] or a.get('airJump') or (k=='orange' and a.get('extraJump',1))):
            if not a['ground']: a['airJump']=max(0,a.get('airJump',0)-1);a['extraJump']=max(0,a.get('extraJump',1)-1)
            a['vy']=-650*({'green':.78,'yellow':1.3 if lv==10 else 1.,'orange':grow(a,.83,.93) if not a['ground'] else grow(a,.92,1.1)}.get(k,1))*(BALANCE['mushroomJump'] if mushroom_pass(a) else 1); a['ground']=False
            if k=='yellow' and lv==10:a['energy']=min(1.,a['energy']+.3)
    if a.get('dash',0)>0:
        travel=a.get('dashDir',1)*BALANCE['dashSpeed']*min(DT,a['dash']); a['dash']=max(0,a['dash']-DT)
        if a['dash']<1e-8: a['dash']=0; a['tagGrace']=max(a['tagGrace'],DT)
    if a.get('anchorPull'):
        if a['stun']: a['anchorPull']=0; a['anchorShow']=0
        else: travel=clamp(a['anchorEnd']-a['x'],-BALANCE['anchorSpeed']*DT,BALANCE['anchorSpeed']*DT); a['knock']=a['knockTime']=a['slide']=0
    if a.get('wallJump224',0)>0:
        travel=a['wallJumpDir224']*240*grow(a,1.,1.5)*DT;a['wallJump224']=max(0.,a['wallJump224']-DT)
    a['x']+=travel
    def horizontal_metric(p):
        l,t,w,k=p
        if not a['y']-a['size']<t+k or not a['y']>t: return math.inf
        if travel>0 and oldx+h<=l+1 and a['x']+h>l: return max(0,l-oldx-h)
        if travel<0 and oldx-h>=l+w-1 and a['x']-h<l+w: return max(0,oldx-h-l-w)
        return math.inf
    if travel: spend_wrap(a,solid_walls(a),horizontal_metric)
    for l,t,w,k in solid_walls(a):
        if travel and a['y']-a['size']<t+k and a['y']>t:
            if travel>0 and oldx+h<=l+1 and a['x']+h>l: a['x']=l-h; a['knock']=a['knockTime']=a['slide']=0
            elif travel<0 and oldx-h>=l+w-1 and a['x']-h<l+w: a['x']=l+w+h; a['knock']=a['knockTime']=a['slide']=0
    if a['wrap'] and not margin<=a['x']<=1100-margin:
        a['x']=1100-margin if a['x']<margin else margin; a['wrap']=0; a['tele']+=1
    a['x']=clamp(a['x'],margin,1100-margin)
    if (a['x']==margin and a['slide']<0) or (a['x']==1100-margin and a['slide']>0): a['slide']=0
    if (a['x']==margin and a['knock']<0) or (a['x']==1100-margin and a['knock']>0): a['knock']=a['knockTime']=a['slide']=0
    if a.get('anchorPull') and (abs(a['x']-a['anchorEnd'])<1e-6 or abs(a['x']-oldx-travel)>1e-6): a['anchorPull']=0; a['anchorShow']=min(a['anchorShow'],.12)
    k=a.get('character','blue')
    a['climbing224']=False
    special=(k=='cyan' and (hold or jump)) or (k=='green' and (wall_toward226(a,direction) or ((hold or jump) and not direction)))
    if special and (a.get('energy',1)>0 or (k=='cyan' and lv==10 and ceiling_contact(a))) and (k=='cyan' or class_wall(a)) and not a.get('wallJump224',0):
        if k=='cyan' and lv==10 and ceiling_contact(a):a['energy']=min(1.,a.get('energy',1.)+DT/grow(a,2.4,2.0))
        else:a['energy']=max(0,a.get('energy',1)-DT/(grow(a,2.,3.5) if k=='cyan' else grow(a,2.3,3.3)))
        a['vy']=(-240 if k=='cyan' else -220*(1.5 if lv==10 else 1))-1350*DT;a['climbing224']=k=='green'
    old=a['y']; a['vy']=min(900,a['vy']+1350*(BALANCE['shrinkGravity'] if a['kind']=='runner' and a['size']<30 else 1)*DT); a['y']+=a['vy']*DT; a['ground']=False
    def vertical_metric(p):
        l,t,w,k=p
        if not (a['x']+h>l and a['x']-h<l+w): return math.inf
        if a['vy']>=0 and old<=t<a['y']: return max(0,t-old)
        if a['vy']<0 and a['y']-a['size']<t+k<=old-a['size']: return max(0,old-a['size']-t-k)
        return math.inf
    spend_wrap(a,vertical_platforms(a),vertical_metric)
    for l,t,w,k in vertical_platforms(a):
        if not (a['x']+h>l and a['x']-h<l+w): continue
        if a['vy']>=0 and old<=t<=a['y']: a['y']=t; a['vy']=0; a['ground']=True; break
        if a['vy']<0 and a['y']-a['size']<=t+k<=old-a['size']: a['y']=t+k+a['size']; a['vy']=0; break
    if a['y']<90+a['size']: a['y']=90+a['size']; a['vy']=max(0,a['vy'])
    finish_wrap(a)
    if embedded_in_stage(a): safe(a); a['tele']+=1
    if a.get('character')=='orange' and a['ground']:a['extraJump']=max_air(a)

# Prediction-only fast path for ordinary v20 characters (legacy effects are disabled).
# Any active legacy effect or barricade uses authoritative physics instead.
_PRED_EFFECTS221=('slow','boost','ghost','wrap','resize','stun','shield','shieldSlow','mushBuff','hallucination','knock','knockTime','dash','anchorPull','airJump','tagGrace')
def prediction_physics221(a):
    return physics if BARRICADES or a['size']!=30 or a.get('caught') or any(a.get(k) for k in _PRED_EFFECTS221) or a.get('wrapPass') else fast_prediction221

def fast_prediction221(a,d,jump,hold=False):
    k=a.get('character','blue');lv=a.get('level',1);special=(k=='cyan' and (hold or jump)) or (k=='green' and (wall_toward226(a,d) or ((hold or jump) and not d)))
    if a['ground']:
        if k in ('cyan','green') and not special:a['energy']=min(1.,a.get('energy',1.)+DT/(grow(a,2.4,2.0) if k=='cyan' else 3.0))
        if k=='orange':a['extraJump']=max_air(a)
    wall_jump224(a,d)
    mult=class_speed(a,d)
    if d:a['face']=d
    if k!='purple' and (ice:=RULES.get(ACTIVE_MAP,{}).get('ice')) and support(a) in ice:
        speed=240*mult;slide=clamp(a.get('slide',0)+d*speed*7*DT if d else a.get('slide',0)*math.exp(-2.6*DT),-speed*1.08,speed*1.08)
        a['slide']=0 if abs(slide)<4 else slide;travel=a['slide']*DT
    else:a['slide']=0;travel=d*(240*mult)*DT
    if k!='cyan' and jump and (a['ground'] or (k=='orange' and a.get('extraJump',1))):
        if not a['ground']:a['extraJump']=max(0,a.get('extraJump',1)-1)
        a['vy']=-650*({'green':.78,'yellow':1.3 if lv==10 else 1.,'orange':grow(a,.83,.93) if not a['ground'] else grow(a,.92,1.1)}.get(k,1));a['ground']=False
        if k=='yellow' and lv==10:a['energy']=min(1.,a['energy']+.3)
    if a.get('wallJump224',0)>0:
        travel=a['wallJumpDir224']*240*grow(a,1.,1.5)*DT;a['wallJump224']=max(0.,a['wallJump224']-DT)
    oldx=a['x'];x=oldx+travel;y=a['y']
    if travel:
        for l,t,w,h in WALLS:
            if y-30<t+h and y>t:
                if travel>0 and oldx+15<=l+1 and x+15>l:x=l-15;a['slide']=0
                elif travel<0 and oldx-15>=l+w-1 and x-15<l+w:x=l+w+15;a['slide']=0
    x=clamp(x,35,1065);a['x']=x
    if (x==35 and a['slide']<0) or (x==1065 and a['slide']>0):a['slide']=0
    a['climbing224']=False
    special=(k=='cyan' and (hold or jump)) or (k=='green' and (wall_toward226(a,d) or ((hold or jump) and not d)))
    if special and (a.get('energy',1)>0 or (k=='cyan' and lv==10 and ceiling_contact(a))) and (k=='cyan' or class_wall(a)) and not a.get('wallJump224',0):
        if k=='cyan' and lv==10 and ceiling_contact(a):a['energy']=min(1.,a.get('energy',1.)+DT/grow(a,2.4,2.0))
        else:a['energy']=max(0,a.get('energy',1)-DT/(grow(a,2.,3.5) if k=='cyan' else grow(a,2.3,3.3)))
        a['vy']=(-240 if k=='cyan' else -220*(1.5 if lv==10 else 1))-1350*DT;a['climbing224']=k=='green'
    old=y;vy=min(900,a['vy']+1350*DT);y+=vy*DT;ground=False
    for l,t,w,h in TOPS if vy>=0 else BOTTOMS:
        if not (x+15>l and x-15<l+w):continue
        if vy>=0 and old<=t<=y:y=t;vy=0;ground=True;break
        if vy<0 and y-30<=t+h<=old-30:y=t+h+30;vy=0;break
    if y<120:y=120;vy=max(0,vy)
    a['y']=y;a['vy']=vy;a['ground']=ground
    if any(x-15<l+w and x+15>l and y-30<t+h and y>t for l,t,w,h in WALLS):safe(a);a['tele']+=1
    if k=='orange' and a['ground']:a['extraJump']=max_air(a)

# Same platform links as the offline CPU, compressed to keep a single deployable file.
MAP_GRAPHS=json.loads(zlib.decompress(base64.b64decode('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')))
PHASE_GRAPHS=json.loads(zlib.decompress(base64.b64decode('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')))
PHASE_HOPS={}
def make_hops(graph):
    hops=[]
    for goal in range(len(graph)):
        ds=[999]*len(graph); ds[goal]=0; queue=[goal]
        for q in queue:
            for i,edges in enumerate(graph):
                if ds[i]==999 and any(e[0]==q for e in edges): ds[i]=ds[q]+1; queue.append(i)
        hops.append(ds)
    return hops
MAP_HOPS={k:make_hops(g) for k,g in MAP_GRAPHS.items()}
PHASE_HOPS.update({(k,int(p)):make_hops(g) for k,phases in PHASE_GRAPHS.items() for p,g in phases.items()})
GRAPH=MAP_GRAPHS['classic']; HOPS=MAP_HOPS['classic']
@lru_cache(maxsize=730)
def geometry221(key,k):
    rule=RULES.get(key,{})
    result=[];active=set();moving=rule.get('moving',{});blink=rule.get('blink',{});oneway=rule.get('oneWay',[])
    for i,(l,t,w,h) in enumerate(MAPS[key]):
        if i in moving:
            amp,period,phase=moving[i]; t+=math.floor(amp*math.sin(2*math.pi*(k+phase)/period)*1000+.5)/1000
        result.append((l,t,w,h))
        if i not in blink or (k+blink[i])%360<240:active.add(i)
    tops=sorted([p for i,p in enumerate(result) if i in active],key=lambda p:p[1]);walls=[p for i,p in enumerate(result) if i in active and i not in oneway]
    return result,active,tops,walls,sorted(walls,key=lambda p:p[1]+p[3],reverse=True),tuple((i,p) for i,p in enumerate(result) if i in active)

def set_map(key,tick=0,actors=()):
    global PLATFORMS,TOPS,BOTTOMS,WALLS,ACTIVE_IDS,ACTIVE_MAP,GRAPH,HOPS,BARRICADES,ACTIVE_ITEMS221
    BARRICADES=[]
    rule=RULES.get(key,{})
    phase=tick%360 if rule.get('moving') or rule.get('blink') else 0
    if rule and actors:
        old,old_ids,*_=geometry221(key,(tick-1)%360)
    PLATFORMS,ACTIVE_IDS,TOPS,WALLS,BOTTOMS,ACTIVE_ITEMS221=geometry221(key,phase);ACTIVE_MAP=key
    if rule and actors:
        for a in actors:
            if not a or not a['ground']: continue
            h=a['size']/2
            i=next((i for i,(l,t,w,k) in enumerate(old) if i in old_ids and abs(t-a['y'])<.01 and a['x']+h>l and a['x']-h<l+w),None)
            if i is not None:
                if i in ACTIVE_IDS: a['y']+=PLATFORMS[i][1]-old[i][1]
                else: a['ground']=False
    if key in PHASE_GRAPHS:
        k=tick%360
        phase=(math.floor(k/45+.5)*45)%360 if key=='zigzag' else max(p for p in (0,60,90,150,180,240,270,330) if p<=k) if key=='frost' else 0
        GRAPH=PHASE_GRAPHS[key][str(phase)]
        cache=(key,phase)
        if cache not in PHASE_HOPS: PHASE_HOPS[cache]=make_hops(GRAPH)
        HOPS=PHASE_HOPS[cache]
    else: GRAPH=MAP_GRAPHS[key]; HOPS=MAP_HOPS[key]
def support(a):
    if not a['ground']:return -1
    x,y,h=a['x'],a['y'],a['size']/2;left=x-h;right=x+h
    for i,(l,t,w,_) in ACTIVE_ITEMS221:
        if abs(t-y)<.01 and right>l and left<l+w:return i
    return -1

def target_support(a):
    k=support(a)
    if k>=0:return k
    x,y,h=a['x'],a['y'],a['size']/2;left=x-h;right=x+h;best=math.inf;result=0
    for i,(l,t,w,_) in ACTIVE_ITEMS221:
        if y-1<=t<best and right>l and left<l+w:best=t;result=i
    return result
# ---------------------------------------------------------------------------
# CPU navigation and decisions
# ---------------------------------------------------------------------------
def clone_control(r):
    a=r['clone']; target=r['a']; ai=r['cloneAI']
    if ghost_visible(target,a): ai['last']=dict(target)
    else:
        target=ai.get('last',dict(a))
        if distance(center(a),center(target))<45:
            target=dict(target,x=clamp(a['x']+(240 if a['x']<550 else -240),45,1055)); ai['last']=target
    if a['stun'] or a['knockTime']: ai['nav']=None; return 0,False
    fr=support(a); goal=target_support(target); nav=ai.get('nav')
    def move(x):
        dx=x-a['x']
        if a.get('character')!='purple' and not mushroom_pass(a) and support(a) in RULES.get(ACTIVE_MAP,{}).get('ice',[]):
            v=a.get('slide',0)
            return 0 if abs(dx)<6 and abs(v)<40 else sign(dx-v*.12)
        return sign(dx) if abs(dx)>max(2.1, 240*speed_multiplier2221(a)*DT/2+.01) else 0
    if nav and nav['phase']=='travel':
        e=nav['edge']
        if (nav['t']>0 and a['ground'] and (nav['left'] or fr!=nav['from'])) or nav['t']>e[6]+18:
            if fr!=e[0]: ai['bad']=(nav['from'],e)
            ai['nav']=nav=None
        else:
            if not a['ground']: nav['left']=True
            k=nav['t']; nav['t']+=1; return (move(e[5]) if not a['ground'] else e[2] if k<e[4] else 0),bool(e[3] and k==0)
    if fr<0 or fr==goal: ai['nav']=None; return move(target['x']),False
    if not nav or nav['from']!=fr or nav['goal']!=goal or nav['edge'][0] not in ACTIVE_IDS:
        options=[e for e in GRAPH[fr] if e[0] in ACTIVE_IDS and HOPS[goal][e[0]]<HOPS[goal][fr]]
        if not options: return move(target['x']),False
        def cost(e):
            l,t,w,h=PLATFORMS[e[0]]
            risk=0
            b=ai.get('avoid')
            if b is not None:
                if abs(a['y']-b['y'])<55 and min(a['x'],e[1])-30<b['x']<max(a['x'],e[1])+30:risk+=4
                risk+=max(0,140-distance((e[5],t),center(b)))/45
            speed=240*speed_multiplier2221(a)
            reach=max(0,abs(e[5]-e[1])-speed*DT*(e[6]+5))/30
            return abs(e[1]-a['x'])/240+e[6]/60+abs(e[5]-(target['x'] if e[0]==goal else clamp(target['x'],l,l+w)))/440+(4 if ai.get('bad')==(fr,e) else 0)+risk+reach+(ai['rng'].uniform(0,.08) if 'rng' in ai else 0)
        nav=ai['nav']=dict(edge=min(options,key=cost),phase='approach',**{'from':fr},goal=goal,t=0,left=False)
    e=nav['edge']; dx=move(e[1])
    if dx: return dx,False
    nav['phase']='travel'; nav['t']=1; return e[2],bool(e[3])

# v20.9: physics-validated launch/landing routes, generated offline; no per-frame graph search.
from pathlib import Path as _RoutePath209
CPU_ROUTES209=json.loads((_RoutePath209(__file__).with_name('cpu_routes209.json')).read_text())
CPU_HOPS209={m:{k:make_hops(g) for k,g in cs.items()} for m,cs in CPU_ROUTES209.items()}

def route_hops209(a,goal,fr):
    hs=CPU_HOPS209[ACTIVE_MAP][a.get('character','blue')]
    return hs[goal][fr] if goal>=0 and fr>=0 else 999

def route_input209(e,n):
    return e[2] if not e[4] or n<=e[4] else 0, bool(e[3] and n in (1,e[5])), bool(e[6] and n<=85)

def route_control209(a,target,ai,task,b,tick):
    """Approach a launch, verify with current energy, then finish the whole traversal."""
    fr=support(a);goal=target_support(target);k=a.get('character','blue')
    graph=CPU_ROUTES209[ACTIVE_MAP][k];hops=CPU_HOPS209[ACTIVE_MAP][k][goal]
    p=ai.get('route209');bad=ai.setdefault('badRoutes209',{})
    for key in list(bad):
        if bad[key]<=tick:del bad[key]
    def key(e,origin):return (origin,e[0],e[1],e[2],e[3],e[4],e[5],e[6])
    def fail(p):
        bad[key(p['e'],p['from'])]=tick+480;ai.pop('route209',None)
        if len(bad)>48:bad.pop(next(iter(bad)))
    if p and p['phase']=='flight':
        e=p['e'];n=p['n']
        if not a['ground']:p['left']=True
        if a['ground'] and (p['left'] or fr!=p['from']):
            if fr!=e[0]:fail(p)
            else:ai.pop('route209',None)
            p=None
        elif n>e[7]+24 or e[0] not in ACTIVE_IDS:
            fail(p);p=None
        else:
            p['n']+=1;return route_input209(e,p['n'])
    if fr<0:return None
    if fr==goal:
        ai.pop('route209',None)
        if abs(a['y']-target['y'])>45 or (task=='escape' and distance(center(a),center(b))<140):return None
        # Stay on the support and stop on reaching the target, including ice braking.
        dx=target['x']-a['x'];v=a.get('slide',0)
        if fr in RULES.get(ACTIVE_MAP,{}).get('ice',[]) and k!='purple':return (0 if abs(dx)<7 and abs(v)<35 else sign(dx-v*.15)),False,False
        return sign(dx) if abs(dx)>4 else 0,False,False
    if p and (p['from']!=fr or p['goal']!=goal or p['task']!=task or tick>p['deadline'] or p['e'][0] not in ACTIVE_IDS):
        if tick>p['deadline']:fail(p)
        else:ai.pop('route209',None)
        p=None
    if not p:
        # First action chosen from a multi-platform route; temporarily banned launches are excluded.
        if tick%3!=a.get('slot',0)%3 or time.monotonic()>=CPU_PLAN_DEADLINE:return None
        options=[e for e in graph[fr] if e[0] in ACTIVE_IDS and hops[e[0]]<999 and key(e,fr) not in bad]
        if not options:return None
        progress=[e for e in options if hops[e[0]]<hops[fr]]
        if progress:options=progress
        def cost(e):
            risk=max(0,135-distance((e[8],PLATFORMS[e[0]][1]-15),center(b)))*2 if a['kind']=='runner' else 0
            return abs(e[1]-a['x'])+e[7]*4+hops[e[0]]*240+e[9]*100+max(0,e[9]+.05-a.get('energy',1))*500+risk+(abs(e[8]-target['x'])*.6 if e[0]==goal else 0)
        e=min(options,key=cost);p=ai['route209']=dict(e=e,phase='approach',**{'from':fr},goal=goal,task=task,deadline=tick+max(120,int(abs(e[1]-a['x'])/2)+90))
        ai.pop('motion',None)
    e=p['e'];dx=e[1]-a['x'];slide=a.get('slide',0)
    # Sprint routes are generated at full energy; charge at safe launch sites instead of repeatedly missing the jump.
    if k=='yellow' and fr not in RULES.get(ACTIVE_MAP,{}).get('ice',[]) and a['ground'] and a.get('energy',1)<.95 and abs(dx)<16 and (a['kind']=='oni' or distance(center(a),center(b))>260):return 0,False,False
    if k in ('cyan','green') and a.get('energy',1)<min(1,e[9]+.07) and distance(center(a),center(target if task=='hunt' else b))>200:return 0,False,False
    ice=fr in RULES.get(ACTIVE_MAP,{}).get('ice',[]) and k!='purple'
    if abs(dx)>(9 if ice else 3):
        if a['kind']=='runner' and crosses_oni2223(a,e[1],a['y'],b):
            fail(p);return None
        return sign(dx-slide*.12 if ice else dx),False,False
    # Current position, class level, energy and velocity may differ from the offline route.
    # A single bounded check prevents committing an invalid launch.
    if time.monotonic()>=CPU_PLAN_DEADLINE:return 0,False,False
    global BOT_STEPS221,BOT_SEARCHES221,BOT_DEFER221
    c=dict(a);left=False;land=-1;predict=prediction_physics221(c);BOT_SEARCHES221+=1
    for n in range(1,min(165,e[7]+24)+1):
        if n%4==1 and not prediction_budget221():
            BOT_DEFER221+=1
            return 0,False,False # no invalid-route penalty on a time-budget interruption
        predict(c,*route_input209(e,n));BOT_STEPS221+=1
        if not c['ground']:left=True
        if c['ground'] and (left or support(c)!=fr):land=support(c);break
    if land!=e[0]:
        fail(p);return None
    p.update(phase='flight',n=1,left=False);return route_input209(e,1)

CPU_PLAN_DEADLINE=float('inf')
CPU_BUDGET221=.002

def prediction_budget221():
    return time.monotonic()<CPU_PLAN_DEADLINE

def cpu_motion205(a,target,ai,task,b,others,tick):
    """Short horizon search using actual character physics, not old jump timing tables."""
    k=a.get('character','blue');fr=support(a);goal=target_support(target);key=(task,target.get('slot',goal))
    plan=ai.get('motion'); changed=ai.get('task')!=key
    ai['task']=key
    # Same-floor rescue/collection needs no speculative search; respond immediately.
    if task in ('rescue','crystal') and fr>=0 and fr==goal and abs(target['y']-a['y'])<35:
        ai.pop('route209',None);ai.pop('motion',None)
        if overlap(box(a),box(target)) and task=='rescue':return 0,False,False
        return sign(target['x']-a['x']) if abs(target['x']-a['x'])>5 else 0,False,False
    # Preserve the fallback failure record if switching to a direct/route action.
    if plan and tick>=plan['until'] and not changed and 'origin208' in plan and not plan.get('recorded209'):
        ox,oy,tx,ty=plan['origin208'];before=abs(ox-tx)+1.35*abs(oy-ty);after=abs(a['x']-tx)+1.35*abs(a['y']-ty)
        if before>45 and (distance((ox,oy),(a['x'],a['y']))<22 or after>before-8):
            fs=ai.setdefault('failed208',[]);fs.append((ox,oy,plan['move'],plan.get('jump208',False),plan['hold'],tick+240));del fs[:-16]
        plan['recorded209']=True
    urgent=task=='escape' and distance(center(a),center(b))<155
    flight=ai.get('route209',{}).get('phase')=='flight'
    if urgent and not flight and tick%3==a.get('slot',0)%3 and prediction_budget221():
        ai.pop('route209',None)
        if plan and tick>=ai.get('urgentUntil2222',0):
            plan=None;ai.pop('motion',None);ai['urgentUntil2222']=tick+9
    route=None if urgent and not flight else route_control209(a,target,ai,task,b,tick)
    if route is not None:return route
    if plan and not changed and tick<plan['until']:
        return plan['move'],False,plan['hold']
    # Spread expensive decisions among bots; immediate charge/rescue stops remain outside this planner.
    if tick%3 != a.get('slot',0)%3 or time.monotonic()>=CPU_PLAN_DEADLINE:
        return (plan['move'],False,plan['hold']) if plan else (0,False,False)
    failures=ai.setdefault('failed208',[])
    failures[:]=[f for f in failures if tick<f[5]][-16:]
    if plan and 'origin208' in plan and not changed and not plan.get('recorded209'):
        ox,oy,tx,ty=plan['origin208']
        before=abs(ox-tx)+1.35*abs(oy-ty);after=abs(a['x']-tx)+1.35*abs(a['y']-ty)
        if before>45 and (distance((ox,oy),(a['x'],a['y']))<22 or after>before-8):
            failures.append((ox,oy,plan['move'],plan.get('jump208',False),plan['hold'],tick+240))
    history=ai.setdefault('visits',[]);history.append((a['x'],a['y']));del history[:-9]
    # If blocked for over a second, commit to a detour rather than oscillating.
    stuck=len(history)>=7 and max(distance((a['x'],a['y']),q) for q in history[-7:])<32 and distance(center(a),center(target))>75
    detour=ai.get('detour')
    if detour and (tick>=detour[1] or abs(a['x']-detour[0])<12):ai.pop('detour',None);detour=None
    if stuck and not detour:
        options=[clamp(a['x']-135,35,1065),clamp(a['x']+135,35,1065)]
        def detour_score(x):
            return abs(x-a['x'])-sum(max(0,70-abs(x-h[0])) for h in history)+(min(200,abs(x-b['x'])) if a['kind']=='runner' else 0)
        x=max(options,key=detour_score);detour=ai['detour']=(x,tick+42);history.clear()
    if detour:target=dict(x=detour[0],y=a['y'],size=30,ground=a['ground']);goal=target_support(target)
    # Solid ceilings cannot be traversed from below. Approach an exposed edge first.
    if not detour and target['y']<a['y']-55:
        overhead=[(l,t,w,h) for i,(l,t,w,h) in enumerate(PLATFORMS) if i in ACTIVE_IDS and i not in RULES.get(ACTIVE_MAP,{}).get('oneWay',[]) and target['y']-1<=t<a['y']-a['size']+8 and l-16<a['x']<l+w+16]
        if overhead:
            l,t,w,h=max(overhead,key=lambda p:p[1]);edges=[x for x in (l-19,l+w+19) if 35<=x<=1065]
            if edges:
                def edge_cost(x):
                    d=sign(x-a['x'])
                    return abs(x-a['x'])+(max(0,145-abs(x-b['x'])) if a['kind']=='runner' else 0)+sum(85 for fx,fy,fd,fj,fh,until in failures if fd==d and abs(fx-a['x'])<60 and abs(fy-a['y'])<65)
                x=min(edges,key=edge_cost);target=dict(x=x,y=a['y'],size=30,ground=a['ground']);goal=target_support(target)
                if a['ground'] and abs(x-a['x'])>5:
                    d=sign(x-a['x']);ai['motion']=dict(move=d,hold=False,until=tick+min(24,max(3,math.ceil(abs(x-a['x'])/4))),jump208=False,origin208=(a['x'],a['y'],x,a['y']))
                    return d,False,False
    delta=target['x']-a['x'];desired=sign(delta) or (1 if a['x']<550 else -1)
    # Keep a safe grounded bot still when it reaches the rescue/collection contact point.
    if task=='rescue' and overlap(box(a),box(target)):return 0,False,False
    if fr==goal and abs(delta)<5 and abs(a['y']-target['y'])<35 and task in ('rescue','crystal'):return 0,False,False
    directions=(desired,-desired,0)
    actions=[]
    for d in directions:
        actions.append((d,False,False))
        if k in ('cyan','green') and a.get('energy',1)>.08:actions.append((d,k=='green' and a['ground'],True))
        if k!='cyan' and (a['ground'] or k=='orange' and a.get('extraJump')):actions.append((d,True,False))
    def score(c):
        ct=target_support(c)
        direct=abs(c['x']-target['x'])+1.35*abs(c['y']-target['y'])
        hops=HOPS[goal][ct] if 0<=ct<len(PLATFORMS) and 0<=goal<len(PLATFORMS) else 999
        v=direct+min(8,hops)*32
        if task=='escape':
            gap=distance(center(c),center(b));v-=min(360,gap)*.85
            v+=max(0,150-gap)*6+max(0,85-min(c['x']-35,1065-c['x']))*1.2
            if urgent:v-=direct*.65
            v+=sum(max(0,90-distance(center(c),center(q)))*.5 for q in others)
        elif task in ('rescue','crystal'):
            v+=max(0,155-distance(center(c),center(b)))*4
        # Repeated visits reveal blocked routes. Penalize stale endpoints, not passing through.
        if direct>45:
            v+=sum(max(0,26-distance((c['x'],c['y']),h))*1.1 for h in ai['visits'][:-1])
        if k in ('cyan','green','yellow'):v+=(1-c.get('energy',1))*28
        return v
    global BOT_STEPS221,BOT_SEARCHES221,BOT_DEFER221
    best=None;BOT_SEARCHES221+=1;predict=prediction_physics221(a)
    for d,j,h in actions:
        if not prediction_budget221():BOT_DEFER221+=1;break
        c=dict(a);val=math.inf;risk=0;complete=True
        for n in range(24):
            if n%4==0 and not prediction_budget221():complete=False;BOT_DEFER221+=1;break
            # On a same-height target, stop rather than overshoot it.
            md=d
            if task!='escape' and d==sign(delta) and abs(c['y']-target['y'])<32 and d*(target['x']-c['x'])<3:md=0
            predict(c,md,j and n==0,h);BOT_STEPS221+=1
            if a['kind']=='runner' and n%4 in (0,3):
                bx=clamp(b['x']+ai.get('oniVx2222',0)*DT*(n+1),35,1065)
                by=clamp(b['y']+ai.get('oniVy2222',0)*DT*(n+1),120,680)
                gap=min(distance(center(c),center(b)),math.hypot(c['x']-bx,c['y']-by))
                risk=max(risk,max(0,100-gap)*5)
            if n in (11,23):
                v=score(c)+risk+(23-n)*.5
                if task=='rescue' and not detour and overlap(box(c),box(target)):v-=100
                if task=='hunt' and not detour and overlap(box(c),box(target)):v-=180
                val=min(val,v)
        if not complete:break
        val+=min(360,sum(125 for fx,fy,fd,fj,fh,until in failures if fd==d and fj==j and fh==h and abs(fx-a['x'])<65 and abs(fy-a['y'])<70))
        if best is None or val<best[0]:best=(val,d,j,h)
    if best is None:return (plan['move'],False,plan['hold']) if plan else (0,False,False)
    _,d,j,h=best
    # A route that advances nothing should be replanned rather than repeat a stale jump.
    ai['motion']=dict(move=d,hold=h,until=tick+(min(10,(30,24,21,18)[ai.get('difficulty',1)]) if urgent else (30,24,21,18)[ai.get('difficulty',1)]),jump208=j,origin208=(a['x'],a['y'],target['x'],target['y']))
    return d,j,h

def crosses_oni2223(a,x,y,b):
    return abs(a['y']-b['y'])<55 and abs(y-b['y'])<55 and min(a['x'],x)-30<=b['x']<=max(a['x'],x)+30 and abs(a['x']-b['x'])>5 and (x-a['x'])*(b['x']-a['x'])>0

def bot_control(r,slot):
    a=r['actors'][slot];ai=r['botAI'][slot];level=r.get('bot_difficulties',{}).get(slot,r['difficulty']);tick=r['ticks'];b=r['b'];k=a.get('character','blue')
    ai['difficulty']=level
    if a['stun'] or a['knockTime']:ai.pop('motion',None);ai.pop('route209',None);return 0,False,False
    fr=support(a);threat=distance(center(a),center(b));target=None;task='escape'
    others=[q for q in alive(r) if q is not a]
    if a['kind']=='oni':
        if others:target=min(others,key=lambda q:distance(center(a),center(q))+min(8,route_hops209(a,target_support(q),target_support(a)))*105)
        task='hunt'
        if k=='purple' and target is not None:
            nearby=[c for c in r.get('crystals',[]) if c['support'] in ACTIVE_IDS and c['support']==fr and abs(c['x']-a['x'])<min(150, distance(center(a),center(target))*.8+35)]
            if nearby:
                c=min(nearby,key=lambda c:abs(c['x']-a['x']));target=dict(x=c['x'],y=PLATFORMS[c['support']][1],size=30,ground=True,ghost=0);task='crystal'
    else:
        prev=ai.get('oniSample2222')
        if prev and tick>prev[2] and b.get('tele',0)==prev[3]:
            elapsed=(tick-prev[2])*DT
            ai['oniVx2222']=.65*ai.get('oniVx2222',0)+.35*clamp((b['x']-prev[0])/elapsed,-500,500)
            ai['oniVy2222']=.65*ai.get('oniVy2222',0)+.35*clamp((b['y']-prev[1])/elapsed,-650,650)
        else:ai['oniVx2222']=ai['oniVy2222']=0
        ai['oniSample2222']=(b['x'],b['y'],tick,b.get('tele',0))
        captives=[q for q in r['actors'].values() if q.get('caught') and not q.get('eliminated') and q.get('rescues',0)<1 and q['slot'] not in r.get('departed',set())]
        if captives and threat>190:
            eligible=[q for q in captives if distance(center(q),center(b))>max(155,distance(center(q),center(a))*.80+65) and not crosses_oni2223(a,q['x'],q['y'],b)]
            if eligible:
                q=min(eligible,key=lambda q:distance(center(q),center(a)));target=q;task='rescue'
                if overlap(box(a),box(q)):ai.pop('motion',None);ai['task']=('rescue',q['slot']);return 0,False,False
        if target is None and r.get('crystalBank',0)<BALANCE['crystalCapacity'] and threat>(180 if k=='purple' else 205) and r.get('crystals'):
            blocked=ai.setdefault('crystalAvoid208',{});
            for key in list(blocked):
                if tick>=blocked[key]:del blocked[key]
            candidates=[c for c in r['crystals'] if (c['support'],round(c['x'])) not in blocked and c['support'] in ACTIVE_IDS and distance((c['x'],c['y']),center(b))>max(150,distance((c['x'],c['y']),center(a))*.85+70) and not crosses_oni2223(a,c['x'],PLATFORMS[c['support']][1],b)]
            if candidates:
                c=min(candidates,key=lambda c:distance((c['x'],c['y']),center(a))+min(8,route_hops209(a,c['support'],target_support(a)))*120+sum(max(0,65-distance((c['x'],c['y']),center(q))) for q in others)-(160 if ai.get('crystalAttempt208',((None,None),))[0]==(c['support'],round(c['x'])) else 0))
                key=(c['support'],round(c['x']));dist_now=distance((c['x'],c['y']),center(a));attempt=ai.get('crystalAttempt208')
                if not attempt or attempt[0]!=key or dist_now<attempt[2]-45:
                    ai['crystalAttempt208']=(key,tick,dist_now)
                elif tick-attempt[1]>=360:
                    blocked[key]=tick+300;ai.pop('crystalAttempt208',None);ai.pop('motion',None);c=None
                if c is not None:target=dict(x=c['x'],y=PLATFORMS[c['support']][1],size=30,ground=True,ghost=0);task='crystal' 
    # Hysteresis: finish charging instead of restarting movement as soon as a threshold is crossed.
    safe_gap=distance(center(a),center(target)) if task=='hunt' and target else threat
    safe=(safe_gap>310 if a['kind']=='oni' else safe_gap>300) and task not in ('rescue',)
    if k in ('cyan','green','yellow') and safe and a['ground'] and (a.get('energy',1)<(.48 if k!='yellow' else .62) or ai.get('charging')) and a.get('energy',1)<.96:
        ai['charging']=True;ai.pop('motion',None);ai.pop('route209',None);ai['task']=('charge',fr);return 0,False,False
    ai['charging']=False
    if target is None and a['kind']=='runner':
        goal=ai.get('escape');prev=ai.get('escapePos')
        stuck=prev is not None and tick>=ai.get('escapeCheck',0) and distance(prev,(a['x'],a['y']))<22
        if tick>=ai.get('escapeCheck',0):ai['escapePos']=(a['x'],a['y']);ai['escapeCheck']=tick+45
        if goal is None or goal[0] not in ACTIVE_IDS or (tick>=ai.get('until',0) and (not ai.get('route209') or ai['route209']['phase']!='flight')) or (stuck and not ai.get('route209')) or (fr==goal[0] and abs(a['x']-goal[1])<25):
            origin=fr if fr>=0 else target_support(a);candidates=[];enemy_origin=target_support(b)
            graph=CPU_ROUTES209[ACTIVE_MAP][k];bh=CPU_HOPS209[ACTIVE_MAP][b.get('character','blue')]
            av=max(120,240*speed_multiplier2221(a));bv=max(120,240*speed_multiplier2221(b))
            for i in ACTIVE_IDS:
                if route_hops209(a,i,origin)>=999 and HOPS[i][origin]>=999:continue
                l,y,w,h=PLATFORMS[i]
                ah=min(HOPS[i][origin],route_hops209(a,i,origin));eh=min(HOPS[i][enemy_origin],bh[i][enemy_origin])
                exits=len({e[0] for e in graph[i] if e[0] in ACTIVE_IDS})
                for x in (l+min(40,w/2),l+w/2,l+w-min(40,w/2)):
                    x=clamp(x,35,1065);gap=abs(x-b['x'])+1.15*abs(y-b['y'])
                    advantage=clamp(abs(x-b['x'])/bv+min(8,eh)*.55-abs(x-a['x'])/av-min(8,ah)*.65,-3,3)
                    cost=ah*[125,95,75,55][level]+abs(x-a['x'])*.16
                    if i==origin and fr==support(b) and min(a['x'],x)<b['x']<max(a['x'],x):cost+=280
                    if i!=origin and threat<260 and y<a['y']:cost-=35
                    crowd=sum(max(0,155-distance((x,y-15),center(q)))*1.7 for q in others)
                    repeat=110 if stuck and goal and i==goal[0] and abs(x-goal[1])<80 else 0
                    edge=max(0,115-min(x-35,1065-x))*1.6
                    candidates.append((min(gap,510)-cost-crowd-repeat-edge+advantage*90+min(3,exits)*20,i,x))
            if candidates:
                _,i,x=max(candidates);goal=(i,x);ai['escape']=goal;ai['until']=tick+([100,85,65,55][level] if threat<300 else 120)
        if goal and goal[0] in ACTIVE_IDS:target=dict(x=goal[1],y=PLATFORMS[goal[0]][1],size=30,ground=True,ghost=0)
    if target is None:return 0,False,False
    return cpu_motion205(a,target,ai,task,b,others,tick)

# ---------------------------------------------------------------------------
# Abilities and effect processing
# ---------------------------------------------------------------------------
def event(r,name): r['events'].append(name)
def fx(r,x,y,radius,color): r['fx'].append(dict(x=x,y=y,r=radius,t=.5,color=color))
def cancel_anchor(r,b):
    b['anchorPull']=0; b['anchorShow']=0; r['anchorTarget']=None
def reflect_anchor(r,a,b):
    cancel_anchor(r,b); a['shield']=0; a['tagGrace']=BALANCE['shieldGrace']
    b['knock']=(sign(b['x']-a['x']) or -(b.get('face') or 1))*BALANCE['shieldKnock']; b['knockTime']=BALANCE['shieldKnockTime']; b['vy']=-BALANCE['shieldLift']; b['ground']=False
    fx(r,*center(a),65,BLUE); r['fx'][-1]['ringOnly']=True; event(r,'shieldHit')
def check_anchor(r,b):
    if not b.get('anchorPull'): r['anchorTarget']=None; return
    a=r['actors'].get(r.get('anchorTarget'))
    if a and (a.get('caught') or a['size']<30): cancel_anchor(r,b); return
    if a and a.get('shield'): reflect_anchor(r,a,b)
def point_rect_dist(x,y,p):
    l,t,rr,bb=p; return math.hypot(x-clamp(x,l,rr),y-clamp(y,t,bb))
def impact_objects(r,a,b):
    x,y=center(a)
    for p in list(r['blockades']):
        if point_rect_dist(x,y,(p['l'],p['t'],p['r'],p['b']))<=BALANCE['impactRange']:
            r['blockades'].remove(p); r['fx'].append(dict(kind='wallBreak',x=(p['l']+p['r'])/2,y=clamp(y,p['t'],p['b']),top=p['t'],bottom=p['b'],width=p['w'],dir=sign((p['l']+p['r'])/2-x) or 1,t=.85)); event(r,'wallBreak')
    r['mines']=[m for m in r['mines'] if point_rect_dist(x,y,m['rect'])>BALANCE['impactRange']]
    if b.get('anchorShow',0)>0:
        bx,by=center(b); dx=b['anchorX']-bx; dy=b['anchorY']-by; k=clamp(((x-bx)*dx+(y-by)*dy)/(dx*dx+dy*dy or 1),0,1)
        if math.hypot(x-bx-k*dx,y-by-k*dy)<=BALANCE['impactRange']: cancel_anchor(r,b)
    m=r.get('mushroom')
    if m and math.hypot(m['x']-x,m['y']-12-y)<=BALANCE['impactRange']: m.update(vx=(sign(m['x']-x) or 1)*360,vy=-300,support=-1)
def new_ability(r,n,a,b):
    q=a if n in ('DashThrough','DoubleJump','GuardianShield') else b
    if n=='DashThrough': q['dash']=BALANCE['dashDistance']/BALANCE['dashSpeed']; q['dashDir']=q.get('face') or 1; q['knock']=q['knockTime']=q['slide']=0
    elif n=='DoubleJump': q['airJump']=BALANCE['airJumps']
    elif n=='GuardianShield': q['shield']=BALANCE['shieldTime']; q['shieldSlow']=0; check_anchor(r,b)
    elif n=='Anchor':
        d=q.get('face') or 1; y=q['y']-q['size']/2; h=q['size']/2; start=q['x']; hit=BALANCE['anchorRange']+1; end=start+d*BALANCE['anchorRange']; chosen=None; r['anchorTarget']=None
        boundary=1080 if d>0 else 20; edge=(boundary-start)*d
        if edge<=BALANCE['anchorRange']: hit=edge; end=boundary-d*h
        for l,t,w,k in [*solid_walls(q),*(wall_key(p) for p in BARRICADES)]:
            if not t<y<t+k: continue
            edge=l if d>0 else l+w; gap=(edge-start)*d
            if 0<=gap<hit and gap<=BALANCE['anchorRange']: hit=gap; end=edge-d*h
        for target in alive(r):
            if target['size']<30 or not ghost_visible(target,q): continue
            l,t,rr,bb=box(target)
            if not t<=y<=bb: continue
            gap=((l if d>0 else rr)-start)*d
            if 0<=gap<hit and gap<=BALANCE['anchorRange']: hit=gap; end=target['x']; chosen=target
        q['anchorX']=start+d*min(hit,BALANCE['anchorRange']); q['anchorY']=y; q['anchorEnd']=clamp(end,20+h,1080-h)
        q['anchorPull']=int(hit<=BALANCE['anchorRange'] and abs(q['anchorEnd']-q['x'])>1e-6)
        q['anchorShow']=abs(q['anchorEnd']-q['x'])/BALANCE['anchorSpeed']+.15 if q['anchorPull'] else .22
        if q['anchorPull']: q['slide']=q['knock']=q['knockTime']=0; r['anchorTarget']=chosen.get('slot') if chosen else None
        if chosen and chosen.get('shield'): reflect_anchor(r,chosen,q)
    elif n=='Blockade':
        for d in (q.get('face') or 1,-(q.get('face') or 1)):
            x=q['x']+d*(q['size']/2+24); t=max(90,q['y']-BALANCE['wallHeight']); wall=dict(l=x-9,r=x+9,t=t,b=q['y'],w=18,h=q['y']-t,time=BALANCE['wallLife'])
            if wall['l']<20 or wall['r']>1080 or wall['h']<20: continue
            if any(overlap(box(v),(wall['l'],wall['t'],wall['r'],wall['b'])) for v in [*alive(r),b,r.get('clone')] if v): continue
            r['blockades'].append(wall); break
    elif n=='OniMushroom':
        options=[]
        for i in sorted(ACTIVE_IDS):
            if i in RULES.get(ACTIVE_MAP,{}).get('blink',{}): continue
            l,t,w,h=PLATFORMS[i]
            if w<40: continue
            for f in (.25,.5,.75):
                x=l+w*f; rect=(x-12,t-24,x+12,t)
                if any(overlap(rect,(ll,tt,ll+ww,tt+hh)) for ll,tt,ww,hh in solid_walls({})): continue
                if any(math.hypot(v['x']-x,v['y']-t)<65 for v in [*alive(r),b]): continue
                options.append(dict(x=x,y=t,support=i,time=BALANCE['mushroomLife']))
        if options: r['mushroom']=secrets.choice(options)
    else: return False
    return True

def shield_contact(r,a,b):
    if not a.get('shield') or not can_tag(a,b): return False
    d=sign(a['x']-b['x']) or 1
    if b['kind']=='oni': cancel_anchor(r,b)
    a['shield']=0; a['tagGrace']=BALANCE['shieldGrace']
    for q,dir in ((a,d),(b,-d)):
        q['knock']=dir*BALANCE['shieldKnock']; q['knockTime']=BALANCE['shieldKnockTime']; q['vy']=-BALANCE['shieldLift']; q['ground']=False
    fx(r,*center(a),65,BLUE); r['fx'][-1]['ringOnly']=True; event(r,'shieldHit'); return True

def new_effects(r):
    for p in r['blockades']: p['time']-=DT
    r['blockades'][:]=[p for p in r['blockades'] if p['time']>1e-8]
    m=r.get('mushroom')
    if not m: return
    m['time']-=DT
    if m['support'] in ACTIVE_IDS: m['y']=PLATFORMS[m['support']][1]
    else:
        old=m['y']; ox=m['x']; m['vx']=m.get('vx',0)*math.exp(-2*DT); m['x']=clamp(m['x']+m['vx']*DT,32,1068)
        for l,t,w,h in solid_walls({}):
            if m['y']-24<t+h and m['y']>t:
                if ox+12<=l and m['x']+12>l: m['x']=l-12; m['vx']=0
                elif ox-12>=l+w and m['x']-12<l+w: m['x']=l+w+12; m['vx']=0
        m['vy']=m.get('vy',0)+1350*DT; m['y']+=m['vy']*DT
        if m['vy']<0:
            for l,t,w,h in sorted([*BOTTOMS,*barricade_rects({})],key=lambda p:p[1]+p[3],reverse=True):
                if m['x']+12>l and m['x']-12<l+w and m['y']-24<=t+h<=old-24: m['y']=t+h+24; m['vy']=0; break
        else:
            for l,t,w,h in sorted([*TOPS,*barricade_rects({})],key=lambda p:p[1]):
                if m['x']+12>l and m['x']-12<l+w and old<=t<=m['y']:
                    m.update(y=t,vy=0,vx=0,support=next((i for i in ACTIVE_IDS if tuple(PLATFORMS[i])==(l,t,w,h)),-1)); break
        m['y']=clamp(m['y'],114,680)
    hit=next((a for a in [*alive(r),r['b']] if overlap(box(a),(m['x']-12,m['y']-24,m['x']+12,m['y']))),None)
    if m['time']<=1e-8: r['mushroom']=None
    elif hit:
        if hit['kind']=='oni': hit['mushBuff']=BALANCE['mushroomTime']; hit['slide']=0
        else: hit['hallucination']=BALANCE['mushroomTime']
        r['mushroom']=None; event(r,'mushroomHit')

def explode_mine(r,m,runners):
    l,t,rr,bb=m['rect']; x=(l+rr)/2; y=(t+bb)/2
    for q in runners:
        if point_rect_dist(x,y,box(q))<=MINE_RADIUS:
            q['slow']=max(q.get('slow',0),BALANCE['mineSlowTime']); q['dash']=0
    r['fx'].append(dict(kind='mineBlast',x=x,y=y,r=MINE_RADIUS,t=.5,color=RED,ringOnly=True))

def activate_base(r,i):
    a,b=r['a'],r['b']; n=r['names'][i]
    if n=='Recall' and r['recall']:
        finish_recall(r,True); return True
    if r['cd'][i]>1e-8: return False
    if n=='Mine':
        if len(r['mines'])==3:
            for m in r['mines']: explode_mine(r,m,alive(r))
            r['mines']=[]; r['mineCDMax']=MINE_RESET_CD; r['cd'][i]=MINE_RESET_CD; event(r,'mineDetonate'); return True
        rect=(b['x']-18,b['y']-10,b['x']+18,b['y'])
        if not b['ground'] or any(overlap(rect,m['rect']) for m in r['mines']): return False
        r['mines'].append(dict(rect=rect,t=0,support=support(b)))
        r['mineCDMax']=MINE_ARM_CD if len(r['mines'])==3 else MINE_PLACE_CD; r['cd'][i]=r['mineCDMax']; event(r,n); return True
    r['cd'][i]=ability_cd(n,i); event(r,n)
    if new_ability(r,n,a,b): return True
    if n=='Ghost': a['ghost']=BALANCE['ghostTime']
    elif n=='Shrink': a['size']=BALANCE['shrinkSize']; a['resize']=BALANCE['shrinkTime']; check_anchor(r,b)
    elif n=='Snowball':
        for d in (-1,1):
            r['entitySeq']=r.get('entitySeq',0)+1
            r['shots'].append(dict(id=r['entitySeq'],x=a['x'],y=a['y']-a['size']/2,d=d,t=BALANCE['snowTime']))
    elif n=='Swap':
        cancel_anchor(r,b); a['wrapPass']=b['wrapPass']=None
        for k in ('x','y','vy'): a[k],b[k]=b[k],a[k]
        for q in (a,b): q['knock']=q['knockTime']=q['slide']=0; safe(q); q['tele']+=1
        r['cloneAI']['nav']=None
    elif n=='Wrap': a['wrap']=BALANCE['wrapTime']
    elif n=='Impact':
        impact_objects(r,a,b)
        for q in (b,r['clone']):
            if q and distance(center(a),center(q))<=BALANCE['impactRange']:
                q['knock']=(sign(q['x']-a['x']) or (1 if q['x']<550 else -1))*BALANCE['impactKnock']; q['knockTime']=BALANCE['impactKnockTime']; q['stun']=max(q['stun'],BALANCE['impactStun']); q['vy']=-BALANCE['impactLift']; q['ground']=False
        fx(r,*center(a),BALANCE['impactRange'],BLUE); r['cloneAI']['nav']=None
    elif n=='Speed': b['boost']=BALANCE['speedTime']
    elif n=='Recall': r['recall']=dict(x=b['x'],y=b['y'],t=BALANCE['recallTime']); r['cd'][i]=0
    elif n=='Giant': b['size']=BALANCE['giantSize']; b['resize']=BALANCE['giantTime']; safe(b); b['tele']+=1
    elif n=='Clone': r['entitySeq']=r.get('entitySeq',0)+1; r['clone']=player(b['x'],'clone'); r['clone']['id']=r['entitySeq']; r['clone']['y']=b['y']; safe(r['clone']); r['cloneTime']=BALANCE['cloneTime']; r['cloneAI']={}
    elif n=='Blast': r['blast']=dict(x=b['x'],y=b['y']-b['size']/2,t=BALANCE['blastDelay']); b['stun']=BALANCE['blastDelay']
    return True

def alive(r): return [a for a in r['actors'].values() if a['kind']=='runner' and not a.get('caught')]
def activate(r,slot,i):
    a=r['actors'][slot]; base=0 if a['kind']=='runner' else 2
    if r.get('skill_mode')=='none' or r.get('skill_mode')=='normal' and i%2:return False
    if a.get('caught') or i not in (base,base+1): return False
    r['a']=a if base==0 else alive(r)[0]
    r['names']=r['ability_names'][slot]; r['cd']=r['cooldowns'][slot]
    ok=activate_base(r,i)
    if ok:r['cd'][i]*=r.get('cd_scale',1)
    if ok and slot in r.get('stats',{}): r['stats'][slot]['ult' if i%2 else 'skill']+=1
    return ok
def snow_wall_hit(r,s,old,nearest):
    wall=None; dist=nearest
    for p in r['blockades']:
        if not p['t']-3<=s['y']<=p['b']+3 or max(old,s['x'])+3<p['l'] or min(old,s['x'])-3>p['r']: continue
        entry=max(0,p['l']-old-3 if s['d']>0 else old-p['r']-3)
        if entry<=dist: wall=p; dist=entry
    if wall is None: return False
    r['blockades'].remove(wall)
    r['fx'].append(dict(kind='wallBreak',x=(wall['l']+wall['r'])/2,y=s['y'],top=wall['t'],bottom=wall['b'],width=wall['w'],dir=s['d'],t=.85))
    event(r,'wallBreak'); return True

def finish_recall(r,go):
    v=r['recall']
    if not v: return
    r['recall']=None; b=r['b']
    if go:
        cancel_anchor(r,b); b['wrapPass']=None; b['x']=v['x']; b['y']=v['y']; b['vy']=b['knock']=b['knockTime']=b['slide']=0; safe(b); b['tele']+=1; r.get('botAI',{}).get(r['oni_slot'],{}).pop('nav',None); event(r,'return')
    r['cooldowns'][r['oni_slot']][2]=ability_cd('Recall',2)

# v20.5: team crystal bank, single-life revival and cumulative rescue.
def spawn_crystals204(r):
    crystals=r.setdefault('crystals',[])
    rule=RULES.get(ACTIVE_MAP,{})
    ids=[i for i in ACTIVE_IDS if i not in rule.get('moving',{}) and i not in rule.get('blink',{}) and PLATFORMS[i][2]>=45]
    for _ in range(80):
        if len(crystals)>=BALANCE['crystalMax'] or not ids:break
        i=random.choice(ids);l,t,w,h=PLATFORMS[i]
        x=random.uniform(max(35,l+18),min(1065,l+w-18));y=t-19
        if any(distance((x,y),center(a))<65 for a in r['actors'].values() if not a.get('caught')):continue
        if any(distance((x,y),(c['x'],c['y']))<65 for c in crystals):continue
        if embedded_in_stage(dict(player(x,'runner'),x=x,y=t,size=30)):continue
        crystals.append(dict(x=round(x,1),y=round(y,1),support=i))

def revival_ground2221(r,a):
    y=MAPS[ACTIVE_MAP][0][1];h=a['size']/2;lo=20+h;hi=1080-h
    occupied=[box(q) for q in r['actors'].values() if q is not a and not q.get('caught')]
    walls=[(l,t,l+w,t+height) for l,t,w,height in solid_walls(a)]
    blocks=[(l-h,rr+h) for l,t,rr,bb in occupied+walls if y-a['size']<bb and y>t]
    candidates={lo,hi}
    for l,rr in blocks:candidates.update((clamp(l,lo,hi),clamp(rr,lo,hi)))
    valid=[x for x in candidates if not any(l+1e-8<x<rr-1e-8 for l,rr in blocks)]
    if not valid:return None
    oni=r['b'];x=max(valid,key=lambda x:((x-oni['x'])**2+(y-h-(oni['y']-oni['size']/2))**2,-x))
    return x,y

def restore204(r,a,helper=None,revival=False):
    if revival:
        pos=revival_ground2221(r,a)
        if pos is None:return False
    a.update(caught=False,eliminated=False,rescues=1,rescueProgress=0.,restraintTime225=None,restraintRunning225=False,tagGrace=2.,vy=0.,energy=1.,extraJump=max_air(a))
    a['tele']+=1
    if revival:
        a.update(x=pos[0],y=pos[1],ground=True,slide=0.,knock=0.,knockTime=0.,prideBoostTime=0.)
    r['stats'][a['slot']]['caughtAt']=None
    if helper is not None and helper is not a:
        v=r['stats'][helper['slot']];v['rescues']=v.get('rescues',0)+1
    r['inputs'][a['slot']].update(move=0,jump=False,hold=False,skill=False,ult=False)
    event(r,'return');fx(r,*center(a),48,'#66d8a0')
    return True

def crystals204(r):
    # Pride Oni can collect even when the runner bank is full.
    b=r['b']
    if b.get('character')=='purple' and not b.get('caught') and b['slot'] not in r.get('departed',set()) and not embedded_in_stage(b):
        for c in r.get('crystals',[])[:]:
            if point_rect_dist(c['x'],c['y'],box(b))<11:
                r['crystals'].remove(c);b['prideCount224']=b.get('prideCount224',0)+1;event(r,'crystal');fx(r,c['x'],c['y'],24,'#c995ff')
                for q in r['actors'].values():
                    if q['kind']=='runner':q['prideEnemyTime']=2.;q['prideSlow224']=grow(b,.8,.6)
    crystals=r.setdefault('crystals',[]);r.setdefault('crystalBank',0)
    if r['crystalBank']<BALANCE['crystalCapacity']:
        for c in crystals[:]:
            if r['crystalBank']>=BALANCE['crystalCapacity']:break
            q=next((a for a in alive(r) if a['slot'] not in r.get('departed',set()) and not embedded_in_stage(a) and point_rect_dist(c['x'],c['y'],box(a))<11),None)
            if q is not None:
                crystals.remove(c);r['crystalBank']+=1;event(r,'crystal');fx(r,c['x'],c['y'],24,'#8cecff')
                if q.get('character')=='purple':q['prideBoostTime']=grow(q,4.,5.);q['prideCount224']=q.get('prideCount224',0)+1
    stack=r.setdefault('eliminatedOrder',[])
    while stack and (not r['actors'][stack[-1]].get('eliminated') or stack[-1] in r.get('departed',set())):stack.pop()
    while r['crystalBank']>=BALANCE['crystalReviveCost'] and stack and alive(r):
        slot=stack[-1]
        if not restore204(r,r['actors'][slot],revival=True):break
        stack.pop();r['crystalBank']-=BALANCE['crystalReviveCost']
        while stack and (not r['actors'][stack[-1]].get('eliminated') or stack[-1] in r.get('departed',set())):stack.pop()
    if r['ticks']%60==0:spawn_crystals204(r)

# Experimental projectile-only capture. All times are simulation ticks.
def shot_entry227(x,nx,y,rect,radius=SHOT_RADIUS):
    l,t,rr,bb=rect
    # Horizontal swept circle vs rectangle: rounded corners, not a square hitbox.
    dy=max(t-y,0.,y-bb)
    if dy>radius:return float('inf')
    reach=math.sqrt(max(0.,radius*radius-dy*dy))
    left,right=l-reach,rr+reach
    if max(x,nx)<left or min(x,nx)>right:return float('inf')
    return max(0.,left-x if nx>=x else x-right)

def shot_wall227(x,nx,y):
    return min((shot_entry227(x,nx,y,(l,t,l+w,t+h)) for i,(l,t,w,h) in enumerate(PLATFORMS) if i in ACTIVE_IDS),default=float('inf'))

def cpu_shot227(r,b):
    if b.get('shotCooldown227',0)>0 or b.get('shotWindup227',0)>0:return False
    x,y=center(b)
    candidates=[]
    for q in alive(r):
        if q.get('tagGrace',0)>0 or embedded_in_stage(q):continue
        qx,qy=center(q);d=sign(qx-x) or b.get('face',1)
        if abs(qy-y)>q['size']/2+SHOT_RADIUS or abs(qx-x)>SHOT_RANGE-25:continue
        entry=shot_entry227(x,qx,y,box(q))
        if not math.isfinite(entry) or shot_wall227(x,qx,y)<=entry:continue
        candidates.append((abs(qx-x),d))
    if not candidates:return False
    b['face']=min(candidates)[1]
    return True

def request_shot227(r,b):
    if b.get('kind')!='oni' or b.get('caught') or b.get('stun') or b.get('shotCooldown227',0)>0 or b.get('shotWindup227',0)>0:return False
    b['shotWindup227']=SHOT_WINDUP_TICKS
    b['shotDir227']=b.get('face',1) or 1
    b['shotCooldown227']=SHOT_COOLDOWN_TICKS
    return True

def projectiles227(r):
    b=r['b'];hits=set()
    b['shotCooldown227']=max(0,b.get('shotCooldown227',0)-1)
    w=b.get('shotWindup227',0)
    if w:
        b['shotWindup227']=w-1
        if w==1:
            x,y=center(b);d=b.get('shotDir227',1)
            if not embedded_in_stage(b):
                r['entitySeq']+=1
                r['shots'].append(dict(id=r['entitySeq'],kind='capture227',x=x,y=y,d=d,radius=SHOT_RADIUS,t=SHOT_RANGE/SHOT_SPEED,remaining=SHOT_RANGE))
                event(r,'shot227')
    shots=[]
    for s in r['shots']:
        x=s['x'];y=s['y'];step=min(SHOT_SPEED*DT,s['remaining']);nx=x+s['d']*step
        wall=shot_wall227(x,nx,y);best=float('inf');hit=None
        for q in alive(r):
            if q['slot'] in hits or q.get('tagGrace',0)>0 or q.get('dash',0)>0 or embedded_in_stage(q):continue
            entry=shot_entry227(x,nx,y,box(q))
            if entry<best:best=entry;hit=q
        if hit is not None and best<wall:
            hits.add(hit['slot']);continue
        if math.isfinite(wall):continue
        s['remaining']-=step;s['x']=nx;s['t']=s['remaining']/SHOT_SPEED
        if s['remaining']>1e-8 and 20<nx<1080:shots.append(s)
    r['shots']=shots
    return hits

def update_effects(r):
    runners=alive(r); b=r['b']
    for q in r['actors'].values():
        if q.get('caught') and q.get('prideEnemyTime',0)>0:q['prideEnemyTime']=max(0.,q['prideEnemyTime']-DT)
    for k in ('recall','blast'):
        v=r[k]
        if not v: continue
        v['t']-=DT
        if v['t']>1e-8: continue
        if k=='recall': finish_recall(r,False)
        else:
            for a in runners:
                if distance(center(a),(v['x'],v['y']))<BALANCE['blastRange']: a['stun']=BALANCE['blastStun']
            fx(r,v['x'],v['y'],BALANCE['blastRange'],RED); event(r,'blastHit')
        r[k]=None
    shot_hits=projectiles227(r)
    mines=[]
    for m in r['mines']:
        i=m.get('support',-1)
        if ACTIVE_MAP in RULES and i>=0:
            l,top,rr,bottom=m['rect']; x=(l+rr)/2
            if i not in ACTIVE_IDS:
                i=next((j for j in sorted(ACTIVE_IDS,key=lambda j:PLATFORMS[j][1]) if PLATFORMS[j][1]>=bottom and PLATFORMS[j][0]<=x<=PLATFORMS[j][0]+PLATFORMS[j][2]),-1)
                m['support']=i
            if i>=0: y=PLATFORMS[i][1]; m['rect']=(l,y-10,rr,y)
        m['t']+=DT
        hit=next((a for a in runners if overlap(box(a),m['rect'])),None)
        if hit:
            explode_mine(r,m,runners)
            slot=r['oni_slot']
            r['mineCDMax']=MINE_CONTACT_CD
            r['cooldowns'][slot][2]=max(r['cooldowns'][slot][2],MINE_CONTACT_CD)
            event(r,'mineHit')
        else: mines.append(m)
    r['mines']=mines
    for f in r['fx']: f['t']-=DT
    r['fx']=[f for f in r['fx'] if f['t']>0]
    if r['clone']:
        r['cloneTime']-=DT
        if r['cloneTime']<=0: r['clone']=None
        elif runners:
            visible=[a for a in runners if ghost_visible(a,r['clone'])]
            target=min(visible,key=lambda a:distance(center(a),center(r['clone']))) if visible else next((a for a in runners if a['slot']==r['cloneAI'].get('target')),runners[0])
            if r['cloneAI'].get('target')!=target['slot']: r['cloneAI']={'target':target['slot']}
            r['a']=target; physics(r['clone'],*clone_control(r))
    new_effects(r)
    for a in runners:
        if a['slot'] in shot_hits:
            a['caught']=True; a['tele']+=1; a['rescueNeed']=grow(b,4.,6.) if b.get('character')=='pink' else 1.2; a['eliminated']=bool(a.get('rescues',0));
            instant=a.get('character')=='pink' and a.get('level')==10 and not a.get('instant224')
            a['restraintTime225']=18. if b.get('character')=='pink' and b.get('level')==10 and not a['eliminated'] and not instant else None
            a['restraintRunning225']=False
            if instant:a['instant224']=True;a['eliminated']=False
            if a['eliminated']:r.setdefault('eliminatedOrder',[]).append(a['slot'])
            if b.get('character')=='pink':b['reviraSlowTime']=grow(b,7.,6.)
            a['prideBoostTime']=0.
            a['rescueProgress']=0.;a['ghost']=0; event(r,'tag'); r['fx'].append(dict(kind='capture',x=center(a)[0],y=center(a)[1],r=64,t=.65,color=RED));
            if a['slot'] in r.get('stats',{}): r['stats'][a['slot']]['caughtAt']=r['ticks']/60
            if instant:
                used=a.get('rescues',0);restore204(r,a);a['rescues']=used;event(r,'instantRevive224');r['fx'].append(dict(kind='instantRevive224',x=a['x'],y=a['y']-a['size'],r=40,t=1.5,color='#8fffc5'))
    # A Lv.10 Revira Oni's restraint counts only while at least 400px away.
    for captive in r['actors'].values():
        if not captive.get('caught') or captive.get('eliminated') or captive.get('restraintTime225') is None or captive['slot'] in r.get('departed',set()):continue
        captive['restraintRunning225']=distance(center(captive),center(b))>=400-1e-7
        if captive['restraintRunning225']:
            captive['restraintTime225']=max(0.,captive['restraintTime225']-DT)
            if captive['restraintTime225']<=1e-8:
                captive.update(eliminated=True,restraintTime225=None,restraintRunning225=False,rescueProgress=0.)
                r.setdefault('eliminatedOrder',[]).append(captive['slot'])
                captive['tele']+=1
                event(r,'timedCapture225');r['fx'].append(dict(kind='timedCapture225',x=captive['x'],y=captive['y']-captive['size'],r=40,t=1.5,color='#ffb6d9'))
    # A captive is visible, immobile and can be rescued once by a teammate.
    # All captives lose immediately, before any rescue can complete.
    if alive(r):
        for captive in (q for q in r['actors'].values() if q.get('caught') and not q.get('eliminated') and q.get('rescues',0)<1 and q['slot'] not in r.get('departed',set())):
            helpers=[q for q in alive(r) if q['slot'] not in r.get('departed',set()) and overlap(box(q),box(captive)) and not embedded_in_stage(q) and not embedded_in_stage(captive) and not any(max(box(q)[0],box(captive)[0])<l+w and min(box(q)[2],box(captive)[2])>l and ((q['y']-q['size']/2<t)!=(captive['y']-captive['size']/2<t)) for i,(l,t,w,h) in enumerate(PLATFORMS) if i in ACTIVE_IDS and i in RULES.get(ACTIVE_MAP,{}).get('oneWay',[]))]
            helper=max(helpers,key=lambda q:(q.get('character')=='pink',q.get('level',1))) if helpers else None
            if helper is not None:
                captive['rescueProgress']+=DT*(grow(helper,1.5,2.) if helper.get('character')=='pink' else 1.)
            if captive.get('character')=='pink' and captive['slot'] not in r.get('departed',set()):
                captive['rescueProgress']+=DT*captive.get('rescueNeed',1.2)/grow(captive,16.,13.)
            if captive['rescueProgress']+1e-8>=captive.get('rescueNeed',1.2):restore204(r,captive,helper)
        crystals204(r)
    if not alive(r): r['winner']='ONI WINS!'
    elif r['ticks']>=r['limit']*60: r['winner']='RUNNER WINS!'

# ---------------------------------------------------------------------------
# Room protocol and snapshots
# ---------------------------------------------------------------------------
def pack(obj): return json.dumps(obj,separators=(',',':'))
async def send(ws,obj): await ws.send(pack(obj))
def room_send(r,obj): broadcast(list(r['clients'].values()),pack(obj))
def result_rows(r):
    elapsed=min(r['ticks']/60,r['limit'])
    runners=[i for i,a in r['actors'].items() if a['kind']=='runner']
    survived={i:min(elapsed,r['stats'][i]['caughtAt']) if r['stats'][i]['caughtAt'] is not None else elapsed for i in runners}
    caught=sum(r['stats'][i]['caughtAt'] is not None for i in runners)
    survivors=sum(not r['actors'][i].get('eliminated') and i not in r.get('departed',set()) for i in runners)
    rows=[]
    for i,v in sorted(r['stats'].items()):
        a=r['actors'][i]; runner=a['kind']=='runner'; escaped=runner and not a.get('eliminated') and i not in r.get('departed',set()) and r['winner']=='RUNNER WINS!'
        victory_bonus=BALANCE['scoreVictory'+str(survivors)] if escaped else 0
        move=math.floor((v['distance']+1e-7)/BALANCE['scoreDistanceUnit'])
        if runner:
            duration=survived[i]
            points=move+100*v.get('rescues',0)+math.floor(duration+1e-7)*BALANCE['scoreSurvive']+int(escaped)*BALANCE['scoreEscape']+victory_bonus+min(v['nearTicks'],round(duration*60))//60*BALANCE['scoreNear']
            # Survival time determines rank; equal times share a rank. Surviving beats a final-tick capture.
            rank=1+sum((not r['actors'][j].get('eliminated') and j not in r.get('departed',set()),survived[j])>(not a.get('eliminated') and i not in r.get('departed',set()),duration) for j in runners)
        else:
            duration=None; rank=None
            points=move+caught*BALANCE['scoreCatch'+str(len(runners))]
            if r['winner']=='ONI WINS!' and caught==len(runners): points+=math.floor(max(0,r['limit']-elapsed)+1e-7)*BALANCE['scoreRemaining']
        rows.append(dict(slot=i,role=a['kind'],skin=a.get('skin','oni' if a['kind']=='oni' else 'nige'),bot=a.get('bot',False),name=('CPU '+str(i+1) if a.get('bot') else r.get('player_names',{}).get(i,player_name('',i))),character=a.get('character','blue'),rescues=v.get('rescues',0),skill=v['skill'],ult=v['ult'],caughtAt=v['caughtAt'],survival=duration,escaped=escaped,eliminated=bool(a.get('eliminated')),restrained=bool(a.get('caught') and not a.get('eliminated')),rank=rank,points=points,victoryBonus=victory_bonus,caught=caught if not runner else None))
    return rows

def match_reward(r,slot):
    if r.get('mode')!='match' or not r.get('winner') or slot not in r['clients']: return None
    return r.get('paid_rewards',{}).get(slot)

def state(r,slot):
    role=r['roles'][slot]; self_actor=r['actors'][slot]; oni=r['oni_slot']; runners=[a for a in r['actors'].values() if a['kind']=='runner']
    def masked(a):
        if (role=='oni' and not ghost_visible(a,r['b']) and not r['winner']): return dict(kind='runner',hidden=True,caught=bool(a.get('caught')),size=a['size'],slot=a['slot'],bot=a.get('bot',False))
        return a
    primary=self_actor if role=='runner' else runners[0]
    runner_slot=primary['slot']; names=r['ability_names'][runner_slot][:2]+r['ability_names'][oni][2:]; cd=r['cooldowns'][runner_slot][:2]+r['cooldowns'][oni][2:]
    inp=r['inputs'][slot]
    # Publish direction only for actors whose coordinates are already visible.
    motion={a['slot']:r['inputs'][a['slot']]['move'] for a in [r['b'],*runners] if a is r['b'] or not masked(a).get('hidden')}
    # Only the recipient's own input acknowledgements are needed by prediction.
    return dict(type='state',crystals=r.get('crystals',[]),crystalBank=r.get('crystalBank',0),playerNames=r['player_names'],ranked=r.get('ranked',False),canRematch=bool(r.get('mode')=='match' and not r.get('ranked') and not r.get('reserved') and len(r['clients'])>=2 and len(r['clients'])==sum(not a['bot'] for a in r['actors'].values())),mode=r.get('mode','room'),you=slot,reward=match_reward(r,slot),rewardPending=bool(r.get('reward_pending')),rewardFailed=bool(r.get('reward_failed')),map=r['active_map'],a=masked(primary),b=r['b'],extra=[masked(a) for a in runners if a is not primary],count=len(r['actors']),humanCount=len(r['clients']),remaining=len(alive(r)),caught=bool(self_actor.get('caught')),elapsed=r['ticks']/60,limit=r['limit'],winner=r['winner'],results=result_rows(r) if r['winner'] else None,tick=r['ticks'],round=r['round'],acks={role:inp['ack']},moves={role:inp['move']},hold=inp.get('hold',False),motion=motion,names=names,cd=cd,cdmax=[ability_cd(n,i)*r.get('cd_scale',1) for i,n in enumerate(names)],mineCDMax=r.get('mineCDMax',5)*r.get('cd_scale',1),skillMode=r.get('skill_mode','all'),reserved=list(r['reserved']),roomRematch=not r['reserved'] and not r.get('departed') and len(r['clients'])==sum(not a['bot'] for a in r['actors'].values()),startIn=max(0,r['start']-time.monotonic()),shots=r['shots'],mines=[dict(r=dict(zip(('l','t','r','b'),m['rect'])),t=m['t']) for m in r['mines']],fx=r['fx'],clone=r['clone'],recall=r['recall'],blast=r['blast'],blockades=r['blockades'],mushroom=r['mushroom'],events=r['events'])
def compact_actor219(a):
    # Preserve every field used by prediction; avoid long binary-float strings on the wire.
    return {k:round(v,3) if type(v) is float else v for k,v in a.items()}

def compact_state219(m):
    for k in ('a','b','clone'):
        if m.get(k) is not None:m[k]=compact_actor219(m[k])
    m['extra']=[compact_actor219(a) for a in m['extra']]
    for k in ('elapsed','startIn'):m[k]=round(m[k],4)
    m['cd']=[round(v,3) for v in m['cd']]
    return m

def send_state(r):
    for slot,ws in list(r['clients'].items()):
        transport=getattr(ws,'transport',None)
        pending=transport.get_write_buffer_size() if transport else 0
        if pending>262144:
            asyncio.create_task(ws.close(1013,'Connection congested'));continue
        if pending>8192 and not r['winner'] and not r['events']:
            counts=r.setdefault('skipped220',{});counts[slot]=counts.get(slot,0)+1;continue
        broadcast([ws],pack(compact_state219(state(r,slot))))
    r['events']=[]
def new_input(): return dict(move=0,jump=False,hold=False,skill=False,ult=False,last=time.monotonic(),seq=0,ack=0)
def slots(r):
    ids=sorted(set(r['clients'])|set(r.get('reserved',{}))); return sorted(ids+[i for i in range(4) if i not in ids][:max(2,r['capacity'])-len(ids)])
def assign_roles(r,oni): r['roles']=['oni' if i==oni else 'runner' for i in range(4)]
def invite_room(r,uid):
    return bool(r and uid and not r['closed'] and r['mode']=='room' and r['phase']=='lobby' and len(r['clients'])+len(r['reserved'])<r['capacity'] and any(r['accounts'].get(i)==uid for i in r['clients']))

def create_room(ws,m,now,mode='room'):
    code=f'{secrets.randbelow(1000000):06d}'
    while code in rooms: code=f'{secrets.randbelow(1000000):06d}'
    r=dict(skill_mode='none',cd_scale=1,watchable=(mode=='room'),bot_difficulties={},ranked=bool(m.get('ranked') is True and mode=='match'),ratings={},code=code,instance=secrets.token_hex(16),mode=mode,accounts={},clients={0:ws},player_names={0:player_name(m.get('name'),0)},player_skins={0:clean_skins(m.get('skins'))},reserved={},tokens={},leader=0,roles=['oni','runner','runner','runner'],capacity=4 if mode=='match' else 2,difficulty=1,random=False,limit=60,map='random' if mode=='match' else 'classic',updated=now,phase='queue' if mode=='match' else 'lobby',deadline=now+MATCH_WAIT,closed=False,ready=set(),revision=0,round=0,votes=set(),loadouts=[[0,0,0,0] for _ in range(4)])
    rooms[code]=r
    return r

def match_publish(r,notice=''):
    now=time.monotonic()
    for slot,ws in r['clients'].items():
        phase=r['phase']
        payload=dict(type='match_status',code=r['code'],phase=phase,ranked=r.get('ranked',False),you=slot,players=sorted(r['clients']),reserved=sorted(r['reserved']),playerNames=r['player_names'],seconds=max(0,r.get('deadline',now)-now),notice=notice,ratings=r.get('ratings',{}))
        if phase=='select':
            payload.update(playerClasses={i:room_class(r,i) for i in slots(r)},roles=r['roles'],map=r['active_map'],slots=slots(r),loadout=r['loadouts'][slot],playerSkins=room_skins205(r))
        broadcast([ws],pack(payload))

def match_queue(r,notice=''):
    r.update(phase='queue',updated=time.monotonic(),deadline=time.monotonic()+MATCH_WAIT,ready=set(),votes=set(),winner=None)
    if len(r['clients'])==4 and not r['reserved']: match_select(r)
    else: match_publish(r,notice)

def match_select(r):
    # All four seats, including CPUs, have equal probability of being Oni.
    assign_roles(r,secrets.choice(slots(r)))
    r['ranked']=bool(rating_context(r)) and not r['reserved']
    r['active_map']=secrets.choice(tuple(MAPS))
    r['loadouts']=[[secrets.randbelow(len(g)) for g in CHOICES] for _ in range(4)]
    r['bot_classes']={}
    r.update(phase='select',updated=time.monotonic(),deadline=time.monotonic()+MATCH_SELECT)
    match_publish(r)

def match_recover(r,notice):
    if r['reserved']:
        r.update(phase='recover',updated=time.monotonic(),deadline=max(r['reserved'].values()),winner=None)
        match_publish(r,notice)
    else:
        match_queue(r,notice)

def lobby(r,notice=''):
    if r.get('phase')=='result':
        for i in r.get('departed',set()):
            r['accounts'].pop(i,None);r['player_names'].pop(i,None);r['player_skins'].pop(i,None)
        if r['leader'] not in r['clients'] and r['leader'] not in r['reserved'] and r['clients']:r['leader']=next(iter(r['clients']))
    if not any(r['roles'][i]=='oni' for i in slots(r)): assign_roles(r,r['leader'])
    r.update(phase='lobby',ready=set(),votes=set(),updated=time.monotonic(),revision=r['revision']+1)
    publish(r,notice)
def room_class(r,i):
    if i not in r['clients'] and i not in r.get('reserved',{}):
        k=r.setdefault('bot_classes',{}).setdefault(i,random.choice(tuple(accounts.CLASSES)))
        # Use the actual selected character level of humans, rounded half-up.
        if r.get('mode')=='match':
            human_levels=[room_class(r,j)['level'] for j in sorted(set(r['clients'])|set(r.get('reserved',{})))]
            level=(2*sum(human_levels)+len(human_levels))//(2*len(human_levels)) if human_levels else 1
        else:level=r.get('bot_levels225',{}).get(i,1)
        return dict(character=k,level=max(1,min(10,level)))
    info=r.get('player_classes',{}).get(i,{})
    owned=info.get('owned',{'blue':{'level':1}})
    k=info.get('selected','blue')
    if k not in accounts.CLASSES or k not in owned: k='blue'
    return dict(character=k,level=max(1,min(10,owned.get(k,{}).get('level',1))))
def room_skin205(r,i):
    info=r.get('player_classes',{}).get(i,{})
    k=room_class(r,i)['character']
    return clean_skins(info.get('owned',{}).get(k,{}).get('skins',r.get('player_skins',{}).get(i))) if i in r['clients'] or i in r.get('reserved',{}) else clean_skins(None)
def room_skins205(r):return {i:room_skin205(r,i) for i in slots(r)}
def publish(r,notice=''):
    for slot,ws in r['clients'].items():
        broadcast([ws],pack(dict(type='lobby',playerClasses={i:room_class(r,i) for i in slots(r)},skillMode=r.get('skill_mode','all'),cdScale=r.get('cd_scale',1),watchable=True,botDifficulties={i:r.get('bot_difficulties',{}).get(i,r['difficulty']) for i in slots(r) if i not in r['clients'] and i not in r.get('reserved',{})},code=r['code'],you=slot,leader=r['leader'],players=list(r['clients']),playerNames=r.get('player_names',{}),playerSkins=room_skins205(r),reserved=list(r.get('reserved',{})),slots=slots(r),difficulty=r['difficulty'],roles=r['roles'],random=r['random'],limit=r['limit'],map=r.get('map','classic'),capacity=r['capacity'],ready=slot in r['ready'],readyPlayers=list(r['ready']),allReady=not r.get('reserved') and all(i in r['ready'] for i in r['clients'] if i!=r['leader']),revision=r['revision'],notice=notice,loadout=r['loadouts'][slot])))
def begin(r,rematch=False):
    if r.get('mode')=='match':
        r['match_id']=secrets.token_hex(16);r['paid_rewards']={};r['reward_pending']=False;r['reward_failed']=False
        r['rating_context218']=rating_context(r);r['ranked']=bool(r['rating_context218'])
    elif not rematch:
        selection=r.get('map','classic'); r['active_map']=secrets.choice(tuple(MAPS)) if selection=='random' else selection
        if r['random']: assign_roles(r,secrets.choice(slots(r)))
        for i in slots(r):
            if i not in r['clients']: r['loadouts'][i]=[secrets.randbelow(len(group)) for group in CHOICES]
    r['skill_mode']='none';r['cd_scale']=1
    r['replay_id']=r['match_id'] if r.get('mode')=='match' else secrets.token_hex(16);r['replay_accounts211']=dict(r['accounts']);r['replay_frames']=[];r['replay_events']=[];r['replay_members']=[uid for uid in r['accounts'].values() if uid];r['departed']=set()
    set_map(r['active_map'])
    oni=next(i for i in slots(r) if r['roles'][i]=='oni'); runners=[i for i in slots(r) if i!=oni]
    # Give each match a new formation while keeping initial enemies apart.
    rng=random.Random(secrets.randbits(64)); flip=rng.choice((False,True))
    oni_x=rng.uniform(820,1010); runner_xs=[rng.uniform(85,185),rng.uniform(300,400),rng.uniform(515,615)]
    rng.shuffle(runner_xs)
    if flip: oni_x=1100-oni_x; runner_xs=[1100-x for x in runner_xs]
    actors={oni:dict(player(oni_x,'oni'),slot=oni,caught=False)}
    for i,x in zip(runners,runner_xs): actors[i]=dict(player(x,'runner'),slot=i,caught=False)
    for a in actors.values(): a['y']=680; safe(a)
    for i,a in actors.items():
        a['bot']=i not in r['clients']
        a.update(**room_class(r,i),energy=1.,rescues=0,rescueProgress=0.,eliminated=False);a['extraJump']=max_air(a)
        a['skin']=room_skin205(r,i)[a['kind']]
    r['replay_participants211']=[dict(slot=i,name=('CPU '+str(i+1) if a.get('bot') else r.get('player_names',{}).get(i,player_name('',i))),kind=a['kind'],skin=a['skin'],character=a['character']) for i,a in sorted(actors.items())]
    names={i:[CHOICES[k][r['loadouts'][i][k]] for k in range(4)] for i in actors}
    r.update(botAI={i:{'rng':random.Random(rng.getrandbits(64)),'bias':rng.uniform(-.18,.18),'skill_phase':rng.randrange(180)} for i in actors if actors[i]['bot']},actors=actors,oni_slot=oni,a=actors[runners[0]],b=actors[oni],inputs={i:new_input() for i in actors},start=time.monotonic()+2,phase='playing',ticks=0,winner=None,votes=set(),ready=set(),round=r['round']+1,ability_names=names,cooldowns={i:[3,5,0 if names[i][2]=='Mine' else 3,5] for i in actors},shots=[],mines=[],mineCDMax=5,fx=[],clone=None,cloneTime=0,cloneAI={},recall=None,blast=None,events=[],entitySeq=0,blockades=[],mushroom=None,anchorTarget=None)
    r.update(crystals=[],crystalBank=0,eliminatedOrder=[],skipped220={});spawn_crystals204(r)
    r['stats']={i:dict(skill=0,ult=0,distance=0,caughtAt=None,nearTicks=0) for i in actors}
    for slot,ws in r['clients'].items(): broadcast([ws],pack(dict(type='start',code=r['code'],role=r['roles'][slot],mode=r.get('mode','room'),state=state(r,slot))))
# Connection lifecycle. A dropped match returns to the same lobby, not to a new room.
async def issue_session(r,slot,ws):
    token=r.setdefault('tokens',{}).setdefault(slot,secrets.token_urlsafe(32))
    await send(ws,dict(type='session',code=r['code'],token=token,mode=r.get('mode','room'),seconds=RECONNECT_SECONDS))

def detach(r,slot,ws,voluntary=False):
    if r['closed'] or r['clients'].get(slot) is not ws: return
    uid=r['accounts'].get(slot)
    r['clients'].pop(slot,None)
    if voluntary and uid in r.get('party_leaders',{}) and r['phase'] in ('queue','select','recover','lobby'):
        cancel_party(r,r['party_leaders'][uid]);return
    if r['phase']=='playing':
        r['inputs'][slot].update(move=0,jump=False,hold=False,skill=False,ult=False,last=0)
        if voluntary:
            r['tokens'].pop(slot,None);r['reserved'].pop(slot,None);r['departed'].add(slot)
        else:r['reserved'][slot]=time.monotonic()+RECONNECT_SECONDS
        if not r['clients'] and not r['reserved']:remove_room(r,'empty')
        return
    if voluntary:
        r['ratings'].pop(slot,None);r['tokens'].pop(slot,None); r['reserved'].pop(slot,None); r['accounts'].pop(slot,None); r.get('player_names',{}).pop(slot,None); r.get('player_skins',{}).pop(slot,None)
    else:
        r['reserved'][slot]=time.monotonic()+RECONNECT_SECONDS
    if not r['clients'] and not r['reserved']:
        remove_room(r,'empty'); return
    if r['leader'] not in r['clients'] and r['leader'] not in r['reserved']:
        r['leader']=next(iter(r['clients'] or r['reserved']))
    if r.get('mode')=='match':
        if r['phase']=='result':
            r['votes'].discard(slot);send_state(r);room_send(r,dict(type='votes',players=list(r['votes']),round=r['round']));return
        match_recover(r,'opponent_left' if voluntary else 'reconnecting')
    elif r['phase']=='result':
        r['votes'].discard(slot);send_state(r)
    else: lobby(r,'opponent_left' if voluntary else 'reconnecting')

def expire_reservations(r,now):
    expired=[i for i,t in r.get('reserved',{}).items() if t<=now]
    if not expired:return
    if r['phase']=='playing':
        for i in expired:
            r['reserved'].pop(i,None);r['tokens'].pop(i,None);r['departed'].add(i)
        if not r['clients'] and not r['reserved']:remove_room(r,'empty')
        return
    if r['phase'] in ('queue','select','recover','lobby'):
        leaders={r['party_leaders'][r['accounts'][i]] for i in expired if r['accounts'].get(i) in r.get('party_leaders',{})}
        for leader in leaders:
            cancel_party(r,leader)
            if r['closed']:return
        expired=[i for i in expired if i in r['reserved']]
        if not expired:return
    for i in expired:
        r['ratings'].pop(i,None);r['reserved'].pop(i,None); r['tokens'].pop(i,None); r['accounts'].pop(i,None); r.get('player_names',{}).pop(i,None); r.get('player_skins',{}).pop(i,None)
    if not r['clients'] and not r['reserved']:
        remove_room(r,'empty'); return
    if r['leader'] not in r['clients'] and r['leader'] not in r['reserved']:
        r['leader']=next(iter(r['clients'] or r['reserved']))
    if r.get('mode')=='match':
        if r['phase']!='result': match_recover(r,'reservation_expired')
    elif r['phase']!='result': lobby(r,'reservation_expired')
    else:send_state(r)

def cancel_party(r,leader):
    """Remove only the party whose coordinated entry failed; keep unrelated players."""
    groups=r.get('party_leaders',{});members={uid for uid,host in groups.items() if host==leader}
    for i,uid in list(r['accounts'].items()):
        if uid not in members:continue
        ws=r['clients'].pop(i,None)
        if ws:broadcast([ws],pack(dict(type='ended',reason='party_cancelled')))
        for field in ('ratings','tokens','reserved','accounts','player_names','player_skins'):r[field].pop(i,None)
        r['ready'].discard(i);r['votes'].discard(i)
        r.get('party_pending',{}).pop(uid,None);groups.pop(uid,None)
        move=PARTY_MOVES.get(uid)
        if move and move[:2]==(r['code'],r['instance']):PARTY_MOVES.pop(uid,None)
    if not r['clients'] and not r['reserved']:remove_room(r,'empty');return
    if r['leader'] not in r['clients'] and r['leader'] not in r['reserved']:r['leader']=next(iter(r['clients'] or r['reserved']))
    if r['mode']=='match':match_recover(r,'party_cancelled')
    else:lobby(r,'party_cancelled')

def remove_room(r,reason):
    if reason=='empty' and r.get('phase')=='playing' and r.get('rating_context218'):
        records=match_records218(r,abandoned=True)
        awards=[(i,r['accounts'][i],0) for i in r['rating_context218']]
        asyncio.create_task(persist_match(r,awards,records,r['match_id']))
    rooms.pop(r['code'],None); r['closed']=True
    for uid,move in list(PARTY_MOVES.items()):
        if move[:2]==(r['code'],r['instance']): PARTY_MOVES.pop(uid,None)
    room_send(r,dict(type='ended',reason=reason))

# ---------------------------------------------------------------------------
# WebSocket request handling
# ---------------------------------------------------------------------------
WATCHERS={}
def watch_frame(r):
    actors=[dict(x=round(a['x'],1),y=round(a['y'],1),size=a['size'],kind=a['kind'],caught=bool(a.get('caught')),eliminated=bool(a.get('eliminated')),name='CPU' if a.get('bot') else r['player_names'].get(i,''),skin=a.get('skin'),character=a.get('character'),level=a.get('level',1),near224=a.get('near224',0),normSlow224=a.get('normSlow224',1),prideCount224=a.get('prideCount224',0),rescues=a.get('rescues',0),rescueProgress=a.get('rescueProgress',0),rescueNeed=a.get('rescueNeed',1.2),restraintTime225=a.get('restraintTime225'),restraintRunning225=a.get('restraintRunning225',False),energy=a.get('energy',1),extraJump=a.get('extraJump',1),slot=i,face=a.get('face',1),**{k:round(a.get(k,0) or 0,2) for k in ('slow','shieldSlow','stun','shield','boost','dash','wrap','ghost','knockTime','prideBoostTime','reviraSlowTime','prideEnemyTime')}) for i,a in r['actors'].items()]
    return dict(type='watch_state',gameRate=GAME_RATE,crystals=r.get('crystals',[]),crystalBank=r.get('crystalBank',0),map=r['active_map'],tick=r['ticks'],elapsed=round(r['ticks']/60,3),limit=r['limit'],winner=r['winner'],actors=actors,shots=[dict(kind='capture227',x=round(x['x'],1),y=round(x['y'],1),d=x['d'],radius=x.get('radius',SHOT_RADIUS)) for x in r['shots']],fx=r['fx'][:16],blockades=r['blockades'][:8],events=r['events'][:16])

async def persist_replay(data):
    for delay in (0,1,3):
        try:
            if delay:await asyncio.sleep(delay)
            await db_call(accounts.save_replay,data);return
        except Exception as e:print('Replay persistence failed:',type(e).__name__,flush=True)

async def spectate(ws):
    uid=None
    try:
        m=json.loads(await asyncio.wait_for(ws.recv(),15))
        if not isinstance(m,dict) or m.get('version')!=VERSION:raise accounts.AccountError('version')
        token,other=m.get('token'),m.get('id')
        uid=await db_call(social.watch_identity,token,other)
        if uid in WATCHERS or len(WATCHERS)>=20:raise accounts.AccountError('busy')
        if any(uid in r['accounts'].values() for r in rooms.values() if not r['closed'] and r['phase']!='result'):raise accounts.AccountError('watch_busy')
        r=next((r for r in rooms.values() if r['mode']=='room' and r['phase']=='playing' and any(r['accounts'].get(i)==other for i in r['clients'])),None)
        if not r:raise accounts.AccountError('watch_unavailable')
        WATCHERS[uid]=ws;round_id=r['round'];checked=time.monotonic()
        await send(ws,dict(type='watch_start',map=r['active_map']))
        while not r['closed'] and r['round']==round_id and r['phase'] in ('playing','result') and any(r['accounts'].get(i)==other for i in r['clients']):
            if any(uid in q['accounts'].values() for q in rooms.values() if not q['closed'] and q['phase']!='result'):break
            if time.monotonic()-checked>=10:
                await db_call(social.watch_identity,token,other);checked=time.monotonic()
            await asyncio.wait_for(send(ws,watch_frame(r)),2)
            if r['winner']:break
            await asyncio.sleep(.10)
        await send(ws,dict(type='watch_end'))
    except accounts.AccountError as e:
        try:await send(ws,dict(type='error',reason=str(e)))
        except ConnectionClosed:pass
    except (ConnectionClosed,asyncio.TimeoutError,ValueError):pass
    except Exception as e:
        print('Spectator failed:',type(e).__name__,flush=True)
    finally:
        if uid and WATCHERS.get(uid) is ws:WATCHERS.pop(uid,None)

async def handler(ws):
    path=ws.request.path.split('?')[0]
    if path=='/ws18spectate':
        await spectate(ws);return
    if path=='/ws18account':
        await account_handler(ws);return
    if path!='/ws14':
        await send(ws,dict(type='error',reason='version',version=VERSION,protocol=PROTOCOL)); await ws.close(1008,'Version mismatch'); return
    room=None; slot=None; window=time.monotonic(); count=0; voluntary=False; compatible=False
    await send(ws,dict(type='hello',version=VERSION,protocol=PROTOCOL,balance=BALANCE,ruleset=RULESET_ID))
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
                reply=dict(type='pong',id=m.get('id'))
                if m.get('diag') is True:reply['diag']=diagnostics220(room,slot,ws,now)
                await send(ws,reply); continue
            if typ in ('create','join','resume','match','party_join'):
                if m.get('protocol')!=PROTOCOL or m.get('version')!=VERSION:
                    await send(ws,dict(type='error',reason='version',version=VERSION)); await ws.close(1008,'Version mismatch'); break
                compatible=True
            if not compatible: continue
            account=None
            if typ in ('create','join','resume','match','party_join') and room is None:
                auth_token=m.get('accountToken')
                if auth_token:
                    try:account=(await db_call(accounts.request,dict(action='profile',token=auth_token)))['profile']
                    except accounts.AccountError as e: await send(ws,dict(type='error',reason=str(e)));continue
                    except Exception: await send(ws,dict(type='error',reason='db_unavailable'));continue
                if typ in ('match','party_join') and not account:
                    await send(ws,dict(type='error',reason='auth_required'));continue
                if account:
                    m['name']=account['name'];m['skins']=account['equipped']
                    await send(ws,dict(type='account_profile',profile=account))
                else:m['skins']=None
            if typ=='resume' and room is None:
                code=m.get('code'); token=m.get('token'); target=rooms.get(code) if isinstance(code,str) else None
                if target: expire_reservations(target,now)
                seat=next((i for i,t in target.get('tokens',{}).items() if isinstance(token,str) and secrets.compare_digest(t,token)),None) if target and not target['closed'] else None
                if seat is None:
                    await send(ws,dict(type='error',reason='resume_expired')); continue
                expected=target['accounts'].get(seat)
                if expected!=(account['id'] if account else None):
                    await send(ws,dict(type='error',reason='auth_required'));continue
                room=target; slot=seat
                old=room['clients'].get(slot); room['clients'][slot]=ws; room['reserved'].pop(slot,None)
                if old and old is not ws: asyncio.create_task(old.close(4000,'Session resumed'))
                await issue_session(room,slot,ws)
                if room['phase'] in ('playing','result'):
                    room['inputs'][slot]=new_input()
                    await send(ws,dict(type='start',code=room['code'],mode=room['mode'],role=room['roles'][slot],state=state(room,slot),resumed=True))
                    continue
                if room.get('mode')=='match':
                    if room['phase']=='result':
                        await send(ws,dict(type='start',code=room['code'],mode='match',role=room['roles'][slot],state=state(room,slot)))
                    else: match_recover(room,'resumed')
                else: lobby(room,'resumed')
                continue
            if typ=='party_join' and room is None:
                uid=account['id']; move=PARTY_MOVES.get(uid); target=rooms.get(move[0]) if move else None
                if not target or target['closed'] or move[2]<=now or target['instance']!=m.get('inviteInstance') or target['code']!=m.get('code') or uid not in target.get('party_pending',{}):
                    await send(ws,dict(type='error',reason='party_cancelled'));continue
                # Re-check membership at admission, not just when the leader started.
                try:entry=await db_call(social.party_entry,auth_token)
                except accounts.AccountError as e:await send(ws,dict(type='error',reason=str(e)));continue
                except Exception:await send(ws,dict(type='error',reason='db_unavailable'));continue
                if entry['leader']!=target['party_leaders'].get(uid) or target['closed'] or uid not in target['party_pending']:
                    await send(ws,dict(type='error',reason='party_cancelled'));continue
                room=target;slot=room['party_pending'].pop(uid);PARTY_MOVES.pop(uid,None)
                room['reserved'].pop(slot,None);room['clients'][slot]=ws
                room['player_names'][slot]=account['name'];room['player_skins'][slot]=clean_skins(account['equipped']);room.setdefault('player_classes',{})[slot]=account.get('characters',{})
                await issue_session(room,slot,ws)
                if room['closed']:continue
                if room['mode']=='match':
                    if not room['reserved'] and len(room['clients'])==4:match_select(room)
                    else:
                        if not room['reserved']:room['deadline']=time.monotonic()+MATCH_WAIT
                        match_publish(room,'party_wait' if room['reserved'] else '')
                else:lobby(room)
                continue
            if typ in ('match','create','join') and room is None:
                try:entry=await db_call(social.party_entry,auth_token) if account else dict(leader=None,members=[])
                except accounts.AccountError as e:await send(ws,dict(type='error',reason=str(e)));continue
                except Exception:await send(ws,dict(type='error',reason='db_unavailable'));continue
                now=time.monotonic();uid=account['id'] if account else None
                members=entry['members'];ids={p['id'] for p in members};others=[p for p in members if p['id']!=uid];size=max(1,len(members))
                if entry['leader']!=uid:
                    await send(ws,dict(type='error',reason='party_leader'));continue
                if ids and any(ids.intersection(r['accounts'].values()) for r in rooms.values() if not r['closed'] and r['phase']!='result'):
                    await send(ws,dict(type='error',reason='already_matching'));continue
                if any(now-PARTY_IDLE.get(p['id'],-1e9)>20 for p in others):
                    await send(ws,dict(type='error',reason='party_not_ready'));continue
                ratings=[p['rating'] for p in members]
                if typ=='match':
                    target=next((r for r in rooms.values() if r['mode']=='match' and r['phase']=='queue' and not r['reserved'] and len(r['clients'])+size<=4 and now<r['deadline'] and (not r['ratings'] or max([*ratings,*r['ratings'].values()])-min([*ratings,*r['ratings'].values()])<=400)),None)
                elif typ=='join':
                    code=m.get('code');target=rooms.get(code) if isinstance(code,str) else None
                    if not target or (m.get('inviteInstance') is not None and m.get('inviteInstance')!=target['instance']) or target['mode']!='room' or target['closed'] or target['phase']!='lobby' or len(target['clients'])+len(target['reserved'])+size>target['capacity']:
                        await send(ws,dict(type='error',reason='not_found'));continue
                else:target=None
                if target is None:
                    if len(rooms)>=MAX_ROOMS:await send(ws,dict(type='error',reason='busy'));continue
                    m['ranked']=True;room=create_room(ws,m,now,'match' if typ=='match' else 'room');slot=0
                    if typ=='create':room['capacity']=max(2,size)
                else:
                    room=target;slot=next(i for i in range(4) if i not in room['clients'] and i not in room['reserved']);room['clients'][slot]=ws
                    room['player_names'][slot]=player_name(m.get('name'),slot);room['player_skins'][slot]=clean_skins(m.get('skins'));room['loadouts'][slot]=[0,0,0,0]
                room['accounts'][slot]=uid
                room.setdefault('player_classes',{})[slot]=account.get('characters',{}) if account else {}
                if typ=='match':room['ratings'][slot]=next(p['rating'] for p in members if p['id']==uid)
                if others:
                    pending=room.setdefault('party_pending',{});leaders=room.setdefault('party_leaders',{});leaders[uid]=uid
                    for p in others:
                        i=next(i for i in range(4) if i not in room['clients'] and i not in room['reserved']);pid=p['id'];pending[pid]=i;leaders[pid]=uid
                        room['reserved'][i]=now+45;room['accounts'][i]=pid;room.setdefault('player_classes',{})[i]=p.get('characters',{});room['player_names'][i]=p['name'];room['player_skins'][i]=clean_skins(p['equipped']);room['loadouts'][i]=[0,0,0,0]
                        if typ=='match':room['ratings'][i]=p['rating']
                        PARTY_MOVES[pid]=(room['code'],room['instance'],now+45)
                    if typ=='match':room['deadline']=now+MATCH_WAIT
                    for pid in ids:PARTY_IDLE.pop(pid,None)
                await issue_session(room,slot,ws)
                if room['closed']:continue
                if typ=='match':
                    if len(room['clients'])==4 and not room['reserved']:match_select(room)
                    else:match_publish(room,'party_wait' if room['reserved'] else '')
                else:lobby(room,'party_wait' if room['reserved'] else '')
                continue
            if not room or room['closed'] or room['clients'].get(slot) is not ws: continue
            if typ=='leave': voluntary=True; break
            phase=room['phase']; leader=slot==room['leader']
            if room.get('mode')=='match' and phase!='playing':
                if phase=='select' and now<room['deadline'] and typ=='room_character':
                    k=m.get('character');info=room.setdefault('player_classes',{}).setdefault(slot,{})
                    if not isinstance(k,str) or k not in accounts.CLASSES or k not in info.get('owned',{'blue':{'level':1}}):
                        await send(ws,dict(type='error',reason='character'));continue
                    info['selected']=k;match_publish(room)
                if phase=='select' and now<room['deadline'] and typ=='loadout' and type(m.get('index')) is int and m['index'] in ((0,1) if room['roles'][slot]=='runner' else (2,3)) and type(m.get('value')) is int and 0<=m['value']<len(CHOICES[m['index']]):
                    room['loadouts'][slot][m['index']]=m['value']; match_publish(room)
                if phase=='result' and not room.get('ranked') and not room.get('reward_pending') and not room['reserved'] and typ=='rematch' and m.get('round')==room['round'] and len(room['clients'])>=2 and len(room['clients'])==sum(not a['bot'] for a in room['actors'].values()):
                    room['votes'].add(slot);room['updated']=now
                    if len(room['votes'])==len(room['clients']):
                        users=set(room['accounts'].values());busy=any(users.intersection(q['accounts'].values()) for q in rooms.values() if q is not room and q.get('mode')=='match' and q['phase']!='result')
                        if not busy:match_select(room)
                        else:room['votes'].clear();room_send(room,dict(type='votes',players=[],round=room['round']))
                    else:room_send(room,dict(type='votes',players=list(room['votes']),round=room['round']))
                continue
            if phase=='lobby':
                if typ=='config' and leader:
                    action=m.get('action'); changed=False
                    if action=='swap':
                        ids=slots(room); current=next(i for i in ids if room['roles'][i]=='oni'); assign_roles(room,ids[(ids.index(current)+1)%len(ids)]); room['random']=False; changed=True
                    elif action=='capacity' and type(m.get('capacity')) is int and len(room['clients'])+len(room['reserved'])<=m['capacity']<=4 and m['capacity']>=1 and room['capacity']!=m['capacity']:
                        room['capacity']=m['capacity']; changed=True
                    elif action=='difficulty' and type(m.get('difficulty')) is int and 0<=m['difficulty']<=3 and room['difficulty']!=m['difficulty']:
                        room['difficulty']=m['difficulty']; changed=True
                    elif action=='random': room['random']=not room['random']; changed=True
                    elif action=='botdifficulty' and type(m.get('slot')) is int and m['slot'] in slots(room) and m['slot'] not in room['clients'] and m['slot'] not in room['reserved'] and type(m.get('difficulty')) is int and 0<=m['difficulty']<=3:
                        room.setdefault('bot_difficulties',{})[m['slot']]=m['difficulty'];changed=True
                    elif action=='botlevel' and type(m.get('slot')) is int and m['slot'] in slots(room) and m['slot'] not in room['clients'] and m['slot'] not in room['reserved'] and type(m.get('level')) is int and 1<=m['level']<=10:
                        room.setdefault('bot_levels225',{})[m['slot']]=m['level'];changed=True
                    elif action=='limit' and type(m.get('limit')) is int and m['limit'] in (30,45,60,90,120,180) and room['limit']!=m['limit']:
                        room['limit']=m['limit']; changed=True
                    elif action=='map' and isinstance(m.get('map'),str) and m['map'] in (*MAPS,'random') and room.get('map')!=m['map']:
                        room['map']=m['map']; changed=True
                    elif action=='botclass' and type(m.get('slot')) is int and m['slot'] in slots(room) and m['slot'] not in room['clients'] and m['slot'] not in room['reserved'] and isinstance(m.get('character'),str) and m['character'] in accounts.CLASSES:
                        room.setdefault('bot_classes',{})[m['slot']]=m['character'];changed=True
                    if changed: lobby(room)
                elif typ=='room_character':
                    k=m.get('character'); info=room.setdefault('player_classes',{}).setdefault(slot,{})
                    owned=info.get('owned',{'blue':{'level':1}})
                    if not isinstance(k,str) or k not in accounts.CLASSES or k not in owned:
                        await send(ws,dict(type='error',reason='character'));continue
                    if k!=info.get('selected','blue'):
                        info['selected']=k; lobby(room)
                elif typ=='ready' and not leader and len(room['clients'])>=2 and m.get('revision')==room['revision']:
                    (room['ready'].add if m.get('ready') is True else room['ready'].discard)(slot); room['updated']=now; publish(room)
                elif typ=='start' and leader and not room['reserved'] and all(i in room['ready'] for i in room['clients'] if i!=room['leader']) and m.get('revision')==room['revision']:
                    begin(room)
            elif phase=='playing' and typ=='input' and m.get('round')==room['round']:
                d=m.get('move'); seq=m.get('seq'); inp=room['inputs'][slot]
                if not room['actors'][slot].get('caught') and type(d) is int and d in (-1,0,1) and type(seq) is int and inp['seq']<seq<2**31:
                    inp['move']=d; inp['last']=now; inp['seq']=seq; inp['hold']=m.get('hold') is True; inp['jump']|=m.get('jump') is True and now>=room['start']; inp['skill']|=m.get('skill') is True and now>=room['start']; inp['ult']=False
            elif phase=='result' and m.get('round')==room['round']:
                if typ=='lobby': lobby(room,'back')
                elif typ=='rematch' and not room['reserved'] and not room.get('departed') and len(room['clients'])==sum(not a['bot'] for a in room['actors'].values()):
                    room['votes'].add(slot); room['updated']=now
                    if len(room['votes'])==len(room['clients']): begin(room,True)
                    else: room_send(room,dict(type='votes',players=list(room['votes']),round=room['round']))
    except ConnectionClosed: pass
    finally:
        if room: detach(room,slot,ws,voluntary)

# ---------------------------------------------------------------------------
# Authoritative fixed-step simulation
# ---------------------------------------------------------------------------
async def tick_loop():
    global BARRICADES,CPU_PLAN_DEADLINE,BOT_WORK221,BOT_MAX221,BOT_STEPS221,BOT_SEARCHES221,BOT_DEFER221
    next_tick=time.monotonic()
    rotation=0
    while True:
        now=time.monotonic()
        CPU_PLAN_DEADLINE=float('inf')
        BOT_WORK221=BOT_MAX221=BOT_STEPS221=BOT_SEARCHES221=BOT_DEFER221=0
        active_rooms=list(rooms.values())
        if active_rooms:
            rotation=(rotation+1)%len(active_rooms)
            active_rooms=active_rooms[rotation:]+active_rooms[:rotation]
        for r in active_rooms:
            expire_reservations(r,now)
            if r['closed']: continue
            if r.get('mode')=='match' and r['phase'] in ('queue','select','recover'):
                if not r['reserved'] and r['clients'] and (r['phase']=='recover' or now>=r['deadline']):
                    if r['phase']=='queue':
                        match_select(r)
                    elif r['phase']=='select': begin(r)
                    else: match_queue(r)
                continue
            if r['phase']!='playing':
                if now-r['updated']>600: remove_room(r,'expired')
                continue
            if now<r['start']: continue
            set_map(r['active_map'],r['ticks']+1,(*r['actors'].values(),r.get('clone')))
            BARRICADES=r['blockades']
            check_anchor(r,r['b'])
            proximity224(r)
            for slot,a in r['actors'].items():
                r['cooldowns'][slot]=[max(0,c-DT) for c in r['cooldowns'][slot]]
                if a.get('caught'): continue
                base=0 if a['kind']=='runner' else 2; inp=r['inputs'][slot]
                if a.get('bot'):
                    bot_start=time.monotonic()
                    CPU_PLAN_DEADLINE=bot_start+max(0,CPU_BUDGET221-BOT_WORK221)
                    inp['move'],inp['jump'],inp['hold']=bot_control(r,slot)
                    cost=time.monotonic()-bot_start;BOT_WORK221+=cost;BOT_MAX221=max(BOT_MAX221,cost)
                elif now-inp['last']>.4: inp['move']=0; inp['hold']=inp['jump']=inp['skill']=inp['ult']=False
                if inp['move']: a['face']=inp['move']
                # Direction is locked during windup; CPU and humans share the same attack.
                if a['kind']=='oni' and (cpu_shot227(r,a) if a.get('bot') else inp['skill']):request_shot227(r,a)
                inp['skill']=inp['ult']=False
                was_shield=a.get('shield',0)
                ox,oy,tele=a['x'],a['y'],a['tele']
                physics(a,inp['move'],inp['jump'],inp.get('hold',False)); inp['jump']=False; inp['ack']=inp['seq']
                if a['tele']==tele: r['stats'][slot]['distance']+=math.hypot(a['x']-ox,a['y']-oy)
                if was_shield>0 and a['shield']==0 and a['shieldSlow']==BALANCE['shieldPenalty']: event(r,'shieldExpire')
            r['ticks']+=1
            # Sample actual positions, including the final active tick before capture.
            for a in alive(r):
                if distance(center(a),center(r['b']))<=BALANCE['scoreNearRadius']:
                    r['stats'][a['slot']]['nearTicks']+=1
            update_effects(r)
            if now-r['start']>3600: remove_room(r,'expired'); continue
            r['replay_events'].extend(r['events'])
            if (r['ticks']%6==0 or r['winner']) and len(r['replay_frames'])<REPLAY_MAX_FRAMES and r['replay_members']:
                frame=watch_frame(r);frame['events']=r['replay_events'][:32];r['replay_events']=[];r['replay_frames'].append(json.loads(pack(frame)))
            if r['winner']:
                if r['replay_frames']:
                    data=dict(id=r['replay_id'],played=int(time.time()),map=r['active_map'],mode=r['mode'],duration=round(r['ticks']/60),winner=r['winner'],frames=r['replay_frames'],members=r['replay_members'],participants=r['replay_participants211'],results={uid:bool(v['slot'] not in r['departed'] and v['slot'] in r['clients'] and (v['escaped'] if v['role']=='runner' else r['winner']=='ONI WINS!')) for v in result_rows(r) if (uid:=r['replay_accounts211'].get(v['slot']))})
                    asyncio.create_task(persist_replay(data))
                r['phase']='result'; r['updated']=now
                if r.get('mode')=='match':
                    awards=[(v['slot'],r['accounts'][v['slot']],v['points'] if v['slot'] in r['clients'] and v['slot'] not in r['departed'] else 0) for v in result_rows(r) if not v['bot'] and r['accounts'].get(v['slot'])]
                    r['reward_pending']=bool(awards)
                    if awards:
                        records=match_records218(r)
                        asyncio.create_task(persist_match(r,awards,records,r['match_id']))
            # Send capture events immediately, rather than waiting for the next 30 Hz snapshot.
            if r['ticks']%7 in (0,1,3,4,6) or r['winner'] or 'tag' in r['events'] or 'shot227' in r['events']: send_state(r)
        CPU_PLAN_DEADLINE=float('inf')
        BOT_METRICS221.append((now,BOT_WORK221*1000,BOT_MAX221*1000,BOT_STEPS221,BOT_SEARCHES221,BOT_DEFER221))
        TICK_METRICS220.append((now,(time.monotonic()-now)*1000,max(0,(now-next_tick)*1000)))
        next_tick+=REAL_STEP
        if next_tick<time.monotonic()-.1: next_tick=time.monotonic()
        await asyncio.sleep(max(0,next_tick-time.monotonic()))

def health(connection,request):
    if not request.path.split('?')[0].startswith('/ws'): return connection.respond(200,f'TAG BATTLE v{RELEASE} server ready | protocol {PROTOCOL} | rules {RULESET_ID} | database {"ready" if DB_READY else "unavailable"}\n')

async def replay_cleanup_loop211():
    while True:
        if DB_READY:
            try:await db_call(accounts.cleanup_replays)
            except Exception as e:print('Replay cleanup:',type(e).__name__,flush=True)
        await asyncio.sleep(300)

def prepare_runtime221():
    """Freeze long-lived route/geometry tables BEFORE accepting any clients.
    Reference counting and cyclic GC for all subsequently created match objects stay enabled.
    """
    global _RUNTIME_PREPARED221
    if _RUNTIME_PREPARED221:return
    if rooms:raise RuntimeError('prepare before any rooms exist')
    for key in MAPS:
        for phase in range(360 if RULES.get(key,{}).get('moving') or RULES.get(key,{}).get('blink') else 1):geometry221(key,phase)
    gc.collect();gc.freeze()
    gc.callbacks.append(gc_monitor221)
    _RUNTIME_PREPARED221=True

async def main():
    async with serve(handler,'0.0.0.0',int(os.getenv('PORT','8765')),process_request=health,max_size=8192,max_queue=16,ping_interval=15,ping_timeout=15):
        print(f'TAG BATTLE v{VERSION} listening',flush=True)
        asyncio.create_task(db_init_loop())
        asyncio.create_task(replay_cleanup_loop211())
        await tick_loop()

if __name__=='__main__':
    prepare_runtime221()
    asyncio.run(main())

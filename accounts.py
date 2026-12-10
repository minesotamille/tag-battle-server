"""Persistent v18 account store. No connection string or password is logged."""
import os, time, json, hashlib, secrets, re, hmac, unicodedata, zlib, base64

PRICES={f'skin_{r}_{k}':(r,p) for r,ks in [('runner',('border','racing','twilight','galaxy')),('oni',('border','racing','sunset','nova'))] for k,p in zip(ks,(800,1200,2000,5000))}
PRICES.update({f'skin_{r}_{k}':(r,p) for r in ('runner','oni') for k,p in [('whiteeye',500),('shineeye',1000),('jewel',2000)]})
PRICES.update({'skin_oni_twilight':('oni',2000),'skin_runner_sunset':('runner',2000),'skin_oni_galaxy':('oni',5000),'skin_runner_nova':('runner',5000)})
COMMON_SKINS=set('border racing whiteeye shineeye jewel neon metallic glitch'.split())
SPECIAL_SKINS={'blue_ocean':('blue',2000),'blue_deepsea':('blue',3500),'cyan_cloud':('cyan',2000),'cyan_frost':('cyan',3500),'green_forest':('green',2000),'green_jungle':('green',3500),'yellow_honey':('yellow',2000),'yellow_thunder':('yellow',3500),'orange_sunset214':('orange',2000),'orange_flame':('orange',3500),'purple_mystic':('purple',2000),'purple_cosmo':('purple',3500),'pink_candy':('pink',2000),'pink_heart':('pink',3500)}
PRICES.update({f'skin_{r}_{k}':(r,0) for r in ('runner','oni') for k in ('neon','metallic','glitch')})
PRICES.update({f'skin_{r}_{k}':(r,p) for r in ('runner','oni') for k,(_,p) in SPECIAL_SKINS.items()})
def skin_suffix(s):return s.split('_',2)[-1] if isinstance(s,str) and s in PRICES else ''
def skin_pair(s,r):
    k=skin_suffix(s)
    if k=='sunset':k='twilight'
    v=f'skin_{r}_{k}'
    return v if v in PRICES else DEFAULT[r]
def skin_owned(p,s):return s in DEFAULT.values() or skin_suffix(s) in COMMON_SKINS or any(skin_pair(old,'runner')==skin_pair(s,'runner') for old in p['owned'])
def skin_allowed(p,s,k):
    return isinstance(s,str) and (s in DEFAULT.values() or s in PRICES) and skin_owned(p,s) and (skin_suffix(s) not in SPECIAL_SKINS or SPECIAL_SKINS[skin_suffix(s)][0]==k)
def paired_skins(s):return {r:skin_pair(s,r) for r in DEFAULT}
DEFAULT={'runner':'nige','oni':'oni'}
SCHEMA=(
'''CREATE TABLE IF NOT EXISTS tb_accounts (id TEXT PRIMARY KEY, name TEXT NOT NULL, password TEXT NOT NULL, recovery TEXT NOT NULL, coins BIGINT NOT NULL CHECK(coins>=0), owned TEXT NOT NULL, equipped TEXT NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS tb_sessions (token TEXT PRIMARY KEY, account_id TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, expires BIGINT NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS tb_migrations (device TEXT PRIMARY KEY, account_id TEXT NOT NULL REFERENCES tb_accounts(id))''',
'''CREATE TABLE IF NOT EXISTS tb_rewards (match_id TEXT NOT NULL, account_id TEXT NOT NULL REFERENCES tb_accounts(id), coins BIGINT NOT NULL CHECK(coins>=0), PRIMARY KEY(match_id,account_id))''',
'''CREATE INDEX IF NOT EXISTS tb_sessions_account ON tb_sessions(account_id)''',
'''CREATE TABLE IF NOT EXISTS tb_usernames (key TEXT PRIMARY KEY, account_id TEXT NOT NULL UNIQUE REFERENCES tb_accounts(id) ON DELETE CASCADE)''',
'''CREATE TABLE IF NOT EXISTS tb_profiles (account_id TEXT PRIMARY KEY REFERENCES tb_accounts(id) ON DELETE CASCADE, icon TEXT NOT NULL DEFAULT 'nige', title TEXT NOT NULL DEFAULT '', bio TEXT NOT NULL DEFAULT '', rating INTEGER NOT NULL DEFAULT 1000)''',
'''CREATE TABLE IF NOT EXISTS tb_match_history (match_id TEXT NOT NULL, account_id TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, played BIGINT NOT NULL, role TEXT NOT NULL, won INTEGER NOT NULL, points INTEGER NOT NULL, ranked INTEGER NOT NULL, delta INTEGER NOT NULL, map TEXT NOT NULL, PRIMARY KEY(match_id,account_id))''',
'''CREATE INDEX IF NOT EXISTS tb_history_user ON tb_match_history(account_id,played)''',
'''CREATE TABLE IF NOT EXISTS tb_progress_claims (account_id TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, reward_key TEXT NOT NULL, period TEXT NOT NULL, coins BIGINT NOT NULL CHECK(coins>=0), claimed_at BIGINT NOT NULL, PRIMARY KEY(account_id,reward_key,period))''')
SCHEMA += (
 "CREATE TABLE IF NOT EXISTS tb_replays (id TEXT PRIMARY KEY, played BIGINT NOT NULL, map TEXT NOT NULL, mode TEXT NOT NULL, duration INTEGER NOT NULL, winner TEXT NOT NULL, frames TEXT NOT NULL)",
 "CREATE TABLE IF NOT EXISTS tb_replay_members (replay_id TEXT NOT NULL REFERENCES tb_replays(id) ON DELETE CASCADE, account_id TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, PRIMARY KEY(replay_id,account_id))",
 "CREATE INDEX IF NOT EXISTS tb_replays_played ON tb_replays(played)",
 "CREATE INDEX IF NOT EXISTS tb_replay_members_account ON tb_replay_members(account_id)",
 "CREATE TABLE IF NOT EXISTS tb_replay_views (account_id TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, request_id TEXT NOT NULL, replay_id TEXT NOT NULL REFERENCES tb_replays(id) ON DELETE CASCADE, PRIMARY KEY(account_id,request_id))",
)
SCHEMA += (
 "CREATE TABLE IF NOT EXISTS tb_match_snapshots211 (id TEXT NOT NULL, account_id TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, played BIGINT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(id,account_id))",
 "CREATE INDEX IF NOT EXISTS tb_snapshots211_user ON tb_match_snapshots211(account_id,played)",
 "CREATE INDEX IF NOT EXISTS tb_replay_views211_lookup ON tb_replay_views(account_id,replay_id)",
 "CREATE INDEX IF NOT EXISTS tb_replay_views211_replay ON tb_replay_views(replay_id)",
 "CREATE TABLE IF NOT EXISTS tb_replay_rights211 (account_id TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, replay_id TEXT NOT NULL REFERENCES tb_replays(id) ON DELETE CASCADE, expires BIGINT NOT NULL, PRIMARY KEY(account_id,replay_id))",
 "CREATE INDEX IF NOT EXISTS tb_replay_rights211_expiry ON tb_replay_rights211(replay_id,expires)",
)
class AccountError(Exception): pass

def connect():
    url=os.environ.get('DATABASE_URL')
    if not url: raise AccountError('db_unavailable')
    import psycopg
    return psycopg.connect(url,connect_timeout=10,options='-c statement_timeout=10000 -c lock_timeout=5000')

def init():
    with connect() as c:
        for sql in SCHEMA: c.execute(sql)
        # Historical purchases have no timestamp. Grant one 30-day window on migration, never extend it on restart.
        c.execute('INSERT INTO tb_replay_rights211(account_id,replay_id,expires) SELECT DISTINCT account_id,replay_id,%s FROM tb_replay_views WHERE 1=1 ON CONFLICT DO NOTHING',(int(time.time())+REPLAY_PURCHASE_RETENTION,))
        # Backfill once, without modifying account IDs, balances, sessions or ownership.
        for uid,n in c.execute('SELECT id,name FROM tb_accounts ORDER BY id').fetchall():
            if c.execute('SELECT key FROM tb_usernames WHERE account_id=%s',(uid,)).fetchone(): continue
            try: candidate=name(n)
            except AccountError: candidate='Player_'+uid
            for i in range(100):
                key=username_key(candidate)
                if c.execute('INSERT INTO tb_usernames(key,account_id) VALUES(%s,%s) ON CONFLICT DO NOTHING RETURNING key',(key,uid)).fetchone():
                    if candidate!=n:c.execute('UPDATE tb_accounts SET name=%s WHERE id=%s',(candidate,uid))
                    break
                if c.execute('SELECT key FROM tb_usernames WHERE account_id=%s',(uid,)).fetchone():break
                candidate='P'+uid+'_'+str(i)
            else: raise AccountError('busy')

def digest(s): return hashlib.sha256(s.encode()).hexdigest()
def valid_token(s): return isinstance(s,str) and bool(re.fullmatch(r'[A-Za-z0-9_-]{43}',s))
def password(s):
    if not isinstance(s,str) or not 8<=len(s)<=128: raise AccountError('password_length')
    return s.encode('utf-8')
def password_hash(s):
    b=password(s); salt=secrets.token_hex(16)
    return salt+':'+hashlib.scrypt(b,salt=bytes.fromhex(salt),n=32768,r=8,p=1,maxmem=64*1024*1024).hex()
def verify(s,h):
    try:
        salt,val=h.split(':'); return hmac.compare_digest(val,hashlib.scrypt(password(s),salt=bytes.fromhex(salt),n=32768,r=8,p=1,maxmem=64*1024*1024).hex())
    except (ValueError,AccountError): return False

def name(s):
    if not isinstance(s,str): raise AccountError('name')
    s=unicodedata.normalize('NFKC',s)
    if not 1<=len(s)<=16 or not any(unicodedata.category(ch).startswith('L') for ch in s) or any(not (unicodedata.category(ch).startswith(('L','N')) or ch in '_-') for ch in s): raise AccountError('name')
    return s

def username_key(s): return name(s).casefold()

def resolve(c,s):
    if not isinstance(s,str) or len(s)>64:return None
    s=unicodedata.normalize('NFKC',s)
    if re.fullmatch(r'[0-9]{8}',s):
        row=c.execute('SELECT id FROM tb_accounts WHERE id=%s',(s,)).fetchone()
    else:
        try:key=username_key(s)
        except AccountError:return None
        row=c.execute('SELECT account_id FROM tb_usernames WHERE key=%s',(key,)).fetchone()
    return row[0] if row else None

def reserve_name(c,uid,n):
    key=username_key(n)
    old=c.execute('SELECT key FROM tb_usernames WHERE account_id=%s',(uid,)).fetchone()
    if old and old[0]==key:return
    if old:c.execute('DELETE FROM tb_usernames WHERE account_id=%s',(uid,))
    if not c.execute('INSERT INTO tb_usernames(key,account_id) VALUES(%s,%s) ON CONFLICT DO NOTHING RETURNING key',(key,uid)).fetchone():raise AccountError('name_taken')

def public_profile(c,uid):
    p=get_profile(c,uid)
    row=c.execute('SELECT icon,title,bio,rating FROM tb_profiles WHERE account_id=%s',(uid,)).fetchone() or ('nige','','',1000)
    games,wins=c.execute('SELECT COUNT(*),COALESCE(SUM(won),0) FROM tb_match_history WHERE account_id=%s',(uid,)).fetchone()
    ranked=c.execute('SELECT COUNT(*) FROM tb_match_history WHERE account_id=%s AND ranked=1',(uid,)).fetchone()[0]
    rows=c.execute('SELECT played,role,won,points,ranked,delta,map,match_id FROM tb_match_history WHERE account_id=%s ORDER BY played DESC,match_id DESC LIMIT 20',(uid,)).fetchall()
    counts=progression_counts(c,uid);counts['skins']=len(p['owned'])
    badges=[dict(key=k,ja=j,en=e,metric=m,goal=n,progress=n,group='achievement') for k,j,e,m,n,_,_ in ACHIEVEMENTS if counts[m]>=n]
    return dict(badges=badges,id=uid,name=p['name'],icon=row[0],title=row[1],bio=row[2],rating=row[3],games=games,wins=wins,ranked=ranked,history=[dict(zip(('played','role','won','points','ranked','delta','map','match_id'),r)) for r in rows])

def save_public(c,uid,m):
    icon=m.get('icon');title=m.get('title');bio=m.get('bio')
    if icon not in available_icons(c,uid) or title not in earned_titles(c,uid) or not isinstance(bio,str) or len(bio)>100 or any(unicodedata.category(ch).startswith('C') for ch in bio):raise AccountError('profile_invalid')
    c.execute('INSERT INTO tb_profiles(account_id,icon,title,bio) VALUES(%s,%s,%s,%s) ON CONFLICT(account_id) DO UPDATE SET icon=excluded.icon,title=excluded.title,bio=excluded.bio',(uid,icon,title,bio))
    return public_profile(c,uid)

def rating(c,uid):
    row=c.execute('SELECT rating FROM tb_profiles WHERE account_id=%s',(uid,)).fetchone()
    return row[0] if row else 1000

def profile(row):
    return dict(id=row[0],name=row[1],coins=row[2],owned=json.loads(row[3]),equipped=json.loads(row[4]))

CLASSES={'blue':0,'cyan':5000,'green':5000,'yellow':4000,'purple':3000,'orange':4000,'pink':4000}
LEVEL_COST=(500,1000,1500,2000,3000,4000,5000,7000,10000)
SCHEMA += ("CREATE TABLE IF NOT EXISTS tb_characters (account_id TEXT PRIMARY KEY REFERENCES tb_accounts(id) ON DELETE CASCADE, data TEXT NOT NULL)",)
def class_data(c,uid):
    row=c.execute('SELECT data FROM tb_characters WHERE account_id=%s',(uid,)).fetchone()
    return json.loads(row[0]) if row else dict(selected='blue',owned={'blue':dict(level=1,xp=0)})
def save_classes(c,uid,d):
    c.execute('INSERT INTO tb_characters(account_id,data) VALUES(%s,%s) ON CONFLICT(account_id) DO UPDATE SET data=excluded.data',(uid,json.dumps(d)))
def change_class(c,uid,m):
    p=get_profile(c,uid,lock=True);d=p['characters'];k=m.get('character');action=m['action']
    if not isinstance(k,str) or k not in CLASSES:raise AccountError('character')
    cost=0
    if action=='character_buy':
        if k not in d['owned']:cost=CLASSES[k];d['owned'][k]=dict(level=1,xp=0,skins=dict(DEFAULT))
        d['selected']=k
    elif action=='character_equip':
        if k not in d['owned']:raise AccountError('character')
        d['selected']=k
    elif action=='character_skin':
        if k not in d['owned']:raise AccountError('character')
        role=m.get('role');skin=m.get('skin')
        if not isinstance(role,str) or role not in DEFAULT or not isinstance(skin,str) or not skin_allowed(p,skin,k):raise AccountError('skin')
        d['owned'][k]['skins']=paired_skins(skin)
    elif action=='character_upgrade':
        if k not in d['owned']:raise AccountError('character')
        v=d['owned'][k];lv=v['level']
        if m.get('expected_level',lv)!=lv:raise AccountError('xp')
        if lv>=10 or v['xp']<lv*100:raise AccountError('xp')
        cost=LEVEL_COST[lv-1];v['xp']-=lv*100;v['level']+=1
    if p['coins']<cost:raise AccountError('coins')
    c.execute('UPDATE tb_accounts SET coins=coins-%s WHERE id=%s',(cost,uid));save_classes(c,uid,d)
    return dict(profile=get_profile(c,uid))
def get_profile(c,uid,lock=False):
    row=c.execute('SELECT id,name,coins,owned,equipped FROM tb_accounts WHERE id=%s'+(' FOR UPDATE' if lock else ''),(uid,)).fetchone()
    if not row: raise AccountError('auth_required')
    p=profile(row);
    if any(skin_suffix(s)=='sunset' for s in p['owned']) and 'skin_runner_twilight' not in p['owned']:p['owned'].append('skin_runner_twilight')
    icon=c.execute('SELECT icon FROM tb_profiles WHERE account_id=%s',(uid,)).fetchone(); p['icon']=icon[0] if icon else 'nige'; p['characters']=class_data(c,uid)
    for k,v in p['characters']['owned'].items():
        old=v.get('skins',p['equipped'])
        # Keep the previously equipped runner design; if default, preserve the oni design instead.
        chosen=next((old.get(r) for r in DEFAULT if old.get(r) not in DEFAULT.values() and skin_allowed(p,old.get(r),k)),None)
        v['skins']=paired_skins(chosen)
    p['equipped']=dict(p['characters']['owned'].get(p['characters']['selected'],{}).get('skins',DEFAULT));p['rating']=rating(c,uid)
    return p

def auth(c,token):
    if not valid_token(token): raise AccountError('auth_required')
    row=c.execute('SELECT account_id FROM tb_sessions WHERE token=%s AND expires>%s',(digest(token),int(time.time()))).fetchone()
    if not row: raise AccountError('auth_required')
    return row[0]

def session(c,uid):
    token=secrets.token_urlsafe(32)
    c.execute('DELETE FROM tb_sessions WHERE account_id=%s AND expires<=%s',(uid,int(time.time())))
    c.execute('INSERT INTO tb_sessions(token,account_id,expires) VALUES(%s,%s,%s)',(digest(token),uid,int(time.time())+30*86400))
    return token

def migration(m):
    m=m if isinstance(m,dict) else {}; device=m.get('device')
    if not valid_token(device): return None,0,[],DEFAULT.copy()
    coins=m.get('coins',0); coins=min(coins,1000000) if type(coins) is int and coins>=0 else 0
    owned=m.get('owned',[]); owned=sorted({x for x in owned if isinstance(x,str) and x in PRICES and skin_suffix(x) not in SPECIAL_SKINS}) if isinstance(owned,list) else []
    equip=m.get('equipped',{}); equip=equip if isinstance(equip,dict) else {}
    equipped={r:equip[r] if isinstance(equip.get(r),str) and equip[r] in owned and PRICES[equip[r]][0]==r else v for r,v in DEFAULT.items()}
    return digest(device),coins,owned,equipped

def request(m):
    action=m.get('action')
    if action=='register':
        n=name(m.get('name')); ph=password_hash(m.get('password')); recovery=secrets.token_urlsafe(24)
        device,coins,owned,equipped=migration(m.get('migration'))
        with connect() as c:
            for _ in range(20):
                uid=f'{secrets.randbelow(90000000)+10000000:08d}'
                if c.execute('INSERT INTO tb_accounts(id,name,password,recovery,coins,owned,equipped) VALUES(%s,%s,%s,%s,0,%s,%s) ON CONFLICT DO NOTHING RETURNING id',(uid,n,ph,digest(recovery),'[]',json.dumps(DEFAULT))).fetchone(): break
            else: raise AccountError('busy')
            reserve_name(c,uid,n)
            imported=False
            if device and c.execute('INSERT INTO tb_migrations(device,account_id) VALUES(%s,%s) ON CONFLICT DO NOTHING RETURNING device',(device,uid)).fetchone():
                c.execute('UPDATE tb_accounts SET coins=%s,owned=%s,equipped=%s WHERE id=%s',(coins,json.dumps(owned),json.dumps(equipped),uid)); imported=True
            return dict(profile=get_profile(c,uid),token=session(c,uid),recovery=recovery,imported=imported)
    if action in ('login','recover'):
        with connect() as c:
            uid=resolve(c,m.get('id'))
            row=c.execute('SELECT password,recovery FROM tb_accounts WHERE id=%s FOR UPDATE',(uid,)).fetchone()
            if action=='login':
                # Run the same expensive verifier for a missing ID.
                if not verify(m.get('password'),row[0] if row else '0'*32+':'+'0'*128) or not row: raise AccountError('credentials')
                return dict(profile=get_profile(c,uid),token=session(c,uid))
            rec=m.get('recovery'); ph=password_hash(m.get('password'))
            if not row or not isinstance(rec,str) or len(rec)>128 or not hmac.compare_digest(digest(rec),row[1]): raise AccountError('credentials')
            recovery=secrets.token_urlsafe(24)
            c.execute('UPDATE tb_accounts SET password=%s,recovery=%s WHERE id=%s',(ph,digest(recovery),uid)); c.execute('DELETE FROM tb_sessions WHERE account_id=%s',(uid,))
            return dict(profile=get_profile(c,uid),token=session(c,uid),recovery=recovery)
    with connect() as c:
        uid=auth(c,m.get('token'))
        if action=='logout':
            c.execute('DELETE FROM tb_sessions WHERE token=%s',(digest(m['token']),)); return {}
        p=get_profile(c,uid,lock=action in ('buy','equip','rename'))
        if action=='profile': return dict(profile=p)
        if action in ('character_buy','character_equip','character_upgrade','character_skin'):return change_class(c,uid,m)
        if action=='public_profile':return dict(public=dict(public_profile(c,uid),titles=earned_titles(c,uid)))
        if action=='save_public':
            get_profile(c,uid,lock=True);return dict(public=dict(save_public(c,uid,m),titles=earned_titles(c,uid)),profile=get_profile(c,uid))
        if action=='progression':return dict(progression=progression(c,uid,int(time.time())))
        if action=='claim_progression':return claim_progression(c,uid,m)
        if action=='claim_all':return claim_progression(c,uid,m,True)
        if action=='replay_list':return dict(replays=replay_list(c,uid))
        if action=='history211':return dict(history=history211(c,uid))
        if action=='replay_view':return replay_view(c,uid,m)
        if action=='leaderboard':return dict(leaderboard=leaderboard(c,uid,m))
        if action=='leaderboard212':return dict(boards=leaderboards212(c,uid))
        if action=='rating':return dict(rating=rating(c,uid))
        if action=='rename':
            n=name(m.get('name'));reserve_name(c,uid,n);c.execute('UPDATE tb_accounts SET name=%s WHERE id=%s',(n,uid))
        elif action in ('buy','equip'):
            skin=m.get('skin');role=m.get('role');d=p['characters'];k=d['selected']
            if not isinstance(skin,str) or not isinstance(role,str) or role not in DEFAULT or (skin not in PRICES and skin not in DEFAULT.values()):raise AccountError('skin')
            suffix=skin_suffix(skin)
            if action=='buy' and suffix in SPECIAL_SKINS:
                canonical=skin_pair(skin,'runner')
                if not skin_owned(p,skin):
                    price=PRICES[canonical][1]
                    if p['coins']<price:raise AccountError('coins')
                    p['coins']-=price;p['owned'].append(canonical)
                # Buying does not change the selected character or equipment.
            elif action=='buy':
                # Legacy paid items retain their ownership; common items are now free.
                if not skin_owned(p,skin):
                    price=PRICES[skin][1]
                    if p['coins']<price:raise AccountError('coins')
                    p['coins']-=price;p['owned'].append(skin_pair(skin,'runner'))
                if not skin_allowed(p,skin,k):raise AccountError('skin')
                d['owned'][k]['skins']=paired_skins(skin)
            else:
                if not skin_allowed(p,skin,k):raise AccountError('skin')
                d['owned'][k]['skins']=paired_skins(skin)
            save_classes(c,uid,d);p['equipped']=dict(d['owned'][k]['skins'])
            c.execute('UPDATE tb_accounts SET coins=%s,owned=%s,equipped=%s WHERE id=%s',(p['coins'],json.dumps(p['owned']),json.dumps(p['equipped']),uid))
        else: raise AccountError('bad_request')
        return dict(profile=get_profile(c,uid))

def award(match_id,awards,records=None):
    """Server-only inputs. Atomic and idempotent, also after uncertain commit."""
    result={}
    with connect() as c:
        for slot,uid,coins in sorted(awards,key=lambda v:v[1]):
            if c.execute('INSERT INTO tb_rewards(match_id,account_id,coins) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING RETURNING coins',(match_id,uid,coins)).fetchone():
                c.execute('UPDATE tb_accounts SET coins=coins+%s WHERE id=%s',(coins,uid))
                v=(records or {}).get(slot,{})
                if v.get('character') in CLASSES and v.get('xp',0)>0:
                    d=class_data(c,uid);k=v['character']
                    if k in d['owned']:d['owned'][k]['xp']+=int(v['xp']);save_classes(c,uid,d)
            if records and slot in records:
                v=records[slot];get_profile(c,uid,lock=True);old=rating(c,uid);delta=max(0,old+int(v.get('rating_delta',25 if v['won'] else -25)))-old if v['ranked'] else 0
                if c.execute('INSERT INTO tb_match_history(match_id,account_id,played,role,won,points,ranked,delta,map) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING match_id',(match_id,uid,v['played'],v['role'],int(v['won']),coins,int(v['ranked']),delta,v['map'])).fetchone() and v['ranked']:
                    c.execute('INSERT INTO tb_profiles(account_id,rating) VALUES(%s,%s) ON CONFLICT(account_id) DO UPDATE SET rating=excluded.rating',(uid,old+delta))
            p=get_profile(c,uid)
            actual=c.execute('SELECT coins FROM tb_rewards WHERE match_id=%s AND account_id=%s',(match_id,uid)).fetchone()[0]
            row=c.execute('SELECT delta,ranked FROM tb_match_history WHERE match_id=%s AND account_id=%s',(match_id,uid)).fetchone() if records else None
            result[slot]=dict(id=match_id,coins=actual,balance=p['coins'],account=uid,rating=rating(c,uid),delta=row[0] if row else 0,rated=bool(row and row[1]),characters=p['characters'],xp=(records or {}).get(slot,{}).get('xp',0))
    return result

# v18.10 progression. All quantities and calendar boundaries are server-authoritative.
# Legacy titles remain available; additional titles are permanently earned from recorded matches.
ACHIEVEMENTS=(
 ('first_match','初陣','First match','games',1,50,'first_match'),
 ('first_win','初勝利','First win','wins',1,100,'first_win'),
 ('games_25','常連プレイヤー','Regular','games',25,250,'games_25'),
 ('games_100','百戦錬磨','Veteran','games',100,800,'games_100'),
 ('wins_10','勝利の始まり','Winning streak','wins',10,250,'wins_10'),
 ('wins_50','勝利の達人','Victor','wins',50,600,'wins_50'),
 ('runner_20','逃走の達人','Escape artist','runner',20,500,'runner_20'),
 ('oni_20','鬼の達人','Master Oni','oni',20,500,'oni_20'),
 ('rated_20','真剣勝負','Competitor','ranked',20,400,'rated_20'),
 ('skins_8','コレクター','Collector','skins',8,500,'skins_8'),
)
MISSIONS=(
 ('daily_games','デイリー：3試合','Daily: 3 matches','daily','games',3,100),
 ('daily_win','デイリー：1勝','Daily: 1 win','daily','wins',1,100),
 ('daily_runner','デイリー：逃げで1勝','Daily: 1 runner win','daily','runner',1,100),
 ('daily_oni','デイリー：鬼で1勝','Daily: 1 Oni win','daily','oni',1,100),
 ('weekly_games','ウィークリー：15試合','Weekly: 15 matches','weekly','games',15,400),
 ('weekly_wins','ウィークリー：5勝','Weekly: 5 wins','weekly','wins',5,400),
 ('weekly_rated','ウィークリー：レート戦5試合','Weekly: 5 rated matches','weekly','ranked',5,300),
)

def calendar_periods(now):
    from datetime import datetime, timezone, timedelta
    jst=timezone(timedelta(hours=9)); day=datetime.fromtimestamp(now,jst).replace(hour=0,minute=0,second=0,microsecond=0)
    week=day-timedelta(days=day.weekday())
    return {'daily':(day.date().isoformat(),int(day.timestamp()),int((day+timedelta(days=1)).timestamp())), 'weekly':(week.date().isoformat(),int(week.timestamp()),int((week+timedelta(days=7)).timestamp()))}

def progression_counts(c,uid,start=None,end=None):
    sql='SELECT COUNT(*),COALESCE(SUM(won),0),COALESCE(SUM(CASE WHEN role=\'runner\' THEN won ELSE 0 END),0),COALESCE(SUM(CASE WHEN role=\'oni\' THEN won ELSE 0 END),0),COALESCE(SUM(ranked),0) FROM tb_match_history WHERE account_id=%s'
    args=(uid,)
    if start is not None:sql+=' AND played>=%s AND played<%s';args+=(start,end)
    return dict(zip(('games','wins','runner','oni','ranked'),c.execute(sql,args).fetchone()))

def earned_titles(c,uid):
    counts=progression_counts(c,uid);counts['skins']=len(get_profile(c,uid)['owned'])
    return ['','rookie','runner','oni']+[t for _,_,_,key,goal,_,t in ACHIEVEMENTS if counts[key]>=goal]

def progression(c,uid,now):
    periods=calendar_periods(now); total=progression_counts(c,uid);total['skins']=len(get_profile(c,uid)['owned'])
    daily={k:progression_counts(c,uid,s,e) for k,(_,s,e) in periods.items()}
    claimed=set(c.execute('SELECT reward_key,period FROM tb_progress_claims WHERE account_id=%s AND period IN (%s,%s,%s)',(uid,'all',periods['daily'][0],periods['weekly'][0])).fetchall())
    def item(key,ja,en,group,metric,goal,coins,progress,period,title=None):
        return dict(key=key,ja=ja,en=en,group=group,metric=metric,goal=goal,coins=coins,progress=min(goal,progress),period=period,claimed=(key,period) in claimed,title=title)
    items=[item('login','ログイン報酬','Daily login','login','login',1,100,1,periods['daily'][0])]
    items += [item(k,j,e,g,m,n,r,daily[g][m],periods[g][0]) for k,j,e,g,m,n,r in MISSIONS]
    items += [item(k,j,e,'achievement',m,n,r,total[m],'all',t) for k,j,e,m,n,r,t in ACHIEVEMENTS]
    return dict(items=items,daily=periods['daily'][2],weekly=periods['weekly'][2])

def available_icons(c,uid):
    return ['nige','oni','neutral17']+get_profile(c,uid)['owned']

def claim_progression(c,uid,m,all_ready=False):
    get_profile(c,uid,lock=True)
    now=int(time.time()); data=progression(c,uid,now)
    if all_ready:
        groups=m.get('groups');allowed={'daily','weekly','login','achievement'}
        if groups is not None and (not isinstance(groups,list) or not all(isinstance(g,str) and g in allowed for g in groups)):raise AccountError('bad_request')
        items=[x for x in data['items'] if not x['claimed'] and x['progress']>=x['goal'] and (groups is None or x['group'] in groups)]
    else:
        item=next((x for x in data['items'] if x['key']==m.get('key') and x['period']==m.get('period')),None)
        if not item:raise AccountError('reward_period')
        if item['progress']<item['goal']:raise AccountError('reward_locked')
        items=[item]
    paid=0; claimed_items=[]
    for item in items:
        if c.execute('INSERT INTO tb_progress_claims(account_id,reward_key,period,coins,claimed_at) VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING coins',(uid,item['key'],item['period'],item['coins'],now)).fetchone():
            paid+=item['coins']; claimed_items.append(item)
    if paid:c.execute('UPDATE tb_accounts SET coins=coins+%s WHERE id=%s',(paid,uid))
    return dict(profile=get_profile(c,uid),progression=progression(c,uid,now),paid=paid,claimed_items=claimed_items)

REPLAY_COST=200
REPLAY_RETENTION=7*86400
REPLAY_PURCHASE_RETENTION=30*86400

def cleanup_replays211(c,now):
    # Lock candidates, then recheck rights in a new statement to serialize against purchases.
    rows=c.execute("SELECT id FROM tb_replays WHERE played<=%s AND NOT EXISTS(SELECT 1 FROM tb_replay_rights211 e WHERE e.replay_id=tb_replays.id AND e.expires>%s) ORDER BY played LIMIT 30 FOR UPDATE",(now-REPLAY_RETENTION,now)).fetchall()
    for (rid,) in rows:
        # Preserve old room history too, even when v20.10 only saved a recording.
        missing=c.execute('SELECT account_id FROM tb_replay_members m WHERE replay_id=%s AND NOT EXISTS(SELECT 1 FROM tb_match_snapshots211 s WHERE s.id=m.replay_id AND s.account_id=m.account_id)',(rid,)).fetchall()
        if missing:
            old=c.execute('SELECT played,mode,frames FROM tb_replays WHERE id=%s',(rid,)).fetchone()
            try:
                frames=decode_replay211(old[2]);actors=frames[0].get('actors',[]) if frames else []
                participants=[{k:a[k] for k in ('slot','name','skin','character','kind') if k in a} for a in actors]
            except (ValueError,TypeError,KeyError,zlib.error):participants=[]
            payload=json.dumps(dict(participants=participants,won=None,mode=old[1]),ensure_ascii=False)
            for (uid,) in missing:
                c.execute('INSERT INTO tb_match_snapshots211(id,account_id,played,payload) VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING',(rid,uid,old[0],payload))
        c.execute("DELETE FROM tb_replays WHERE id=%s AND played<=%s AND NOT EXISTS(SELECT 1 FROM tb_replay_rights211 e WHERE e.replay_id=tb_replays.id AND e.expires>%s)",(rid,now-REPLAY_RETENTION,now))

def cleanup_replays():
    with connect() as c:cleanup_replays211(c,int(time.time()))

def save_replay(data):
    frames=json.dumps(data['frames'],separators=(',',':'),ensure_ascii=False)
    if not data['members']:return
    keep_frames=bool(data['frames']) and len(frames.encode())<=4_000_000
    frames='z:'+base64.b64encode(zlib.compress(frames.encode(),6)).decode('ascii')
    with connect() as c:
        if keep_frames:c.execute('INSERT INTO tb_replays(id,played,map,mode,duration,winner,frames) VALUES(%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING',(data['id'],data['played'],data['map'],data['mode'],data['duration'],data['winner'],frames))
        for uid in sorted(set(data['members'])):
            if keep_frames:c.execute('INSERT INTO tb_replay_members(replay_id,account_id) SELECT %s,id FROM tb_accounts WHERE id=%s ON CONFLICT DO NOTHING',(data['id'],uid))
            if uid in data.get('results',{}):
                payload=dict(participants=data.get('participants',[]),won=data['results'][uid],mode=data['mode'])
                c.execute('INSERT INTO tb_match_snapshots211(id,account_id,played,payload) SELECT %s,id,%s,%s FROM tb_accounts WHERE id=%s ON CONFLICT DO NOTHING',(data['id'],data['played'],json.dumps(payload,ensure_ascii=False),uid))

def replay_list(c,uid):
    now=int(time.time())
    rows=c.execute("""SELECT r.id,r.played,r.map,r.mode,r.duration,r.winner,
      CASE WHEN e.expires>%s THEN 1 ELSE 0 END AS purchased,
      CASE WHEN e.expires>%s THEN e.expires ELSE r.played+%s END AS expires
      FROM tb_replays r JOIN tb_replay_members m ON m.replay_id=r.id
      LEFT JOIN tb_replay_rights211 e ON e.account_id=m.account_id AND e.replay_id=r.id
      WHERE m.account_id=%s AND (r.played>%s OR e.expires>%s) ORDER BY r.played DESC,r.id""",(now,now,REPLAY_RETENTION,uid,now-REPLAY_RETENTION,now)).fetchall()
    return [dict(zip(('id','played','map','mode','duration','winner','purchased','expires'),r)) for i,r in enumerate(rows) if i<20 or r[-2]]

def decode_replay211(s):
    return json.loads(zlib.decompress(base64.b64decode(s[2:])) if s.startswith('z:') else s)

def history211(c,uid):
    replays={r['id']:r for r in replay_list(c,uid)}
    snapshots=c.execute('SELECT id,played,payload FROM tb_match_snapshots211 WHERE account_id=%s ORDER BY played DESC,id LIMIT 20',(uid,)).fetchall()
    by_id={rid:dict(id=rid,played=played,**json.loads(payload)) for rid,played,payload in snapshots}
    for rid,r in replays.items():
        if rid not in by_id:
            snap=c.execute('SELECT payload FROM tb_match_snapshots211 WHERE id=%s AND account_id=%s',(rid,uid)).fetchone()
            if snap: by_id[rid]=dict(id=rid,played=r['played'],**json.loads(snap[0]))
            else:
                # Old recordings may still contain the actual appearance, but not reliable account-slot mapping.
                raw=c.execute('SELECT frames FROM tb_replays WHERE id=%s',(rid,)).fetchone()
                frames=decode_replay211(raw[0]) if raw else []
                actors=frames[0].get('actors',[]) if frames else []
                by_id[rid]=dict(id=rid,played=r['played'],mode=r['mode'],won=None,participants=[{k:a[k] for k in ('slot','name','skin','character','kind') if k in a} for a in actors])
        by_id[rid]['replay']=r
    for rid,played,won,ranked,delta in c.execute('SELECT match_id,played,won,ranked,delta FROM tb_match_history WHERE account_id=%s ORDER BY played DESC,match_id LIMIT 20',(uid,)).fetchall():
        if rid in by_id:by_id[rid]['won']=bool(won)
        else:by_id[rid]=dict(id=rid,played=played,won=bool(won),participants=[],mode='match')
        by_id[rid].update(ranked=bool(ranked),delta=delta)
    result=sorted(by_id.values(),key=lambda r:(r['played'],r['id']),reverse=True)
    return [r for i,r in enumerate(result) if i<20 or r.get('replay',{}).get('purchased')]

def replay_view(c,uid,m):
    rid=m.get('id'); nonce=m.get('request_id')
    if not isinstance(rid,str) or not re.fullmatch(r'[a-f0-9]{32}',rid) or not isinstance(nonce,str) or not re.fullmatch(r'[a-f0-9]{32}',nonce):raise AccountError('bad_request')
    p=get_profile(c,uid,lock=True)
    row=c.execute('SELECT r.map,r.duration,r.winner,r.frames,r.played FROM tb_replays r JOIN tb_replay_members m ON m.replay_id=r.id WHERE r.id=%s AND m.account_id=%s FOR UPDATE',(rid,uid)).fetchone()
    if not row:raise AccountError('replay_unavailable')
    now=int(time.time())
    entitlement=c.execute('SELECT expires FROM tb_replay_rights211 WHERE account_id=%s AND replay_id=%s',(uid,rid)).fetchone()
    purchased=bool(entitlement and entitlement[0]>now)
    if not purchased and row[4]+REPLAY_RETENTION<=now:raise AccountError('replay_unavailable')
    old=c.execute('SELECT replay_id FROM tb_replay_views WHERE account_id=%s AND request_id=%s',(uid,nonce)).fetchone()
    if old and old[0]!=rid:raise AccountError('bad_request')
    expires=entitlement[0] if purchased else now+REPLAY_PURCHASE_RETENTION
    if not purchased:
        if p['coins']<REPLAY_COST:raise AccountError('coins')
        c.execute('INSERT INTO tb_replay_views(account_id,request_id,replay_id) VALUES(%s,%s,%s)',(uid,nonce,rid))
        c.execute('INSERT INTO tb_replay_rights211(account_id,replay_id,expires) VALUES(%s,%s,%s) ON CONFLICT(account_id,replay_id) DO UPDATE SET expires=excluded.expires',(uid,rid,expires))
        c.execute('UPDATE tb_accounts SET coins=coins-%s WHERE id=%s',(REPLAY_COST,uid))
    return dict(profile=get_profile(c,uid),replay=dict(id=rid,map=row[0],duration=row[1],winner=row[2],frames=decode_replay211(row[3])),paid=0 if purchased else REPLAY_COST,expires=expires)

def leaderboard(c,uid,m):
    metric=m.get('metric','rating');scope=m.get('scope','all')
    if metric not in ('rating','wins','winrate') or scope not in ('all','friends'):raise AccountError('bad_request')
    order={'rating':'rating DESC,games DESC','wins':'wins DESC,games ASC','winrate':'(1.0*wins/games) DESC,games DESC'}[metric]
    eligible={'rating':'rated>0','wins':'games>0','winrate':'games>=10'}[metric]
    scope_sql='';args=()
    if scope=='friends':
        scope_sql='WHERE a.id=%s OR EXISTS(SELECT 1 FROM tb_friends f WHERE f.accepted=1 AND ((f.lo=%s AND f.hi=a.id) OR (f.hi=%s AND f.lo=a.id)))';args=(uid,uid,uid)
    sql=f'''WITH totals AS (SELECT a.id,a.name,COALESCE(p.rating,1000) AS rating,COALESCE(p.icon,'nige') AS icon,COUNT(h.match_id) AS games,COALESCE(SUM(h.won),0) AS wins,COALESCE(SUM(h.ranked),0) AS rated FROM tb_accounts a LEFT JOIN tb_profiles p ON p.account_id=a.id LEFT JOIN tb_match_history h ON h.account_id=a.id {scope_sql} GROUP BY a.id,a.name,p.rating,p.icon), ranked_rows AS (SELECT *,ROW_NUMBER() OVER(ORDER BY {order},id ASC) AS pos FROM totals WHERE {eligible}) SELECT id,name,rating,games,wins,rated,pos,icon FROM ranked_rows WHERE pos<=50 OR id=%s ORDER BY pos'''
    rows=[dict(zip(('id','name','rating','games','wins','ranked','position','icon'),r)) for r in c.execute(sql,args+(uid,)).fetchall()]
    return dict(rows=[r for r in rows if r['position']<=50],own=next((r for r in rows if r['id']==uid),None),metric=metric,scope=scope)


def leaderboards212(c,uid):
    """Aggregate once per scope, then rank using identical eligibility and tie-breaks."""
    boards={}
    metrics={'rating':('rating DESC,games DESC','rated>0'),'wins':('wins DESC,games ASC','games>0'),'winrate':('(1.0*wins/games) DESC,games DESC','games>=10')}
    for scope in ('all','friends'):
        scope_sql='';args=()
        if scope=='friends':
            scope_sql='WHERE a.id=%s OR EXISTS(SELECT 1 FROM tb_friends f WHERE f.accepted=1 AND ((f.lo=%s AND f.hi=a.id) OR (f.hi=%s AND f.lo=a.id)))';args=(uid,uid,uid)
        totals=f"SELECT a.id,a.name,COALESCE(p.rating,1000) AS rating,COALESCE(p.icon,'nige') AS icon,COUNT(h.match_id) AS games,COALESCE(SUM(h.won),0) AS wins,COALESCE(SUM(h.ranked),0) AS rated FROM tb_accounts a LEFT JOIN tb_profiles p ON p.account_id=a.id LEFT JOIN tb_match_history h ON h.account_id=a.id {scope_sql} GROUP BY a.id,a.name,p.rating,p.icon"
        parts=[]
        for metric,(order,eligible) in metrics.items():
            parts.append(f"SELECT '{metric}' AS metric,id,name,rating,games,wins,rated,pos,icon FROM (SELECT *,ROW_NUMBER() OVER(ORDER BY {order},id ASC) AS pos FROM totals WHERE {eligible}) AS ranked_{metric} WHERE pos<=50 OR id=%s")
        rows=c.execute('WITH totals AS ('+totals+') '+' UNION ALL '.join(parts)+' ORDER BY metric,pos',args+(uid,uid,uid)).fetchall()
        for metric in metrics:
            rr=[dict(zip(('id','name','rating','games','wins','ranked','position','icon'),r[1:])) for r in rows if r[0]==metric]
            boards[scope+':'+metric]=dict(rows=[r for r in rr if r['position']<=50],own=next((r for r in rr if r['id']==uid),None),metric=metric,scope=scope)
    return boards

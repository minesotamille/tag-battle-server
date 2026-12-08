"""Persistent v18 account store. No connection string or password is logged."""
import os, time, json, hashlib, secrets, re, hmac, unicodedata

PRICES={f'skin_{r}_{k}':(r,p) for r,ks in [('runner',('border','racing','twilight','galaxy')),('oni',('border','racing','sunset','nova'))] for k,p in zip(ks,(800,1200,2000,5000))}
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
'''CREATE INDEX IF NOT EXISTS tb_history_user ON tb_match_history(account_id,played)''')
class AccountError(Exception): pass

def connect():
    url=os.environ.get('DATABASE_URL')
    if not url: raise AccountError('db_unavailable')
    import psycopg
    return psycopg.connect(url,connect_timeout=10,options='-c statement_timeout=10000 -c lock_timeout=5000')

def init():
    with connect() as c:
        for sql in SCHEMA: c.execute(sql)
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
    rows=c.execute('SELECT played,role,won,points,ranked,delta,map FROM tb_match_history WHERE account_id=%s ORDER BY played DESC,match_id DESC LIMIT 20',(uid,)).fetchall()
    return dict(id=uid,name=p['name'],icon=row[0],title=row[1],bio=row[2],rating=row[3],games=games,wins=wins,ranked=ranked,history=[dict(zip(('played','role','won','points','ranked','delta','map'),r)) for r in rows])

def save_public(c,uid,m):
    icon=m.get('icon');title=m.get('title');bio=m.get('bio')
    if icon not in ('nige','oni','neutral17') or title not in ('','rookie','runner','oni') or not isinstance(bio,str) or len(bio)>100 or any(unicodedata.category(ch).startswith('C') for ch in bio):raise AccountError('profile_invalid')
    c.execute('INSERT INTO tb_profiles(account_id,icon,title,bio) VALUES(%s,%s,%s,%s) ON CONFLICT(account_id) DO UPDATE SET icon=excluded.icon,title=excluded.title,bio=excluded.bio',(uid,icon,title,bio))
    return public_profile(c,uid)

def rating(c,uid):
    row=c.execute('SELECT rating FROM tb_profiles WHERE account_id=%s',(uid,)).fetchone()
    return row[0] if row else 1000

def profile(row):
    return dict(id=row[0],name=row[1],coins=row[2],owned=json.loads(row[3]),equipped=json.loads(row[4]))

def get_profile(c,uid,lock=False):
    row=c.execute('SELECT id,name,coins,owned,equipped FROM tb_accounts WHERE id=%s'+(' FOR UPDATE' if lock else ''),(uid,)).fetchone()
    if not row: raise AccountError('auth_required')
    return profile(row)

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
    owned=m.get('owned',[]); owned=sorted({x for x in owned if isinstance(x,str) and x in PRICES}) if isinstance(owned,list) else []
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
        if action=='public_profile':return dict(public=public_profile(c,uid))
        if action=='save_public':return dict(public=save_public(c,uid,m))
        if action=='rating':return dict(rating=rating(c,uid))
        if action=='rename':
            n=name(m.get('name'));reserve_name(c,uid,n);c.execute('UPDATE tb_accounts SET name=%s WHERE id=%s',(n,uid))
        elif action in ('buy','equip'):
            skin=m.get('skin'); role=m.get('role')
            if not isinstance(skin,str) or not isinstance(role,str) or role not in DEFAULT or (skin!=DEFAULT[role] and (skin not in PRICES or PRICES[skin][0]!=role)): raise AccountError('skin')
            if skin!=DEFAULT[role] and skin not in p['owned']:
                if action!='buy': raise AccountError('skin')
                price=PRICES[skin][1]
                if p['coins']<price: raise AccountError('coins')
                p['coins']-=price; p['owned'].append(skin)
            p['equipped'][role]=skin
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
            if records and slot in records:
                v=records[slot];get_profile(c,uid,lock=True);old=rating(c,uid);delta=max(0,old+(25 if v['won'] else -25))-old if v['ranked'] else 0
                if c.execute('INSERT INTO tb_match_history(match_id,account_id,played,role,won,points,ranked,delta,map) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING match_id',(match_id,uid,v['played'],v['role'],int(v['won']),coins,int(v['ranked']),delta,v['map'])).fetchone() and v['ranked']:
                    c.execute('INSERT INTO tb_profiles(account_id,rating) VALUES(%s,%s) ON CONFLICT(account_id) DO UPDATE SET rating=excluded.rating',(uid,old+delta))
            p=get_profile(c,uid)
            actual=c.execute('SELECT coins FROM tb_rewards WHERE match_id=%s AND account_id=%s',(match_id,uid)).fetchone()[0]
            row=c.execute('SELECT delta,ranked FROM tb_match_history WHERE match_id=%s AND account_id=%s',(match_id,uid)).fetchone() if records else None
            result[slot]=dict(id=match_id,coins=actual,balance=p['coins'],account=uid,rating=rating(c,uid),delta=row[0] if row else 0,rated=bool(row and row[1]))
    return result

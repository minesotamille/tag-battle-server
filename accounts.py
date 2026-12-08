"""Persistent v18 account store. No connection string or password is logged."""
import os, time, json, hashlib, secrets, re, hmac

PRICES={f'skin_{r}_{k}':(r,p) for r,ks in [('runner',('border','racing','twilight','galaxy')),('oni',('border','racing','sunset','nova'))] for k,p in zip(ks,(800,1200,2000,5000))}
DEFAULT={'runner':'nige','oni':'oni'}
SCHEMA=(
'''CREATE TABLE IF NOT EXISTS tb_accounts (id TEXT PRIMARY KEY, name TEXT NOT NULL, password TEXT NOT NULL, recovery TEXT NOT NULL, coins BIGINT NOT NULL CHECK(coins>=0), owned TEXT NOT NULL, equipped TEXT NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS tb_sessions (token TEXT PRIMARY KEY, account_id TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, expires BIGINT NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS tb_migrations (device TEXT PRIMARY KEY, account_id TEXT NOT NULL REFERENCES tb_accounts(id))''',
'''CREATE TABLE IF NOT EXISTS tb_rewards (match_id TEXT NOT NULL, account_id TEXT NOT NULL REFERENCES tb_accounts(id), coins BIGINT NOT NULL CHECK(coins>=0), PRIMARY KEY(match_id,account_id))''',
'''CREATE INDEX IF NOT EXISTS tb_sessions_account ON tb_sessions(account_id)''')
class AccountError(Exception): pass

def connect():
    url=os.environ.get('DATABASE_URL')
    if not url: raise AccountError('db_unavailable')
    import psycopg
    return psycopg.connect(url,connect_timeout=10,options='-c statement_timeout=10000 -c lock_timeout=5000')

def init():
    with connect() as c:
        for sql in SCHEMA: c.execute(sql)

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
    s=''.join(c for c in s if not(ord(c)<32 or 127<=ord(c)<=159 or 0x202a<=ord(c)<=0x202e or 0x2066<=ord(c)<=0x2069 or 0xd800<=ord(c)<=0xdfff)).strip()
    if not 1<=len(s)<=16: raise AccountError('name')
    return s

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
            imported=False
            if device and c.execute('INSERT INTO tb_migrations(device,account_id) VALUES(%s,%s) ON CONFLICT DO NOTHING RETURNING device',(device,uid)).fetchone():
                c.execute('UPDATE tb_accounts SET coins=%s,owned=%s,equipped=%s WHERE id=%s',(coins,json.dumps(owned),json.dumps(equipped),uid)); imported=True
            return dict(profile=get_profile(c,uid),token=session(c,uid),recovery=recovery,imported=imported)
    if action in ('login','recover'):
        uid=m.get('id')
        if not isinstance(uid,str) or not re.fullmatch(r'[0-9]{8}',uid): raise AccountError('credentials')
        with connect() as c:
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
        if action=='rename': c.execute('UPDATE tb_accounts SET name=%s WHERE id=%s',(name(m.get('name')),uid))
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

def award(match_id,awards):
    """Server-only inputs. Atomic and idempotent, also after uncertain commit."""
    result={}
    with connect() as c:
        for slot,uid,coins in sorted(awards,key=lambda v:v[1]):
            if c.execute('INSERT INTO tb_rewards(match_id,account_id,coins) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING RETURNING coins',(match_id,uid,coins)).fetchone():
                c.execute('UPDATE tb_accounts SET coins=coins+%s WHERE id=%s',(coins,uid))
            p=get_profile(c,uid)
            actual=c.execute('SELECT coins FROM tb_rewards WHERE match_id=%s AND account_id=%s',(match_id,uid)).fetchone()[0]
            result[slot]=dict(id=match_id,coins=actual,balance=p['coins'],account=uid)
    return result

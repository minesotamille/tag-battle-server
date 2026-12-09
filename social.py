"""v18.1 authenticated social features. All writes are server-side."""
import time, re, secrets
import accounts

SCHEMA=(
'''CREATE TABLE IF NOT EXISTS tb_friends (lo TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, hi TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, requester TEXT NOT NULL, accepted INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(lo,hi), CHECK(lo<hi), CHECK(requester=lo OR requester=hi))''',
'''CREATE TABLE IF NOT EXISTS tb_chat (id TEXT PRIMARY KEY, sender TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, recipient TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, body TEXT NOT NULL, sent BIGINT NOT NULL, seen INTEGER NOT NULL DEFAULT 0)''',
'''CREATE INDEX IF NOT EXISTS tb_chat_recipient ON tb_chat(recipient,sender,sent)''',
'''CREATE INDEX IF NOT EXISTS tb_chat_sender ON tb_chat(sender,sent)''',
'''CREATE TABLE IF NOT EXISTS tb_invites (id TEXT PRIMARY KEY, sender TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, recipient TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, room TEXT NOT NULL, instance TEXT NOT NULL, expires BIGINT NOT NULL, UNIQUE(sender,recipient,instance))''',
'''CREATE INDEX IF NOT EXISTS tb_invites_recipient ON tb_invites(recipient,expires)''',
'''CREATE TABLE IF NOT EXISTS tb_presence (account_id TEXT PRIMARY KEY REFERENCES tb_accounts(id) ON DELETE CASCADE, seen BIGINT NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS tb_parties (id TEXT PRIMARY KEY, leader TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE)''',
'''CREATE TABLE IF NOT EXISTS tb_party_members (account_id TEXT PRIMARY KEY REFERENCES tb_accounts(id) ON DELETE CASCADE, party TEXT NOT NULL REFERENCES tb_parties(id) ON DELETE CASCADE)''',
'''CREATE TABLE IF NOT EXISTS tb_party_invites (id TEXT PRIMARY KEY, party TEXT NOT NULL REFERENCES tb_parties(id) ON DELETE CASCADE, recipient TEXT NOT NULL REFERENCES tb_accounts(id) ON DELETE CASCADE, expires BIGINT NOT NULL, UNIQUE(party,recipient))''',
'''CREATE TABLE IF NOT EXISTS tb_party_lock (id INTEGER PRIMARY KEY)''')

def init():
    with accounts.connect() as c:
        for sql in SCHEMA: c.execute(sql)
        c.execute('INSERT INTO tb_party_lock(id) VALUES(1) ON CONFLICT DO NOTHING')

def fail(s): raise accounts.AccountError(s)
def target_id(v):
    if not isinstance(v,str) or not re.fullmatch(r'[0-9]{8}',v): fail('friend_id')
    return v

def pair(c,uid,other,lock=False):
    other=target_id(other)
    if other==uid: fail('self_friend')
    lo,hi=sorted((uid,other))
    if lock:
        # Serialize changes to any relationship and per-user send limits.
        for x in (lo,hi): accounts.get_profile(c,x,lock=True)
    row=c.execute('SELECT requester,accepted FROM tb_friends WHERE lo=%s AND hi=%s',(lo,hi)).fetchone()
    return lo,hi,row

def require_friend(row):
    if not row or not row[1]: fail('not_friend')

def list_state(c,uid,now):
    rows=c.execute('''SELECT a.id,a.name,f.requester,f.accepted,p.seen,COALESCE(pr.icon,'nige') FROM tb_friends f JOIN tb_accounts a ON a.id=CASE WHEN f.lo=%s THEN f.hi ELSE f.lo END LEFT JOIN tb_presence p ON p.account_id=a.id LEFT JOIN tb_profiles pr ON pr.account_id=a.id WHERE f.lo=%s OR f.hi=%s ORDER BY a.name,a.id''',(uid,uid,uid)).fetchall()
    unread=dict(c.execute('SELECT sender,COUNT(*) FROM tb_chat WHERE recipient=%s AND seen=0 GROUP BY sender',(uid,)).fetchall())
    friends=[]; incoming=[]; outgoing=[]
    for x,n,requester,accepted,seen,icon in rows:
        v=dict(id=x,name=n,icon=icon)
        if accepted: friends.append(dict(**v,online=bool(seen and seen>=now-35),unread=unread.get(x,0)))
        elif requester==uid: outgoing.append(v)
        else: incoming.append(v)
    invites=[dict(id=i,sender=s,name=n,expires=e) for i,s,n,e in c.execute('''SELECT i.id,i.sender,a.name,i.expires FROM tb_invites i JOIN tb_accounts a ON a.id=i.sender WHERE i.recipient=%s AND i.expires>%s ORDER BY i.expires DESC LIMIT 100''',(uid,now)).fetchall()]
    return dict(friends=friends,incoming=incoming,outgoing=outgoing,invites=invites,username=accounts.get_profile(c,uid)['name'],**party_state(c,uid,now))

def request(m,room=None):
    action=m.get('action'); now=int(time.time())
    with accounts.connect() as c:
        uid=accounts.auth(c,m.get('token'))
        if action=='social_list':
            c.execute('INSERT INTO tb_presence(account_id,seen) VALUES(%s,%s) ON CONFLICT(account_id) DO UPDATE SET seen=excluded.seen',(uid,now))
            return dict(list_state(c,uid,now),_uid=uid)
        if action.startswith('social_party_'):
            return party_request(c,uid,m,now,room)
        if action=='social_search':
            other=accounts.resolve(c,m.get('id'))
            if not other:fail('friend_missing')
            lo,hi,row=pair(c,uid,other)
            a=c.execute('SELECT name FROM tb_accounts WHERE id=%s',(other,)).fetchone()
            if not a: fail('friend_missing')
            return dict(player=dict(id=other,name=a[0],status='friend' if row and row[1] else 'sent' if row and row[0]==uid else 'received' if row else 'none'))
        if action=='social_profile':
            other=target_id(m.get('id'));lo,hi,row=pair(c,uid,other);require_friend(row)
            return dict(public=accounts.public_profile(c,other))
        if action in ('social_request','social_accept','social_remove','social_chat','social_send','social_invite'):
            other=target_id(m.get('id'));lo,hi,row=pair(c,uid,other,lock=True)
            if action=='social_request':
                if row: fail('already_friend_request')
                for x in (uid,other):
                    if c.execute('SELECT COUNT(*) FROM tb_friends WHERE lo=%s OR hi=%s',(x,x)).fetchone()[0]>=100: fail('friend_limit')
                c.execute('INSERT INTO tb_friends(lo,hi,requester) VALUES(%s,%s,%s)',(lo,hi,uid))
            elif action=='social_accept':
                if not row or row[1] or row[0]==uid: fail('request_missing')
                c.execute('UPDATE tb_friends SET accepted=1 WHERE lo=%s AND hi=%s',(lo,hi))
            elif action=='social_remove':
                if not row: fail('request_missing')
                c.execute('DELETE FROM tb_friends WHERE lo=%s AND hi=%s',(lo,hi))
                for table in ('tb_chat','tb_invites'):
                    c.execute(f'DELETE FROM {table} WHERE (sender=%s AND recipient=%s) OR (sender=%s AND recipient=%s)',(uid,other,other,uid))
            elif action in ('social_chat','social_send'):
                require_friend(row)
                if action=='social_send':
                    body=m.get('body')
                    if not isinstance(body,str) or not 1<=len(body.strip())<=200 or any(ord(ch)<32 or 127<=ord(ch)<=159 or 0xd800<=ord(ch)<=0xdfff for ch in body): fail('chat_length')
                    if c.execute('SELECT COUNT(*) FROM tb_chat WHERE sender=%s AND sent>=%s',(uid,(now-60)*1000)).fetchone()[0]>=30: fail('rate_limit')
                    c.execute('INSERT INTO tb_chat(id,sender,recipient,body,sent) VALUES(%s,%s,%s,%s,%s)',(secrets.token_hex(16),uid,other,body.strip(),int(time.time()*1000)))
                c.execute('UPDATE tb_chat SET seen=1 WHERE sender=%s AND recipient=%s AND seen=0',(other,uid))
                rows=c.execute('SELECT id,sender,body,sent FROM tb_chat WHERE (sender=%s AND recipient=%s) OR (sender=%s AND recipient=%s) ORDER BY sent DESC,id DESC LIMIT 100',(uid,other,other,uid)).fetchall()
                return dict(messages=[dict(id=i,sender=s,body=b,sent=t) for i,s,b,t in reversed(rows)])
            elif action=='social_invite':
                require_friend(row)
                if not room or room['uid']!=uid: fail('room_unavailable')
                c.execute('DELETE FROM tb_invites WHERE expires<=%s AND (sender=%s OR recipient=%s)',(now,uid,uid))
                if c.execute('SELECT COUNT(*) FROM tb_invites WHERE sender=%s',(uid,)).fetchone()[0]>=100: fail('rate_limit')
                c.execute('INSERT INTO tb_invites(id,sender,recipient,room,instance,expires) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(sender,recipient,instance) DO UPDATE SET expires=excluded.expires',(secrets.token_hex(16),uid,other,room['code'],room['instance'],now+180))
            return list_state(c,uid,now)
        if action in ('social_invite_accept','social_invite_decline'):
            iid=m.get('invite')
            if not isinstance(iid,str) or not re.fullmatch('[0-9a-f]{32}',iid): fail('invite_missing')
            r=c.execute('SELECT sender,room,instance,expires FROM tb_invites WHERE id=%s AND recipient=%s',(iid,uid)).fetchone()
            if not r: fail('invite_missing')
            other,code,instance,expires=r
            lo,hi,rel=pair(c,uid,other,lock=True);require_friend(rel)
            if not c.execute('DELETE FROM tb_invites WHERE id=%s AND recipient=%s RETURNING id',(iid,uid)).fetchone(): fail('invite_missing')
            if action=='social_invite_decline': return list_state(c,uid,now)
            if expires<=now: return dict(expired=True)
            return dict(code=code,instance=instance,sender=other,uid=uid)
        fail('bad_request')

# Party membership is separate from a match/room and persists across reconnects.
def party_info(c,uid):
    row=c.execute('SELECT p.id,p.leader FROM tb_parties p JOIN tb_party_members m ON p.id=m.party WHERE m.account_id=%s',(uid,)).fetchone()
    return row

def party_state(c,uid,now):
    p=party_info(c,uid);group=None
    if p:
        members=[dict(id=i,name=n,online=bool(t and t>=now-35)) for i,n,t in c.execute('SELECT a.id,a.name,s.seen FROM tb_party_members m JOIN tb_accounts a ON a.id=m.account_id LEFT JOIN tb_presence s ON s.account_id=a.id WHERE m.party=%s ORDER BY a.id',(p[0],)).fetchall()]
        group=dict(id=p[0],leader=p[1],members=members)
    invitations=[dict(id=i,name=n,expires=e) for i,n,e in c.execute('SELECT i.id,a.name,i.expires FROM tb_party_invites i JOIN tb_parties p ON p.id=i.party JOIN tb_accounts a ON a.id=p.leader WHERE i.recipient=%s AND i.expires>%s ORDER BY i.expires DESC LIMIT 100',(uid,now)).fetchall()]
    return dict(party=group,partyInvites=invitations)

def party_request(c,uid,m,now,room):
    # Serialize short party writes to avoid double joins or exceeding capacity.
    c.execute('SELECT id FROM tb_party_lock WHERE id=1 FOR UPDATE').fetchone()
    c.execute('DELETE FROM tb_party_invites WHERE expires<=%s',(now,))
    action=m['action'];p=party_info(c,uid)
    if action=='social_party_create':
        if p:fail('party_exists')
        pid=secrets.token_hex(16);c.execute('INSERT INTO tb_parties(id,leader) VALUES(%s,%s)',(pid,uid));c.execute('INSERT INTO tb_party_members(account_id,party) VALUES(%s,%s)',(uid,pid))
    elif action=='social_party_leave':
        if not p:fail('party_missing')
        if p[1]==uid:c.execute('DELETE FROM tb_parties WHERE id=%s',(p[0],))
        else:c.execute('DELETE FROM tb_party_members WHERE account_id=%s',(uid,))
    elif action=='social_party_invite':
        if not p or p[1]!=uid:fail('party_leader')
        other=target_id(m.get('id'));_,_,rel=pair(c,uid,other);require_friend(rel)
        if party_info(c,other):fail('party_exists')
        if c.execute('SELECT COUNT(*) FROM tb_party_members WHERE party=%s',(p[0],)).fetchone()[0]>=4:fail('party_full')
        c.execute('INSERT INTO tb_party_invites(id,party,recipient,expires) VALUES(%s,%s,%s,%s) ON CONFLICT(party,recipient) DO UPDATE SET expires=excluded.expires',(secrets.token_hex(16),p[0],other,now+180))
    elif action in ('social_party_accept','social_party_decline'):
        iid=m.get('invite')
        if not isinstance(iid,str) or not re.fullmatch('[0-9a-f]{32}',iid):fail('invite_missing')
        row=c.execute('SELECT i.party,p.leader FROM tb_party_invites i JOIN tb_parties p ON p.id=i.party WHERE i.id=%s AND i.recipient=%s AND i.expires>%s',(iid,uid,now)).fetchone()
        if not row:fail('invite_missing')
        if action=='social_party_accept':
            if p:fail('party_exists')
            _,_,rel=pair(c,uid,row[1]);require_friend(rel)
            if c.execute('SELECT COUNT(*) FROM tb_party_members WHERE party=%s',(row[0],)).fetchone()[0]>=4:fail('party_full')
            c.execute('INSERT INTO tb_party_members(account_id,party) VALUES(%s,%s)',(uid,row[0]));c.execute('DELETE FROM tb_party_invites WHERE recipient=%s',(uid,))
        else:c.execute('DELETE FROM tb_party_invites WHERE id=%s',(iid,))
    elif action=='social_party_kick':
        if not p or p[1]!=uid:fail('party_leader')
        other=target_id(m.get('id'))
        if other==uid:fail('self_friend')
        c.execute('DELETE FROM tb_party_members WHERE account_id=%s AND party=%s',(other,p[0]))
    elif action=='social_party_room':
        if not p or p[1]!=uid:fail('party_leader')
        if not room or room['uid']!=uid:fail('room_unavailable')
        others=[i for (i,) in c.execute('SELECT account_id FROM tb_party_members WHERE party=%s AND account_id<>%s',(p[0],uid)).fetchall() if i not in room.get('members',[])]
        if len(others)>room['free']:fail('room_unavailable')
        # Party invitations may only be sent to members who are still friends of the leader.
        for other in others:
            _,_,rel=pair(c,uid,other);require_friend(rel)
            c.execute('INSERT INTO tb_invites(id,sender,recipient,room,instance,expires) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(sender,recipient,instance) DO UPDATE SET expires=excluded.expires',(secrets.token_hex(16),uid,other,room['code'],room['instance'],now+180))
    else:fail('bad_request')
    return list_state(c,uid,now)

# Called by the authenticated spectator endpoint. Only accepted friends may watch.
def watch_identity(token,other):
    with accounts.connect() as c:
        uid=accounts.auth(c,token);_,_,rel=pair(c,uid,other);require_friend(rel)
        return uid


def party_entry(token):
    with accounts.connect() as c:
        uid=accounts.auth(c,token)
        p=party_info(c,uid)
        ids=[i for (i,) in c.execute('SELECT account_id FROM tb_party_members WHERE party=%s ORDER BY account_id',(p[0],)).fetchall()] if p else [uid]
        return dict(leader=p[1] if p else uid,members=[dict(accounts.get_profile(c,i),rating=accounts.rating(c,i)) for i in ids])

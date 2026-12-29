import asyncio, time, tempfile, pathlib, sys, json
from datetime import datetime, timezone
from decimal import Decimal as D
import main as m
# No network, credentials, or FastAPI lifespan: all exchange calls are fake.
S='ZEC-USD_UM_XPERP-310530'
class Fake:
    def __init__(self,pos=0,mode='ok',max_order=1000):
        self.symbol=S; self.step=D(1); self.minimum=D(1); self.maximum=D(max_order)
        self.pos=D(pos); self.mode=mode; self.sent=[]; self.orders={}; self.pending_rows=[]; self.settle_ccy='USD'; self.init_count=0
    async def initialize(self): self.init_count+=1
    async def position(self): return self.pos
    async def pending(self): return self.pending_rows
    async def submit(self,a):
        self.sent.append(dict(a)); oid=str(100+len(self.sent)); sz=D(a['size']);
        if self.mode=='timeout': raise TimeoutError('synthetic timeout')
        if self.mode=='reject': return {'code':'1','data':[{'sCode':'51000','sMsg':'synthetic rejection'}]}
        self.pos += sz if a['side']=='buy' else -sz
        self.orders[a['cid']]={'ordId':oid,'clOrdId':a['cid'],'instId':S,'state':'filled','accFillSz':str(sz),'sz':str(sz),'side':a['side'],'pnl':'0','fee':'0','feeCcy':'USDC','tdMode':'isolated','posSide':'net','ordType':'market','reduceOnly':a['reduce'],'cTime':str(int(a['created']*1000))}
        return {'code':'0','data':[{'sCode':'0','ordId':oid}]}
    async def order(self,cid):
        if cid not in self.orders: raise m.MissingOrder('51603')
        return self.orders[cid]
    async def resolve_missing(self,a): raise m.ExchangeError('synthetic missing')
    async def cancel(self,cid): raise AssertionError('unexpected cancel')
def sig(target, prev, mul=1, ts=None, id='s',price=False, interval='1'):
    target=D(target);prev=D(prev)
    side=lambda x:'long' if x>0 else 'short' if x<0 else 'flat'
    data={'id':id,'action':'buy' if target>prev else 'sell','marketPosition':side(target),'prevMarketPosition':side(prev),'amount':str(abs(target-prev)),'targetPositionSize':str(abs(target)),'prevPositionSize':str(abs(prev)),'instId':S,'time':datetime.fromtimestamp(ts or time.time(),timezone.utc).isoformat(),'price':'100','qtyMultiplier':mul,'barTime':datetime.now(timezone.utc).isoformat(),'interval':interval}
    if price:data['strategyPrice']='101'
    return m.normalize(data,'')
def eng(pos=0,mode='ok',max_order=1000,path=':memory:'):
    s=m.Store(path,'audit');x=Fake(pos,mode,max_order);e=m.Engine(s,x);return s,x,e
async def test_manual_scalein():
    s,x,e=eng(84);s.accept(sig(0,42));await e.tick();assert x.sent[0]['size']=='84' and x.sent[0]['reduce'];await e.tick();await e.tick();assert x.pos==0 and s.state['version']==s.state['done']
async def test_manual_flat():
    s,x,e=eng(0);s.accept(sig(0,42));await e.tick();assert not x.sent and s.state['done']==s.state['version']
async def test_reversal():
    s,x,e=eng(42);s.accept(sig(-20,42));await e.tick();assert x.sent[0]['reduce'] and x.sent[0]['size']=='42' and x.pos==0;await e.tick();assert len(x.sent)==1;await e.tick();assert not x.sent[1]['reduce'] and x.sent[1]['size']=='20' and x.pos==-20
async def test_stale_entry():
    s,x,e=eng();s.accept(sig(42,0,ts=time.time()-70));await e.tick();assert not x.sent and s.state['status']=='entry_expired'
async def test_stale_exit():
    s,x,e=eng(42);s.accept(sig(0,42,ts=time.time()-70));await e.tick();assert x.sent[0]['reduce'] and x.sent[0]['size']=='42'
async def test_pending_order():
    s,x,e=eng();x.pending_rows=[{'order':'untracked'}];s.accept(sig(42,0));try_fail=False
    try:await e.tick()
    except m.ExchangeError:try_fail=True
    assert try_fail and not x.sent
async def test_timeout_unknown():
    s,x,e=eng(mode='timeout');s.accept(sig(42,0))
    try:await e.tick()
    except TimeoutError:pass
    assert s.state['active'] and len(x.sent)==1
    try:await e.tick()
    except m.ExchangeError:pass
    assert s.state['active'] and len(x.sent)==1
async def test_definite_rejected_exit_hold():
    s,x,e=eng(42,mode='reject');s.accept(sig(0,42))
    try:await e.tick()
    except m.ExchangeError:pass
    assert s.state['active'] is None and s.state['done']==s.state['version'] and x.pos==42
    await e.tick();assert len(x.sent)==1
async def test_partial_source_reduction_no_add():
    s,x,e=eng(10);s.accept(sig(20,40));await e.tick();assert not x.sent and s.state['status']=='exit_review'
async def test_position_changed_during_fill():
    s,x,e=eng();s.accept(sig(42,0));await e.tick();x.pos+=D(10);await e.tick();assert s.state['active'] and s.state['status']=='waiting_position_confirmation';await e.tick();assert len(x.sent)==1
async def test_same_symbol_last_wins():
    s,x,e=eng();t=time.time();s.accept(sig(1,0,50,ts=t,id='2h',interval='120'));s.accept(sig(-1,0,100,ts=t+0.01,id='1m',interval='1'));assert s.state['signal']['target']=='-100' and s.state['signal']['interval']=='1';await e.tick();assert x.sent[0]['size']=='100' and x.sent[0]['side']=='sell'
async def test_position_cap_per_order_only():
    s,x,e=eng(max_order=100);s.accept(sig(250,0));await e.tick();assert x.pos==100;await e.tick();await e.tick();assert x.pos==200;await e.tick();await e.tick();assert x.pos==250 and [a['size'] for a in x.sent]==['100','100','50']
async def test_idempotence_and_late():
    s,x,e=eng();t=time.time();a=sig(42,0,ts=t);assert s.accept(a)=='queued';assert s.accept(a)=='duplicate';assert s.accept(sig(30,0,ts=t-1,id='old'))=='ignored_older_signal';await e.tick();await e.tick();await e.tick();assert len(x.sent)==1
async def test_price_metadata():
    t=time.time();a=sig(1,0,50,ts=t);b=sig(1,0,50,ts=t,price=True);assert a['event']==b['event'] and a['target']==b['target']=='50' and b['tvOrderPx']=='101' and a['tvOrderPx'] is None
async def test_persistent_store_reopen():
    with tempfile.TemporaryDirectory() as d:
        path=str(pathlib.Path(d)/'state.db');s,x,e=eng(mode='timeout',path=path);a=sig(42,0);s.accept(a)
        try:await e.tick()
        except TimeoutError:pass
        cid=s.state['active']['cid'];s.db.close();s2=m.Store(path,'audit');assert s2.state['active']['cid']==cid and s2.accept(a)=='duplicate';s2.db.close()
async def test_legacy_standalone_burst_reproduced():
    count=0
    class Sim(m.OKX):
        async def get(self,path,**params):
            nonlocal count
            assert path=='/api/v5/account/config';count+=1
            if count>5:raise m.ExchangeError('synthetic rate limit')
            return [{'posMode':'net_mode'}]
        async def call(self,method,path,payload=None,params=None):
            assert method=='GET' and path=='/api/v5/public/instruments'
            return {'code':'0','data':[{'instId':self.symbol,'lotSz':'1','minSz':'1','maxMktSz':'100','settleCcy':'USD'}]}
    exchanges=[Sim(None,'','', '', '1','',f'FAKE-{i}','FUTURES') for i in range(10)]
    results=await asyncio.gather(*(x.initialize() for x in exchanges),return_exceptions=True)
    assert count==10 and sum(isinstance(x,Exception) for x in results)==5


import unittest
class G33Regression(unittest.IsolatedAsyncioTestCase):
    pass

def _wrap(fn):
    async def run(self):
        await fn()
    return run

for _name, _fn in list(globals().items()):
    if _name.startswith('test_') and callable(_fn):
        setattr(G33Regression, _name, _wrap(_fn))

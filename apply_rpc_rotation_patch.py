from pathlib import Path
p=Path('/home/ubuntu/starfund/bttcoin.py')
s=p.read_text()
orig=s
old='''class RpcNet:
    def __init__(self, rpc_url, sender_url="", sender_key="", jito_url=""):
        self.rpc_url = rpc_url
        self.sender_url = sender_url
        self.sender_key = sender_key
        self.jito_url = jito_url
        self.ctx = ssl.create_default_context()
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=8)
        self.snet = S.Net(rpc_url, sender_url, sender_key, jito_url) if sender_url else None
        if self.snet:
            self.snet.load_jito_tips()
        self._bh_cache = None
        self._bh_ts = 0.0
        self._bh_lock = threading.Lock()

    def rpc(self, method, params):
        req = urllib.request.Request(
            self.rpc_url,
            data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
            headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=12, context=self.ctx) as r:
            j = json.loads(r.read())
        if j.get("error"):
            raise RuntimeError(str(j["error"])[:240])
        return j.get("result")'''
new='''class RpcNet:
    def __init__(self, rpc_url, sender_url="", sender_key="", jito_url=""):
        # rpc_url puo' essere una lista comma-separated di endpoint gratuiti.
        # Se uno risponde 429/403/5xx, ruotiamo sul successivo: indispensabile per il paper senza Triton.
        self.rpc_urls = [x.strip() for x in str(rpc_url or "").split(",") if x.strip()]
        if not self.rpc_urls:
            self.rpc_urls = [rpc_url]
        self.rpc_url = self.rpc_urls[0]
        self._rpc_i = 0
        self._rpc_i_lock = threading.Lock()
        self.sender_url = sender_url
        self.sender_key = sender_key
        self.jito_url = jito_url
        self.ctx = ssl.create_default_context()
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=8)
        self.snet = S.Net(self.rpc_urls[0], sender_url, sender_key, jito_url) if sender_url else None
        if self.snet:
            self.snet.load_jito_tips()
        self._bh_cache = None
        self._bh_ts = 0.0
        self._bh_lock = threading.Lock()

    def rpc(self, method, params):
        last_err = None
        n = len(self.rpc_urls)
        with self._rpc_i_lock:
            start_idx = self._rpc_i
        for attempt in range(n):
            idx = (start_idx + attempt) % n
            url = self.rpc_urls[idx]
            try:
                req = urllib.request.Request(
                    url,
                    data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
                    headers={"Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=12, context=self.ctx) as r:
                    j = json.loads(r.read())
                if j.get("error"):
                    raise RuntimeError(str(j["error"])[:240])
                return j.get("result")
            except Exception as e:
                last_err = e
                with self._rpc_i_lock:
                    if idx == self._rpc_i:
                        self._rpc_i = (self._rpc_i + 1) % n
                continue
        raise last_err'''
if old in s:
    s=s.replace(old,new,1)
elif 'self.rpc_urls' not in s:
    raise SystemExit('missing RpcNet anchor')
if s==orig:
    print('rpc rotation patch already applied')
else:
    p.write_text(s)
    print('rpc rotation patch applied')

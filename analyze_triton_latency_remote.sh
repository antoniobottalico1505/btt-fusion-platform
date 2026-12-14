#!/bin/bash
set -euo pipefail
OUT=/home/ubuntu/starfund/triton_latency_report.txt
python3 - <<'PY' | tee "$OUT"
import glob, os, re, sqlite3, statistics, subprocess, time, socket, ssl

def pct(xs,p):
    if not xs: return None
    xs=sorted(xs)
    k=(len(xs)-1)*p/100.0
    lo=int(k); hi=min(len(xs)-1,lo+1); f=k-lo
    return xs[lo]*(1-f)+xs[hi]*f

def stats(xs):
    if not xs: return 'n=0'
    return 'n=%d min=%.1f p5=%.1f p25=%.1f p50=%.1f p75=%.1f p90=%.1f avg=%.1f max=%.1f' % (
        len(xs),min(xs),pct(xs,5),pct(xs,25),pct(xs,50),pct(xs,75),pct(xs,90),sum(xs)/len(xs),max(xs))

print('TRITON_LATENCY_REPORT ts=%s' % time.strftime('%Y-%m-%d %H:%M:%S'))
print('\n== tcp/tls endpoint latency now (no auth, solo rete) ==')
for host in ['riptide.rpcpool.com','fra.rpcpool.com']:
    vals=[]
    for _ in range(8):
        t=time.monotonic()
        try:
            s=socket.create_connection((host,443),timeout=3)
            try:
                ctx=ssl.create_default_context()
                ss=ctx.wrap_socket(s,server_hostname=host)
                ss.close()
            except Exception:
                try: s.close()
                except Exception: pass
            vals.append((time.monotonic()-t)*1000)
        except Exception:
            pass
    print(host, stats(vals))

print('\n== latency_events nei DB ==')
all_live=[]; all_paper=[]; all_unknown=[]
for db in sorted(glob.glob('/home/ubuntu/starfund/*.db')+glob.glob('/home/ubuntu/deepwatch/*.db')):
    try:
        con=sqlite3.connect('file:%s?mode=ro' % db, uri=True, timeout=2)
        tables={r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if 'latency_events' not in tables:
            con.close(); continue
        rows=con.execute("SELECT ts,stage,latency_ms,COALESCE(extra,'') FROM latency_events").fetchall()
        print(os.path.basename(db),'rows',len(rows))
        for stage in sorted({r[1] for r in rows}):
            sr=[r for r in rows if r[1]==stage]
            print(' ',stage,stats([float(r[2]) for r in sr if r[2] is not None]))
        ent=[r for r in rows if r[1]=='entry_decision']
        for r in ent:
            extra=r[3] or ''
            v=float(r[2])
            if 'mode=live' in extra: all_live.append(v)
            elif 'mode=paper' in extra: all_paper.append(v)
            else: all_unknown.append(v)
        # parse componenti live se presenti
        comp=[]
        for r in ent:
            extra=r[3] or ''
            vals={k:float(v) for k,v in re.findall(r'(build_ms|send_ms|confirm_ms)=([0-9.]+)',extra)}
            if vals:
                comp.append((vals.get('build_ms',0),vals.get('send_ms',0),vals.get('confirm_ms',0),sum(vals.values()),extra))
        if comp:
            print('  build',stats([x[0] for x in comp]))
            print('  send ',stats([x[1] for x in comp]))
            print('  conf ',stats([x[2] for x in comp]))
            print('  total',stats([x[3] for x in comp]))
        con.close()
    except Exception as e:
        print(os.path.basename(db),'ERR',type(e).__name__,str(e)[:80])
print('entry_decision mode=live   ',stats(all_live))
print('entry_decision mode=paper  ',stats(all_paper))
print('entry_decision mode=unknown',stats(all_unknown))

print('\n== feed lag approssimato da swaps.ts - event_ts ==')
print('nota: event_ts e timestamp on-chain a precisione 1s; min/p5 sono piu utili della mediana, non e una misura ms esatta')
all_lags=[]
for db in sorted(glob.glob('/home/ubuntu/starfund/*.db')):
    try:
        con=sqlite3.connect('file:%s?mode=ro' % db, uri=True, timeout=2)
        tables={r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if 'swaps' not in tables: con.close(); continue
        rows=con.execute("SELECT (ts-event_ts)*1000.0 FROM swaps WHERE event_ts>0 AND ts>=event_ts AND ts-event_ts<5 LIMIT 2000000").fetchall()
        xs=[float(r[0]) for r in rows]
        all_lags.extend(xs)
        print(os.path.basename(db),stats(xs))
        con.close()
    except Exception as e:
        print(os.path.basename(db),'ERR',type(e).__name__,str(e)[:80])
print('ALL',stats(all_lags))

print('\n== journal preconf/ms grep ==')
for unit in ['sniper-live.service','bttcoin.service']:
    try:
        txt=subprocess.check_output(['sudo','journalctl','-u',unit,'--since','30 days ago','--no-pager'],stderr=subprocess.DEVNULL,text=True,errors='ignore',timeout=20)
    except Exception as e:
        print(unit,'ERR',type(e).__name__)
        continue
    lines=txt.splitlines()
    pre=[l for l in lines if 'preconf' in l.lower()]
    
    def redact(x):
        x=re.sub(r'(?i)(token|key|secret|x-token)([=:\\s]+)[^\\s,;]+', r'\\1\\2<redacted>', x)
        x=re.sub(r'https?://[^\\s,;]+', '<url>', x)
        return x
    print(unit,'lines',len(lines),'preconf_lines',len(pre),'first_preconf', (redact(pre[0][:160]) if pre else '-'))
    metrics={}
    for ln in lines:
        for name,val in re.findall(r'\b([A-Za-z_]*(?:latency|ms)[A-Za-z_]*)\s*[=:]\s*([0-9]+(?:\.[0-9]+)?)',ln,re.I):
            metrics.setdefault(name.lower(),[]).append(float(val))
    for name,xs in sorted(metrics.items(), key=lambda kv:-len(kv[1]))[:15]:
        print(' ',name,stats(xs))
print('\nEND_REPORT')
PY

if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary "@$OUT" "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
  echo report_uploaded=attempted
fi

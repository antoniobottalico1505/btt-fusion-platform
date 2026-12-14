#!/bin/bash
set -euo pipefail
OUT=/home/ubuntu/starfund/preconf_latency_text_report.txt
python3 - <<'PY' | tee "$OUT"
import subprocess,re,glob,os,time,collections

def redact(x):
    x=re.sub(r'(?i)(token|key|secret|x-token)([=:\s]+)[^\s,;]+', r'\1\2<redacted>', x)
    x=re.sub(r'https?://[^\s,;]+', '<url>', x)
    return x[:240]

def pct(xs,p):
    if not xs:return 0
    xs=sorted(xs); k=(len(xs)-1)*p/100; lo=int(k); hi=min(len(xs)-1,lo+1); f=k-lo
    return xs[lo]*(1-f)+xs[hi]*f

def statline(xs):
    if not xs:return 'n=0'
    return 'n=%d p5=%.1f p25=%.1f p50=%.1f p75=%.1f p90=%.1f avg=%.1f min=%.1f max=%.1f' % (len(xs),pct(xs,5),pct(xs,25),pct(xs,50),pct(xs,75),pct(xs,90),sum(xs)/len(xs),min(xs),max(xs))

print('PRECONF_LATENCY_TEXT_REPORT ts=%s' % time.strftime('%Y-%m-%d %H:%M:%S'))
print('scopo: cercare numeri ms/latenza nei log prima del primo preconf (10 dic 23:51)')
all_lines=[]
try:
    txt=subprocess.check_output(['sudo','journalctl','-u','sniper-live.service','--since','2026-12-01','--until','2026-12-10 23:51:25','--no-pager'],stderr=subprocess.DEVNULL,text=True,errors='ignore',timeout=25)
    lines=txt.splitlines()
    print('sniper journal lines pre-preconf',len(lines))
    all_lines.extend(('journal',l) for l in lines)
except Exception as e:
    print('journal err',type(e).__name__)

# aggiungi file log testuali piccoli, escludendo db/env/secret
for pat in ['/home/ubuntu/starfund/*.log','/home/ubuntu/starfund/logs/*','/home/ubuntu/*.log']:
    for p in glob.glob(pat):
        if not os.path.isfile(p) or os.path.getsize(p)>50_000_000: continue
        try:
            lines=open(p,errors='ignore').read().splitlines()
        except Exception: continue
        print('file',p,'lines',len(lines))
        all_lines.extend((os.path.basename(p),l) for l in lines)

patterns=collections.defaultdict(list)
samples=collections.defaultdict(list)
interesting=[]
for src,ln in all_lines:
    low=ln.lower()
    if 'ms' not in low and 'laten' not in low and 'speed' not in low and 'veloc' not in low: continue
    # pattern: nome=123ms, nome 123ms, 123ms nome
    found=[]
    for m in re.finditer(r'\b([a-zA-Z][a-zA-Z0-9_\-]{1,32})\s*[:=]?\s*([0-9]+(?:\.[0-9]+)?)\s*ms\b',ln,re.I):
        found.append((m.group(1).lower(),float(m.group(2))))
    for m in re.finditer(r'\b([0-9]+(?:\.[0-9]+)?)\s*ms\s*(?:di|di\s+)?([a-zA-Z][a-zA-Z0-9_\-]{2,32})?\b',ln,re.I):
        if m.group(2): found.append(('post_'+m.group(2).lower(),float(m.group(1))))
    if found:
        interesting.append((src,ln))
        for name,val in found:
            # ignora timeout sleep grandi/config ovvi se servono, ma tienili nel report separato
            patterns[name].append(val)
            if len(samples[name])<3: samples[name].append(redact(ln))

print('\n== metriche testuali trovate ==')
for name,xs in sorted(patterns.items(),key=lambda kv:-len(kv[1]))[:80]:
    print(name,statline(xs))
    for s in samples[name][:2]: print('  sample:',s)
print('\nlinee con ms',len(interesting),'metriche',len(patterns))
print('END_REPORT')
PY
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary "@$OUT" "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
  echo report_uploaded=attempted
fi

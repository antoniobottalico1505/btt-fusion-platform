#!/bin/bash
set -euo pipefail
OUT=/home/ubuntu/starfund/postconf_latency_report.txt
python3 - <<'PY' | tee "$OUT"
import subprocess,re,time,collections

def pct(xs,p):
    if not xs:return 0
    xs=sorted(xs); k=(len(xs)-1)*p/100; lo=int(k); hi=min(len(xs)-1,lo+1); f=k-lo
    return xs[lo]*(1-f)+xs[hi]*f

def statline(xs):
    if not xs:return 'n=0'
    return 'n=%d min=%.1f p5=%.1f p25=%.1f p50=%.1f p75=%.1f p90=%.1f avg=%.1f max=%.1f' % (len(xs),min(xs),pct(xs,5),pct(xs,25),pct(xs,50),pct(xs,75),pct(xs,90),sum(xs)/len(xs),max(xs))

def redact(x):
    x=re.sub(r'(?i)(token|key|secret|x-token)([=:\s]+)[^\s,;]+', r'\1\2<redacted>', x)
    x=re.sub(r'https?://[^\s,;]+', '<url>', x)
    return x[:240]

print('POSTCONF_LATENCY_REPORT ts=%s' % time.strftime('%Y-%m-%d %H:%M:%S'))
print('since first preconf: 2026-12-10 23:51:25')
try:
    txt=subprocess.check_output(['sudo','journalctl','-u','sniper-live.service','--since','2026-12-10 23:51:25','--no-pager'],stderr=subprocess.DEVNULL,text=True,errors='ignore',timeout=25)
    lines=txt.splitlines()
except Exception as e:
    print('journal err',type(e).__name__); lines=[]
print('lines',len(lines))
groups=collections.defaultdict(list); samples=collections.defaultdict(list)
allland=[]
for ln in lines:
    low=ln.lower()
    ms=None
    m=re.search(r'atterrata\s+in\s+([0-9]+(?:\.[0-9]+)?)ms',ln,re.I)
    if m:
        ms=float(m.group(1)); kind='landed'
        if '[buy]' in low: kind+='_buy'
        elif '[sell]' in low: kind+='_sell'
        else: kind+='_unknown'
        if 'urgente' in low: kind+='_urgente'
        groups[kind].append(ms); allland.append(ms)
        if len(samples[kind])<3: samples[kind].append(redact(ln))
    m=re.search(r'\becho\s*=\s*([0-9]+(?:\.[0-9]+)?)ms',ln,re.I)
    if m:
        groups['echo'].append(float(m.group(1)))
        if len(samples['echo'])<3: samples['echo'].append(redact(ln))
    m=re.search(r'\blag\s+([0-9]+(?:\.[0-9]+)?)\s*ms',ln,re.I)
    if m:
        groups['loop_lag'].append(float(m.group(1)))
    # preconf-specific phrases with ms
    if 'preconf' in low:
        for m in re.finditer(r'([a-zA-Z][a-zA-Z0-9_\-]{1,24})\s*[:=]?\s*([0-9]+(?:\.[0-9]+)?)\s*ms',ln):
            groups['preconf_'+m.group(1).lower()].append(float(m.group(2)))
        for m in re.finditer(r'([0-9]+(?:\.[0-9]+)?)\s*ms\s*(?:di\s+)?([a-zA-Z][a-zA-Z0-9_\-]{2,24})?',ln):
            if m.group(2): groups['preconf_post_'+m.group(2).lower()].append(float(m.group(1)))
        if len(samples['preconf_lines'])<10: samples['preconf_lines'].append(redact(ln))

print('\n== metriche post-preconf ==')
for name,xs in sorted(groups.items(),key=lambda kv:-len(kv[1])):
    print(name,statline(xs))
    for s in samples.get(name,[])[:2]: print('  sample:',s)
print('\nALL_LANDED',statline(allland))
print('\n== sample preconf ==')
for s in samples.get('preconf_lines',[])[:10]: print(s)
print('END_REPORT')
PY
if [ "${REPORT_WEBHOOK:-}" != "" ]; then
  curl -fsS -m 10 -X POST -H "Content-Type: text/plain" --data-binary "@$OUT" "$REPORT_WEBHOOK" >/dev/null 2>&1 || true
  echo report_uploaded=attempted
fi

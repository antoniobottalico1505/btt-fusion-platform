#!/bin/bash
set -euo pipefail
PASS="${1:?missing password}"
HOOK="${2:?missing webhook}"
cd /home/ubuntu/starfund
# Aspetta al massimo 15 minuti il CSV dello sweep.
for i in $(seq 1 900); do
  [ -s bttcoin_latency_entrygrid.csv ] && break
  sleep 1
done
[ -s bttcoin_latency_entrygrid.csv ]
python3 - <<'PY' > entrygrid_summary.txt
import csv,collections
p='bttcoin_latency_entrygrid.csv'
rows=[]
for r in csv.DictReader(open(p)):
    for k in list(r):
        if k!='variant':
            try:r[k]=float(r[k])
            except:pass
    r['latency_ms']=int(float(r['latency_ms'])); rows.append(r)
by=collections.defaultdict(list)
for r in rows: by[r['variant']].append(r)
print('ROWS',len(rows),'VARIANTS',len(by))
print('\nBEST_OVERALL')
for x in sorted(rows,key=lambda z:z['pnl'],reverse=True)[:20]:
 print(x['variant'],x['latency_ms'],'pnl',round(x['pnl'],2),'wr',round(x['winrate']*100,1),'pf',round(x['pf'],2),'n',int(x['n']),'train',round(x['train_pnl'],2),'test',round(x['test_pnl'],2),'reasons tp/sf/stop/trail/vel',int(x['tp']),int(x['sellflow']),int(x['stop']),int(x['trail']),int(x['veldrop']))
print('\nBEST_BY_LATENCY')
for lat in sorted(set(x['latency_ms'] for x in rows)):
 z=sorted([x for x in rows if x['latency_ms']==lat],key=lambda x:x['pnl'],reverse=True)
 print('LAT',lat)
 for x in z[:10]: print(' ',x['variant'],'pnl',round(x['pnl'],2),'wr',round(x['winrate']*100,1),'pf',round(x['pf'],2),'n',int(x['n']),'train',round(x['train_pnl'],2),'test',round(x['test_pnl'],2))
print('\nBEST_ROBUST_MIN_N30')
cand=[x for x in rows if x['n']>=30 and x['train_pnl']>0 and x['test_pnl']>0]
for x in sorted(cand,key=lambda z:z['pnl'],reverse=True)[:30]:
 print(x['variant'],x['latency_ms'],'pnl',round(x['pnl'],2),'wr',round(x['winrate']*100,1),'pf',round(x['pf'],2),'n',int(x['n']),'train',round(x['train_pnl'],2),'test',round(x['test_pnl'],2))
print('COUNT_ROBUST',len(cand))
print('\nTOP_AVG_ACROSS_50_100_200_399')
agg=[]
for v,rs in by.items():
 sel=[x for x in rs if x['latency_ms'] in (50,100,200,399)]
 if len(sel)==4:
  avg=sum(x['pnl'] for x in sel)/4
  worst=min(x['pnl'] for x in sel)
  avgwr=sum(x['winrate'] for x in sel)/4
  agg.append((avg,worst,avgwr,v,sel))
for avg,worst,avgwr,v,sel in sorted(agg,reverse=True)[:30]:
 print(v,'avgpnl',round(avg,2),'worst',round(worst,2),'avgwr',round(avgwr*100,1),'details',[(x['latency_ms'],round(x['pnl'],1),round(x['winrate']*100,1),int(x['n'])) for x in sel])
PY
tar -czf entrygrid_results.tgz bttcoin_latency_entrygrid.csv entrygrid_summary.txt
openssl enc -aes-256-cbc -pbkdf2 -salt -in entrygrid_results.tgz -out entrygrid_results.enc -pass "pass:$PASS"
up=$(curl -fsSL -F "file=@entrygrid_results.enc" https://tmpfiles.org/api/v1/upload)
url=$(python3 -c 'import sys,json; print(json.load(sys.stdin)["data"]["url"])' <<<"$up")
summary=$(python3 - <<'PY'
import json
s=open('entrygrid_summary.txt').read()[:12000]
print(json.dumps(s))
PY
)
python3 - "$HOOK" "$url" "$summary" <<'PY'
import sys,json,urllib.request
hook,url,summary_json=sys.argv[1:4]
payload=json.dumps({'type':'entrygrid_done','file_url':url,'summary':json.loads(summary_json)}).encode()
req=urllib.request.Request(hook,data=payload,headers={'Content-Type':'application/json'})
try:
    urllib.request.urlopen(req,timeout=15).read()
    print('reported',url)
except Exception as e:
    print('report_failed',url,str(e)[:120])
PY

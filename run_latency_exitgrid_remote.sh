#!/bin/bash
set -euo pipefail
PASS="${1:?missing password}"
HOOK="${2:?missing webhook}"
cd /home/ubuntu/starfund
curl -fsSL 'https://raw.githubusercontent.com/antoniobottalico1505/btt-fusion-platform/tmp-latency-payload/latency_exitgrid_payload.enc' -o latency_exitgrid_payload.enc
openssl enc -d -aes-256-cbc -pbkdf2 -in latency_exitgrid_payload.enc -out latency_exitgrid_bundle.tgz -pass "pass:$PASS"
tar -xzf latency_exitgrid_bundle.tgz
chmod +x latency_exitgrid
cat > latency_exitgrid_worker.sh <<'EOF'
#!/bin/bash
set -euo pipefail
PASS="$1"; HOOK="$2"
cd /home/ubuntu/starfund
./latency_exitgrid > latency_exitgrid.log 2>&1
python3 - <<'PY' > exitgrid_summary.txt
import csv,collections
p='bttcoin_latency_exitgrid.csv'
rows=[]
for r in csv.DictReader(open(p)):
    for k in list(r):
        if k!='variant':
            try:r[k]=float(r[k])
            except:pass
    r['latency_ms']=int(float(r['latency_ms'])); rows.append(r)
print('ROWS',len(rows))
print('\nBEST_OVERALL')
for x in sorted(rows,key=lambda z:z['pnl'],reverse=True)[:30]:
 print(x['variant'],x['latency_ms'],'pnl',round(x['pnl'],2),'wr',round(x['winrate']*100,1),'pf',round(x['pf'],2),'n',int(x['n']),'train',round(x['train_pnl'],2),'test',round(x['test_pnl'],2),'reasons tp/sf/stop/trail/vel/pt',int(x['tp_n']),int(x['sellflow_n']),int(x['stop_n']),int(x['trail_n']),int(x['veldrop_n']),int(x['profit_time_n']))
print('\nBEST_BY_LATENCY')
for lat in sorted(set(x['latency_ms'] for x in rows)):
 z=sorted([x for x in rows if x['latency_ms']==lat],key=lambda x:x['pnl'],reverse=True)
 print('LAT',lat)
 for x in z[:12]: print(' ',x['variant'],'pnl',round(x['pnl'],2),'wr',round(x['winrate']*100,1),'pf',round(x['pf'],2),'n',int(x['n']),'train',round(x['train_pnl'],2),'test',round(x['test_pnl'],2))
print('\nROBUST_TRAIN_TEST_POSITIVE')
cand=[x for x in rows if x['n']>=30 and x['train_pnl']>0 and x['test_pnl']>0]
for x in sorted(cand,key=lambda z:z['pnl'],reverse=True)[:50]:
 print(x['variant'],x['latency_ms'],'pnl',round(x['pnl'],2),'wr',round(x['winrate']*100,1),'pf',round(x['pf'],2),'n',int(x['n']),'train',round(x['train_pnl'],2),'test',round(x['test_pnl'],2))
print('COUNT_ROBUST',len(cand))
print('\nBEST_AVG_PRACTICAL_50_100_200_399')
by=collections.defaultdict(list)
for x in rows: by[x['variant']].append(x)
agg=[]
for v,rs in by.items():
 sel=[x for x in rs if x['latency_ms'] in (50,100,200,399)]
 if len(sel)==4:
  agg.append((sum(x['pnl'] for x in sel)/4,min(x['pnl'] for x in sel),sum(x['winrate'] for x in sel)/4,v,sel))
for avg,worst,avgwr,v,sel in sorted(agg,reverse=True)[:40]:
 print(v,'avgpnl',round(avg,2),'worst',round(worst,2),'avgwr',round(avgwr*100,1),'details',[(x['latency_ms'],round(x['pnl'],1),round(x['winrate']*100,1),int(x['n'])) for x in sel])
PY
tar -czf exitgrid_results.tgz bttcoin_latency_exitgrid.csv exitgrid_summary.txt latency_exitgrid.log
openssl enc -aes-256-cbc -pbkdf2 -salt -in exitgrid_results.tgz -out exitgrid_results.enc -pass "pass:$PASS"
up=$(curl -fsSL -F "file=@exitgrid_results.enc" https://tmpfiles.org/api/v1/upload)
url=$(python3 -c 'import sys,json; print(json.load(sys.stdin)["data"]["url"])' <<<"$up")
python3 - "$HOOK" "$url" <<'PY'
import sys,json,urllib.request
hook,url=sys.argv[1:3]
s=open('exitgrid_summary.txt').read()[:12000]
payload=json.dumps({'type':'exitgrid_done','file_url':url,'summary':s}).encode()
req=urllib.request.Request(hook,data=payload,headers={'Content-Type':'application/json'})
urllib.request.urlopen(req,timeout=15).read()
print('reported',url)
PY
EOF
chmod +x latency_exitgrid_worker.sh
if [ -f latency_exitgrid_worker.pid ] && kill -0 "$(cat latency_exitgrid_worker.pid)" 2>/dev/null; then
  kill "$(cat latency_exitgrid_worker.pid)" 2>/dev/null || true
  sleep 1
fi
nohup ./latency_exitgrid_worker.sh "$PASS" "$HOOK" > latency_exitgrid_worker.out 2>&1 &
echo $! > latency_exitgrid_worker.pid
echo "latency exitgrid worker started pid $(cat latency_exitgrid_worker.pid)"

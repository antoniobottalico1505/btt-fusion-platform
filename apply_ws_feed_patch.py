from pathlib import Path
p = Path('/home/ubuntu/starfund/bttcoin.py')
s = p.read_text()
orig = s
# import hashlib per assegnazione stabile pool->shard
if '\nimport hashlib\n' not in s:
    s = s.replace('import json\n', 'import json\nimport hashlib\n', 1)
# Config feed narrow websocket.
if 'WS_POOL_SHARDS' not in s:
    anchor = 'SEEN_SIG_CACHE = int(E("BTTCOIN_SEEN_SIG_CACHE", "150000"))\n'
    if anchor not in s:
        raise SystemExit('missing ws config anchor')
    s = s.replace(anchor, anchor + 'WS_POOL_SHARDS = int(E("BTTCOIN_WS_POOL_SHARDS", "5"))\nWS_POOLS_PER_SHARD = int(E("BTTCOIN_WS_POOLS_PER_SHARD", "100"))\nWS_SUBSCRIBE_DELAY = float(E("BTTCOIN_WS_SUBSCRIBE_DELAY", "0.15"))\n', 1)
# 1) Prefilter dei Program data swap: riduce molto il costo del feed websocket ad alto volume.
if 'payload.startswith("Z/RSHyz1")' not in s:
    old = '''        try:
            d = base64.b64decode(ln[14:])
        except Exception:
            continue'''
    new = '''        payload = ln[14:]
        # Prefilter base64 dei discriminatori buy/sell: evita decode costosi su log irrilevanti.
        if not (payload.startswith("Z/RSHyz1") or payload.startswith("Pi83CqUD")):
            continue
        try:
            d = base64.b64decode(payload)
        except Exception:
            continue'''
    if old not in s:
        raise SystemExit('missing parse prefilter anchor')
    s = s.replace(old, new, 1)
# 2) Feed websocket/logsSubscribe gratuito. ws_logs e' broad fallback; feed_ws_pool_shard e' il feed narrow corretto.
anchor = 'async def status_loop(bot):\n'
if anchor not in s:
    raise SystemExit('missing status loop anchor')
logs_code = r'''async def feed_ws_logs(bot, ws_url):
    """Fallback broad: logsSubscribe su tutto PumpSwap. Alto bandwidth, usare solo per debug."""
    import websockets
    backoff = 2.0
    mention = str(PUMP_AMM_EVENT_AUTH)
    while True:
        try:
            async with websockets.connect(
                ws_url,
                ping_interval=20,
                ping_timeout=20,
                max_size=16 * 1024 * 1024,
                close_timeout=5,
            ) as ws:
                sub = {
                    "jsonrpc": "2.0", "id": 1, "method": "logsSubscribe",
                    "params": [{"mentions": [mention]}, {"commitment": "processed"}],
                }
                await ws.send(json.dumps(sub))
                log.info("[BTTCOIN] websocket/logs broad connesso %s", ws_url.split('/v2/')[0])
                backoff = 2.0
                async for raw in ws:
                    try:
                        msg = json.loads(raw)
                        result = ((msg.get("params") or {}).get("result") or {})
                        val = result.get("value") or {}
                        sig = val.get("signature")
                        if not sig or val.get("err"):
                            continue
                        logs = val.get("logs") or []
                        if not logs:
                            continue
                        if not any(ln.startswith("Program data: Z/RSHyz1") or ln.startswith("Program data: Pi83CqUD") for ln in logs):
                            continue
                        ctx = result.get("context") or {}
                        slot = int(ctx.get("slot") or 0)
                        bot.last_feed_ts = time.time()
                        bot.on_pumpswap_tx(slot, logs, sig)
                    except Exception as e:
                        log.warning("[BTTCOIN ws msg] %s", str(e)[:100])
                    await asyncio.sleep(0)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("[BTTCOIN ws] %s retry %.0fs", str(e)[:160], backoff)
            await asyncio.sleep(backoff)
            backoff = min(30.0, backoff * 2)


'''
pool_code = r'''def ws_pool_shard_index(pool, shards):
    return int(hashlib.sha256(str(pool).encode()).hexdigest()[:8], 16) % max(1, shards)


def ws_pool_shard_desired(bot, shard, shards):
    with bot.cands_lock:
        pools = [str(pool) for pool in bot.pool_to_mint.keys()]
    out = []
    for pool in pools:
        if ws_pool_shard_index(pool, shards) == shard:
            out.append(pool)
    return out[:WS_POOLS_PER_SHARD]


async def feed_ws_pool_shard(bot, ws_url, shard, shards):
    """Feed narrow gratuito: una logsSubscribe per pool candidato.

    Questo evita il firehose PumpSwap. Il costo/bandwidth resta basso e la latenza e'
    molto piu' vicina a quella che avrebbe il live. Le subscription sono distribuite
    su shard/connessioni per rispettare i limiti del websocket pubblico.
    """
    import websockets
    backoff = 2.0
    while True:
        subs = {}       # pool -> subscription id
        pending = {}    # request id -> pool
        inv = {}        # subscription id -> pool
        reqid = 100000 + shard * 10000
        try:
            async with websockets.connect(
                ws_url,
                ping_interval=20,
                ping_timeout=20,
                max_size=4 * 1024 * 1024,
                close_timeout=5,
            ) as ws:
                async def sync_loop():
                    nonlocal reqid
                    while True:
                        desired = ws_pool_shard_desired(bot, shard, shards)
                        desired_set = set(desired)
                        # Rimuovi pool usciti dall'universo candidati.
                        for pool, subid in list(subs.items()):
                            if pool in desired_set:
                                continue
                            reqid += 1
                            await ws.send(json.dumps({
                                "jsonrpc": "2.0", "id": reqid,
                                "method": "logsUnsubscribe", "params": [subid]
                            }))
                            subs.pop(pool, None)
                            inv.pop(subid, None)
                            await asyncio.sleep(0.03)
                        # Aggiungi pool nuovi, massimo WS_POOLS_PER_SHARD su questa connessione.
                        pending_pools = set(pending.values())
                        for pool in desired:
                            if pool in subs or pool in pending_pools:
                                continue
                            if len(subs) + len(pending) >= WS_POOLS_PER_SHARD:
                                break
                            reqid += 1
                            pending[reqid] = pool
                            await ws.send(json.dumps({
                                "jsonrpc": "2.0", "id": reqid, "method": "logsSubscribe",
                                "params": [{"mentions": [pool]}, {"commitment": "processed"}]
                            }))
                            await asyncio.sleep(WS_SUBSCRIBE_DELAY)
                        await asyncio.sleep(2.0)

                sync_task = asyncio.create_task(sync_loop())
                log.info("[BTTCOIN] websocket narrow shard %d/%d connesso %s", shard + 1, shards, ws_url.split('/v2/')[0])
                backoff = 2.0
                try:
                    async for raw in ws:
                        try:
                            msg = json.loads(raw)
                            # Risposte subscribe/unsubscribe.
                            if "id" in msg and ("result" in msg or "error" in msg):
                                pool = pending.pop(msg.get("id"), None)
                                if pool is not None:
                                    if "result" in msg:
                                        subid = msg["result"]
                                        subs[pool] = subid
                                        inv[subid] = pool
                                    else:
                                        log.warning("[BTTCOIN ws narrow] subscribe errore shard %d: %s", shard, str(msg.get("error"))[:100])
                                continue
                            params = msg.get("params") or {}
                            result = params.get("result") or {}
                            val = result.get("value") or {}
                            sig = val.get("signature")
                            if not sig or val.get("err"):
                                continue
                            logs = val.get("logs") or []
                            if not logs:
                                continue
                            if not any(ln.startswith("Program data: Z/RSHyz1") or ln.startswith("Program data: Pi83CqUD") for ln in logs):
                                continue
                            ctx = result.get("context") or {}
                            slot = int(ctx.get("slot") or 0)
                            bot.last_feed_ts = time.time()
                            bot.on_pumpswap_tx(slot, logs, sig)
                        except Exception as e:
                            log.warning("[BTTCOIN ws narrow msg] %s", str(e)[:100])
                        await asyncio.sleep(0)
                finally:
                    sync_task.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("[BTTCOIN ws narrow shard %d] %s retry %.0fs", shard, str(e)[:160], backoff)
            await asyncio.sleep(backoff)
            backoff = min(30.0, backoff * 2)


'''
if 'async def feed_ws_logs' not in s:
    s = s.replace(anchor, logs_code + pool_code + anchor, 1)
elif 'async def feed_ws_pool_shard' not in s:
    s = s.replace(anchor, pool_code + anchor, 1)
# 3) Modalità feed selezionabile: grpc, ws narrow, wsbroad o both.
old = '''    if not rpc_url or not grpc_url:
        raise SystemExit("mancano BTTCOIN/SNIPER RPC_URL e GRPC_URL")'''
new = '''    feed_mode = (getenv("BTTCOIN_FEED_MODE") or "grpc").lower()
    ws_env = getenv("BTTCOIN_WS_URLS") or getenv("BTTCOIN_WS_URL") or "wss://api.mainnet-beta.solana.com"
    ws_urls = [x.strip() for x in ws_env.split(",") if x.strip()]
    if not rpc_url:
        raise SystemExit("manca BTTCOIN/SNIPER RPC_URL")
    if feed_mode in ("grpc", "both") and not grpc_urls:
        raise SystemExit("manca BTTCOIN/SNIPER GRPC_URL")'''
if old in s:
    s = s.replace(old, new, 1)
elif 'feed_mode = (getenv("BTTCOIN_FEED_MODE")' not in s:
    raise SystemExit('missing rpc/grpc validation anchor')
# 4) Costruzione feed: ws=narrow sharded, wsbroad=debug firehose.
orig_feeds = '''    feeds = [feed_grpc(bot, u, grpc_tokens[i] if i < len(grpc_tokens) and grpc_tokens[i] else grpc_token)
             for i, u in enumerate(grpc_urls)]
    await asyncio.gather(*feeds, bot.refresh_loop(), bot.entries_loop(), bot.exits_loop(), bot.flush_loop(), status_loop(bot))'''
new_feeds = '''    feeds = []
    if feed_mode in ("grpc", "both"):
        feeds.extend(feed_grpc(bot, u, grpc_tokens[i] if i < len(grpc_tokens) and grpc_tokens[i] else grpc_token)
                     for i, u in enumerate(grpc_urls))
    if feed_mode in ("ws", "both"):
        for shard in range(WS_POOL_SHARDS):
            u = ws_urls[shard % len(ws_urls)]
            feeds.append(feed_ws_pool_shard(bot, u, shard, WS_POOL_SHARDS))
    elif feed_mode == "wsbroad":
        feeds.extend(feed_ws_logs(bot, u) for u in ws_urls)
    if not feeds:
        raise SystemExit("nessun feed configurato")
    await asyncio.gather(*feeds, bot.refresh_loop(), bot.entries_loop(), bot.exits_loop(), bot.flush_loop(), status_loop(bot))'''
broad_feeds = '''    feeds = []
    if feed_mode in ("grpc", "both"):
        feeds.extend(feed_grpc(bot, u, grpc_tokens[i] if i < len(grpc_tokens) and grpc_tokens[i] else grpc_token)
                     for i, u in enumerate(grpc_urls))
    if feed_mode in ("ws", "both"):
        feeds.extend(feed_ws_logs(bot, u) for u in ws_urls)
    if not feeds:
        raise SystemExit("nessun feed configurato")
    await asyncio.gather(*feeds, bot.refresh_loop(), bot.entries_loop(), bot.exits_loop(), bot.flush_loop(), status_loop(bot))'''
if orig_feeds in s:
    s = s.replace(orig_feeds, new_feeds, 1)
elif broad_feeds in s:
    s = s.replace(broad_feeds, new_feeds, 1)
elif 'feed_ws_pool_shard(bot, u, shard, WS_POOL_SHARDS)' not in s:
    raise SystemExit('missing feeds anchor')
# 5) Testo avvio: non chiamarlo sempre Triton quando è websocket.
oldtxt = 'feed Triton PumpSwap %d\\n'
if oldtxt in s:
    s = s.replace(oldtxt, 'feed %s PumpSwap\\n', 1)
    old2 = '("LIVE" if LIVE else "PROVA", len(bot.cands), len(wallets), recovered, len(grpc_urls),'
    new2 = '("LIVE" if LIVE else "PROVA", len(bot.cands), len(wallets), recovered, feed_mode,'
    if old2 not in s:
        raise SystemExit('missing notify args anchor')
    s = s.replace(old2, new2, 1)
if s == orig:
    print('ws feed patch already applied')
else:
    p.write_text(s)
    print('ws feed patch applied')

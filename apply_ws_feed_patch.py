from pathlib import Path
p = Path('/home/ubuntu/starfund/bttcoin.py')
s = p.read_text()
orig = s
# 1) Prefilter dei Program data swap: riduce molto il costo del feed websocket ad alto volume.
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
# 2) Feed websocket/logsSubscribe gratuito, alternativo a Yellowstone/Triton.
anchor = 'async def status_loop(bot):\n'
if anchor not in s:
    raise SystemExit('missing status loop anchor')
feed_code = r'''async def feed_ws_logs(bot, ws_url):
    """Fallback gratuito: logsSubscribe RPC websocket su PumpSwap.

    Non è Yellowstone: arriva con più jitter/latenza e senza meta transaction completa,
    ma gli eventi PumpSwap sono nei log e bastano a parse_swap_events. Utile per paper
    forward quando il feed gRPC non è disponibile.
    """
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
                log.info("[BTTCOIN] websocket/logs feed connesso %s", ws_url.split('/v2/')[0])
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
                        ctx = result.get("context") or {}
                        slot = int(ctx.get("slot") or 0)
                        # La maggior parte delle tx che menzionano il programma non emette eventi swap:
                        # scartarle qui evita centinaia di chiamate inutili al parser ogni secondo.
                        if not any(ln.startswith("Program data: Z/RSHyz1") or ln.startswith("Program data: Pi83CqUD") for ln in logs):
                            continue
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
if 'async def feed_ws_logs' not in s:
    s = s.replace(anchor, feed_code + anchor, 1)
# 3) Modalità feed selezionabile: grpc, ws o both.
old = '''    if not rpc_url or not grpc_url:
        raise SystemExit("mancano BTTCOIN/SNIPER RPC_URL e GRPC_URL")'''
new = '''    feed_mode = (getenv("BTTCOIN_FEED_MODE") or "grpc").lower()
    ws_env = getenv("BTTCOIN_WS_URLS") or getenv("BTTCOIN_WS_URL") or "wss://api.mainnet-beta.solana.com"
    ws_urls = [x.strip() for x in ws_env.split(",") if x.strip()]
    if not rpc_url:
        raise SystemExit("manca BTTCOIN/SNIPER RPC_URL")
    if feed_mode in ("grpc", "both") and not grpc_urls:
        raise SystemExit("manca BTTCOIN/SNIPER GRPC_URL")'''
if old not in s:
    raise SystemExit('missing rpc/grpc validation anchor')
s = s.replace(old, new, 1)
old = '''    feeds = [feed_grpc(bot, u, grpc_tokens[i] if i < len(grpc_tokens) and grpc_tokens[i] else grpc_token)
             for i, u in enumerate(grpc_urls)]
    await asyncio.gather(*feeds, bot.refresh_loop(), bot.entries_loop(), bot.exits_loop(), bot.flush_loop(), status_loop(bot))'''
new = '''    feeds = []
    if feed_mode in ("grpc", "both"):
        feeds.extend(feed_grpc(bot, u, grpc_tokens[i] if i < len(grpc_tokens) and grpc_tokens[i] else grpc_token)
                     for i, u in enumerate(grpc_urls))
    if feed_mode in ("ws", "both"):
        feeds.extend(feed_ws_logs(bot, u) for u in ws_urls)
    if not feeds:
        raise SystemExit("nessun feed configurato")
    await asyncio.gather(*feeds, bot.refresh_loop(), bot.entries_loop(), bot.exits_loop(), bot.flush_loop(), status_loop(bot))'''
if old not in s:
    raise SystemExit('missing feeds anchor')
s = s.replace(old, new, 1)
# 4) Testo avvio: non chiamarlo sempre Triton quando è websocket.
old = 'feed Triton PumpSwap %d\\n'
new = 'feed %s PumpSwap\\n'
if old in s:
    s = s.replace(old, new, 1)
    old2 = '("LIVE" if LIVE else "PROVA", len(bot.cands), len(wallets), recovered, len(grpc_urls),'
    new2 = '("LIVE" if LIVE else "PROVA", len(bot.cands), len(wallets), recovered, feed_mode,'
    if old2 not in s:
        raise SystemExit('missing notify args anchor')
    s = s.replace(old2, new2, 1)
else:
    print('WARN notify text already changed')
if s == orig:
    raise SystemExit('no changes')
p.write_text(s)
print('ws feed patch applied')

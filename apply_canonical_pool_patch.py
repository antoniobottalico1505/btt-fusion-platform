from pathlib import Path
p=Path('/home/ubuntu/starfund/bttcoin.py')
s=p.read_text()
orig=s
# Costante programma pump.fun e helper PDA: i pool canonical post-graduation si derivano localmente.
if 'PUMP_PROGRAM =' not in s:
    anchor='PUMP_AMM_EVENT_AUTH = Pubkey.find_program_address([b"__event_authority"], PUMP_AMM)[0]\n'
    if anchor not in s: raise SystemExit('missing pump amm event auth anchor')
    insert=anchor+'PUMP_PROGRAM = P("6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P")\n'
    s=s.replace(anchor,insert,1)
if 'def canonical_pump_pool' not in s:
    anchor='PUMP_AMM_FEE_CONFIG = Pubkey.find_program_address([b"fee_config", bytes(PUMP_AMM)], FEE_PROGRAM)[0]\n'
    if anchor not in s: raise SystemExit('missing fee config anchor')
    helper=anchor+'''\n\ndef canonical_pump_pool(base_mint):\n    """Pool canonico PumpSwap per mint pump.fun graduato, derivato senza RPC.\n\n    seeds pool-authority: ["pool-authority", base_mint] sul programma pump.fun;\n    seeds pool: ["pool", index u16 LE, creator, base_mint, WSOL] sul programma PumpSwap.\n    Validato contro il pool documentato ufficiale GseMAnND...\n    """\n    creator = Pubkey.find_program_address([b"pool-authority", bytes(base_mint)], PUMP_PROGRAM)[0]\n    return Pubkey.find_program_address(\n        [b"pool", struct.pack("<H", 0), bytes(creator), bytes(base_mint), bytes(WSOL)],\n        PUMP_AMM,\n    )[0]\n'''
    s=s.replace(anchor,helper,1)
if 'POOL_SCAN_DELAY' not in s:
    anchor='SEEN_SIG_CACHE = int(E("BTTCOIN_SEEN_SIG_CACHE", "150000"))\n'
    if anchor not in s: raise SystemExit('missing scan delay anchor')
    s=s.replace(anchor,anchor+'POOL_SCAN_DELAY = float(E("BTTCOIN_POOL_SCAN_DELAY", "0.25"))\n',1)
# Anche i mint con scansione null recente possono essere canonical: la PDA derivation
# non deve escluderli solo perche' il fallback RPC aveva fallito.
old_unres = """        unresolved = [c for c in wanted.values()
                      if c.mint not in cached and c.mint not in stale]"""
new_unres = """        all_unresolved = [c for c in wanted.values()
                          if c.mint not in cached]
        unresolved = [c for c in all_unresolved
                      if c.mint not in stale]"""
if old_unres in s and 'all_unresolved' not in s:
    s = s.replace(old_unres, new_unres, 1)

# Inserisci risoluzione PDA batch prima del fallback getProgramAccounts.
anchor='''        max_resolve = int(E("BTTCOIN_MAX_POOL_RESOLVE", "50"))
        for c in unresolved[:max_resolve]:'''
if anchor in s and 'canonical resolved batch' not in s:
    repl='''        # I pool canonical si derivano localmente: una sola getMultipleAccounts batch
        # invece di decine di getProgramAccounts, che sui RPC gratuiti causano 429.
        if all_unresolved:
            try:
                derived = [(c, canonical_pump_pool(P(c.mint))) for c in all_unresolved]
                daccs = self.net.get_multiple([pool for _, pool in derived])
                rows=[]
                for (c, pool), acc in zip(derived, daccs):
                    try:
                        raw = base64.b64decode(acc["data"][0] if isinstance(acc["data"], list) else acc["data"])
                        info = parse_pool(raw)
                        if info["base_mint"] == P(c.mint) and info["quote_mint"] == WSOL:
                            rows.append((c.mint, str(pool), time.time()))
                            cached[c.mint] = str(pool)  # canonical resolved batch
                    except Exception:
                        pass
                if rows:
                    self.db_write("INSERT OR REPLACE INTO pools(mint,pool,checked_ts) VALUES(?,?,?)", rows, many=True)
            except Exception as e:
                log.warning("canonical pool batch: %s", str(e)[:120])
            unresolved = [c for c in all_unresolved if c.mint not in cached and c.mint not in stale]
        max_resolve = int(E("BTTCOIN_MAX_POOL_RESOLVE", "50"))
        for c in unresolved[:max_resolve]:'''
    s=s.replace(anchor,repl,1)
elif anchor not in s and 'canonical resolved batch' not in s:
    raise SystemExit('missing resolve anchor')
# throttle fallback getProgramAccounts
if 'time.sleep(POOL_SCAN_DELAY)' not in s:
    old='''                if found:
                    cached[c.mint] = str(found)
            except Exception as e:
                log.warning("resolve pool %s: %s", c.mint[:8], str(e)[:120])'''
    new='''                if found:
                    cached[c.mint] = str(found)
            except Exception as e:
                log.warning("resolve pool %s: %s", c.mint[:8], str(e)[:120])
            time.sleep(POOL_SCAN_DELAY)'''
    if old not in s: raise SystemExit('missing scan throttle anchor')
    s=s.replace(old,new,1)
if s==orig:
    print('canonical pool patch already applied')
else:
    p.write_text(s)
    print('canonical pool patch applied')

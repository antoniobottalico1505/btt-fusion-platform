from pathlib import Path
p=Path('/home/ubuntu/starfund/bttcoin.py')
s=p.read_text()
orig=s
# constants
needle='LATENCY_ALERT_MS = float(E("BTTCOIN_LATENCY_ALERT_MS", "250"))\n'
insert=needle+'''
# Hybrid post-capitolazione + breakout: ingresso strutturale, uscita su decelerazione persistente.
HYBRID_MODE = E("BTTCOIN_HYBRID_MODE", "0") == "1"
HYBRID_STAB_S = float(E("BTTCOIN_HYBRID_STAB_S", "10"))
HYBRID_MIN_RISE = float(E("BTTCOIN_HYBRID_MIN_RISE", "0.03"))
HYBRID_BREAK_LOOKBACK_S = float(E("BTTCOIN_HYBRID_BREAK_LOOKBACK_S", "15"))
HYBRID_BREAK_BUF = float(E("BTTCOIN_HYBRID_BREAK_BUF", "1.03"))
HYBRID_FLOW_WIN_S = float(E("BTTCOIN_HYBRID_FLOW_WIN_S", "10"))
HYBRID_FLOW_MIN = float(E("BTTCOIN_HYBRID_FLOW_MIN", "2.0"))
HYBRID_MIN_BUY_USD = float(E("BTTCOIN_HYBRID_MIN_BUY_USD", "150"))
HYBRID_MIN_SWAPS = int(E("BTTCOIN_HYBRID_MIN_SWAPS", "4"))
HYBRID_EXIT_SHORT_MS = float(E("BTTCOIN_HYBRID_EXIT_SHORT_MS", "3000"))
HYBRID_EXIT_LONG_MS = float(E("BTTCOIN_HYBRID_EXIT_LONG_MS", "15000"))
HYBRID_EXIT_PERSIST_MS = float(E("BTTCOIN_HYBRID_EXIT_PERSIST_MS", "2000"))
HYBRID_EXIT_GRACE_MS = float(E("BTTCOIN_HYBRID_EXIT_GRACE_MS", "3000"))
HYBRID_CATASTOP = float(E("BTTCOIN_HYBRID_CATASTOP", "0.75"))
'''
if needle not in s: raise SystemExit('missing constants anchor')
s=s.replace(needle,insert,1)
# helper functions before score_px_sol
anchor='\ndef score_px_sol(px_usd):\n'
helpers=r'''
def record_swap_price(c, now, px):
    try:
        c.swap_px_history.append((float(now), float(px)))
        cutoff=float(now)-180.0
        while len(c.swap_px_history)>1 and c.swap_px_history[0][0]<cutoff:
            c.swap_px_history.pop(0)
        if len(c.swap_px_history)>5000:
            del c.swap_px_history[:-2500]
    except Exception:
        pass


def velocity_per100ms(c, now, win_ms):
    """Velocita' normalizzata in punti percentuali per 100ms, come nel backtest."""
    try:
        hist=getattr(c,'swap_px_history',[]) or c.px_history
        if not hist or win_ms<=0 or not hist[-1][1]:
            return 0.0
        target=float(now)-float(win_ms)/1000.0
        base_ts=None; base_px=None
        for ts,px in hist:
            if ts>=target:
                base_ts,base_px=ts,px
                break
        if base_ts is None or not base_px:
            return 0.0
        dtms=(float(now)-float(base_ts))*1000.0
        if dtms < win_ms*0.35 or dtms<=0:
            return 0.0
        return (hist[-1][1]/base_px-1.0)*100.0*(100.0/dtms)
    except Exception:
        return 0.0


def rolling_flow_stats(c, now, win_s):
    """Ritorna buy SOL, sell SOL e numero swap nella finestra rolling."""
    buy=sell=0.0; events=0
    try:
        cutoff=float(now)-float(win_s)
        for ts,kind,qsol in reversed(getattr(c,'flow_history',[])):
            if ts<cutoff:
                break
            events+=1
            if kind=='buy': buy+=float(qsol)
            else: sell+=float(qsol)
    except Exception:
        pass
    return buy,sell,events


def hybrid_breakout_ok(c, now):
    """Breakout sopra il massimo rolling precedente, escludendo il punto corrente."""
    try:
        hist=getattr(c,'swap_px_history',[]) or getattr(c,'px_history',[])
        if len(hist)<2:
            return False,0.0
        cutoff=float(now)-HYBRID_BREAK_LOOKBACK_S
        prior=[px for ts,px in hist[:-1] if ts>=cutoff and px>0]
        if not prior:
            return False,0.0
        hi=max(prior)
        return bool(c.last_px and c.last_px>=hi*HYBRID_BREAK_BUF),hi
    except Exception:
        return False,0.0

'''
if anchor not in s: raise SystemExit('missing helper anchor')
s=s.replace(anchor,'\n'+helpers+'def score_px_sol(px_usd):\n',1)
# Candidate fields
s=s.replace('    px_history: list = field(default_factory=list)  # [(receive_ts, price_sol)], max ~3 minuti\n',
            '    px_history: list = field(default_factory=list)  # [(receive_ts, price_sol)], max ~3 minuti\n    flow_history: list = field(default_factory=list)  # [(ts, kind, quote_sol)]\n    hybrid_stabilized: bool = False\n',1)
# ensure swap history field exists even when the first field replacement is already applied
s=s.replace("    flow_history: list = field(default_factory=list)  # [(ts, kind, quote_sol)]\n    hybrid_stabilized: bool = False\n",
            "    flow_history: list = field(default_factory=list)  # [(ts, kind, quote_sol)]\n    swap_px_history: list = field(default_factory=list)  # solo prezzi da swap\n    hybrid_stabilized: bool = False\n",1)

# reset_flow
s=s.replace('        self.first_confirm_ts = 0.0\n        self.last_change_ts = ts\n',
            '        self.first_confirm_ts = 0.0\n        self.hybrid_stabilized = False\n        self.last_change_ts = ts\n',1)
# Position field
s=s.replace('    confirm_ms: float = 0.0\n','    confirm_ms: float = 0.0\n    decel_since: float = 0.0\n',1)
# swap price history insert
old2 = """        c.last_px = px
        record_price(c, now, px)
        c.last_change_ts = now"""
new2 = """        c.last_px = px
        record_price(c, now, px)
        record_swap_price(c, now, px)
        c.last_change_ts = now"""
if old2 not in s: raise SystemExit('missing swap px anchor')
s=s.replace(old2,new2,1)

# flow history insert
old='''        else:
            c.sell_quote += qsol
        for pos in self.positions.values():'''
new='''        else:
            c.sell_quote += qsol
        c.flow_history.append((now, ev["kind"], qsol))
        cutoff_flow = now - 120.0
        while len(c.flow_history) > 1 and c.flow_history[0][0] < cutoff_flow:
            c.flow_history.pop(0)
        if len(c.flow_history) > 2000:
            del c.flow_history[:-1000]
        for pos in self.positions.values():'''
if old not in s: raise SystemExit('missing flow anchor')
s=s.replace(old,new,1)
# hybrid entry branch
old='''        if c.last_px > c.low_px * MAX_REBOUND_X:
            return False, "late"
        if MOMENTUM_MODE:'''
new='''        if c.last_px > c.low_px * MAX_REBOUND_X:
            return False, "late"
        if HYBRID_MODE:
            now = time.time()
            bottom_age = now - (c.low_ts or now)
            rise = c.last_px / c.low_px - 1.0 if c.low_px > 0 else 0.0
            buy_sol, sell_sol, events = rolling_flow_stats(c, now, HYBRID_FLOW_WIN_S)
            flow_ratio = (buy_sol + 1e-9) / (sell_sol + 1e-9)
            buy_usd = buy_sol * (SOL_USD_CACHE["px"] or 150.0)
            qres_sol = c.quote_res / 1e9
            liq_usd = qres_sol * 2 * (SOL_USD_CACHE["px"] or 150.0)
            if bottom_age >= HYBRID_STAB_S and rise >= HYBRID_MIN_RISE and flow_ratio >= HYBRID_FLOW_MIN:
                c.hybrid_stabilized = True
            brk, hi = hybrid_breakout_ok(c, now)
            c.last_velocity = velocity_per100ms(c, now, 1000.0)
            if liq_usd < MIN_LIQ_USD or (MAX_LIQ_USD and liq_usd > MAX_LIQ_USD):
                return False, "liqrange"
            if buy_usd < HYBRID_MIN_BUY_USD:
                return False, "buyusd"
            if events < HYBRID_MIN_SWAPS:
                return False, "activity"
            if not c.hybrid_stabilized:
                return False, "stabilize"
            if not brk:
                return False, "breakout"
            return True, "hybrid"
        if MOMENTUM_MODE:'''
if old not in s: raise SystemExit('missing entry anchor')
s=s.replace(old,new,1)
# hybrid exit branch: compatibile con TP-trailing nuovo e blocco vecchio
hybrid_exit_code='                if HYBRID_MODE:\n                    age = now - pos.ts\n                    vs = velocity_per100ms(c, now, HYBRID_EXIT_SHORT_MS)\n                    vl = velocity_per100ms(c, now, HYBRID_EXIT_LONG_MS)\n                    acc = vs - vl\n                    decel_cond = (vs <= 0.0 or acc <= 0.0)\n                    if decel_cond:\n                        if not pos.decel_since:\n                            pos.decel_since = now\n                    else:\n                        pos.decel_since = 0.0\n                    if ret <= HYBRID_CATASTOP:\n                        reason = "catastrophe"\n                    elif age * 1000.0 >= HYBRID_EXIT_GRACE_MS and pos.decel_since and (now - pos.decel_since) * 1000.0 >= HYBRID_EXIT_PERSIST_MS:\n                        reason = "decel"\n                    elif c.last_swap_ts and now - c.last_swap_ts >= DEAD_NO_SWAP_EXIT_S:\n                        reason = "deadmarket"\n                    elif age > MAX_HOLD_S:\n                        reason = "time"\n'
pat_new='                reason = None\n                tp_armed = pos.peak_px > pos.entry_px and pos.peak_px >= pos.entry_px * TP_MULT\n                if ret <= STOP_MULT:'
rep_new='                reason = None\n                tp_armed = pos.peak_px > pos.entry_px and pos.peak_px >= pos.entry_px * TP_MULT\n                if HYBRID_MODE:\n                    age = now - pos.ts\n                    vs = velocity_per100ms(c, now, HYBRID_EXIT_SHORT_MS)\n                    vl = velocity_per100ms(c, now, HYBRID_EXIT_LONG_MS)\n                    acc = vs - vl\n                    decel_cond = (vs <= 0.0 or acc <= 0.0)\n                    if decel_cond:\n                        if not pos.decel_since:\n                            pos.decel_since = now\n                    else:\n                        pos.decel_since = 0.0\n                    if ret <= HYBRID_CATASTOP:\n                        reason = "catastrophe"\n                    elif age * 1000.0 >= HYBRID_EXIT_GRACE_MS and pos.decel_since and (now - pos.decel_since) * 1000.0 >= HYBRID_EXIT_PERSIST_MS:\n                        reason = "decel"\n                    elif c.last_swap_ts and now - c.last_swap_ts >= DEAD_NO_SWAP_EXIT_S:\n                        reason = "deadmarket"\n                    elif age > MAX_HOLD_S:\n                        reason = "time"\n                elif ret <= STOP_MULT:'
pat_old='                reason = None\n                if ret >= TP_MULT:'
rep_old='                reason = None\n                if HYBRID_MODE:\n                    age = now - pos.ts\n                    vs = velocity_per100ms(c, now, HYBRID_EXIT_SHORT_MS)\n                    vl = velocity_per100ms(c, now, HYBRID_EXIT_LONG_MS)\n                    acc = vs - vl\n                    decel_cond = (vs <= 0.0 or acc <= 0.0)\n                    if decel_cond:\n                        if not pos.decel_since:\n                            pos.decel_since = now\n                    else:\n                        pos.decel_since = 0.0\n                    if ret <= HYBRID_CATASTOP:\n                        reason = "catastrophe"\n                    elif age * 1000.0 >= HYBRID_EXIT_GRACE_MS and pos.decel_since and (now - pos.decel_since) * 1000.0 >= HYBRID_EXIT_PERSIST_MS:\n                        reason = "decel"\n                    elif c.last_swap_ts and now - c.last_swap_ts >= DEAD_NO_SWAP_EXIT_S:\n                        reason = "deadmarket"\n                    elif age > MAX_HOLD_S:\n                        reason = "time"\n                elif ret >= TP_MULT:'
if pat_new in s:
    s=s.replace(pat_new,rep_new,1)
elif pat_old in s:
    s=s.replace(pat_old,rep_old,1)
else:
    raise SystemExit('missing exit anchor')
# in hybrid mode il trigger non deve essere il rebound percentuale legacy: vale solo stabilizzazione+breakout.
s=s.replace('        if rebound < REB_PCT:\n            return False, "reb"',
            '        if (not HYBRID_MODE) and rebound < REB_PCT:\n            return False, "reb"',1)
s=s.replace('        if c.last_px > c.low_px * MAX_REBOUND_X:\n            return False, "late"',
            '        if (not HYBRID_MODE) and c.last_px > c.low_px * MAX_REBOUND_X:\n            return False, "late"',1)

# enforce bottom age limit even if the hybrid entry text was already patched
if 'HYBRID_MAX_BOTTOM_AGE_S' not in s:
    s=s.replace('HYBRID_STAB_S = float(E("BTTCOIN_HYBRID_STAB_S", "10"))',
                'HYBRID_STAB_S = float(E("BTTCOIN_HYBRID_STAB_S", "10"))\nHYBRID_MAX_BOTTOM_AGE_S = float(E("BTTCOIN_HYBRID_MAX_BOTTOM_AGE_S", "600"))',1)
bottom_old='            bottom_age = now - (c.low_ts or now)\n            rise = c.last_px / c.low_px - 1.0 if c.low_px > 0 else 0.0'
bottom_new='            bottom_age = now - (c.low_ts or now)\n            if bottom_age > HYBRID_MAX_BOTTOM_AGE_S:\n                return False, "bottom_age"\n            rise = c.last_px / c.low_px - 1.0 if c.low_px > 0 else 0.0'
s=s.replace(bottom_old,bottom_new,1)

# paper exit latency, coerente col backtest
if 'PAPER_LATENCY_MS' not in s:
    anchor_lat='PAPER_SELL_SLIPPAGE = float(E("BTTCOIN_PAPER_SELL_SLIPPAGE", "0.02"))  # slippage vendita paper'
    if anchor_lat in s:
        s=s.replace(anchor_lat,anchor_lat+'\nPAPER_LATENCY_MS = float(E("BTTCOIN_PAPER_LATENCY_MS", "0"))',1)
old_paper_exit='            else:\n                sig = "paper-exit-" + str(int(time.time() * 1000))\n                exp_q = expected_sell_out(c.quote_res, c.base_res, amount, fees)\n                quote_out_sol = (exp_q / 1e9) * (1.0 - PAPER_SELL_SLIPPAGE)'
new_paper_exit='            else:\n                sig = "paper-exit-" + str(int(time.time() * 1000))\n                exp_q = expected_sell_out(c.quote_res, c.base_res, amount, fees)\n                if PAPER_LATENCY_MS > 0:\n                    pre_exp_q = exp_q\n                    await asyncio.sleep(PAPER_LATENCY_MS / 1000.0)\n                    exp_q = expected_sell_out(c.quote_res, c.base_res, amount, fees)\n                    if exp_q < pre_exp_q * (1.0 - SELL_SLIPPAGE):\n                        pos.status = "open"\n                        log.info("[BTTCOIN PROVA] exit %s saltata: prezzo scappato durante la latenza simulata", pos.mint[:8])\n                        return\n                quote_out_sol = (exp_q / 1e9) * (1.0 - PAPER_SELL_SLIPPAGE)'
if old_paper_exit in s:
    s=s.replace(old_paper_exit,new_paper_exit,1)
else:
    print('WARN paper exit latency pattern not found')

if s==orig: raise SystemExit('no changes')
p.write_text(s)
print('hybrid patch applied')

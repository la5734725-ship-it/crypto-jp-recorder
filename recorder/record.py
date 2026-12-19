"""日本の暗号資産取引所の公開データ（板の上位5段と約定）を記録する。

- APIキーは使わない。注文はしない（このリポジトリに注文のためのコードはない）。
- 取引所：bitbank・GMOコイン（現物）・bitFlyer（現物）・Coincheck。すべて WebSocket で受ける。
  Coincheck の板は差分しか来ないので、最初と2分ごとに REST の板で作り直す。
- 板：2秒ごとに上位5段を見て、前回から変わったときだけ1行書く（容量を抑えるため）。
- 約定：すべて（買い手・売り手のどちらが板を食ったか＝taker の向きつき）。
- 接続が切れたこと・つながったことも記録する（シミュレーションでその時間を除くため）。
- 30分ごとに Parquet（zstd）にして、GitHub のリリース data-YYYYMMDD に置く。
"""
import asyncio
import json
import os
import pathlib
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone

import aiohttp
import pyarrow as pa
import pyarrow.parquet as pq
import websockets

UA = {"User-Agent": "crypto-jp-recorder/0.1 (public market data research)"}
SNAP_SEC = 2.0
FLUSH_SEC = float(os.environ.get("FLUSH_MIN", "30")) * 60
DEPTH = 5
DURATION = float(os.environ.get("DURATION_MIN", "350")) * 60       # 1回の実行の長さ
HANDOFF = float(os.environ.get("HANDOFF_MIN", "340")) * 60         # 次の実行を起動する時刻（重ねて切れ目をなくす）
RUN_ID = os.environ.get("GITHUB_RUN_ID", "local")
UPLOAD = os.environ.get("UPLOAD", "1") == "1"
OUT = pathlib.Path(os.environ.get("OUT_DIR", "data"))
T0 = time.time()


def now_ms():
    return int(time.time() * 1000)


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


# -----------------------------------------------------------------------------
# 板
# -----------------------------------------------------------------------------
class Book:
    __slots__ = ("bids", "asks", "updated", "valid")

    def __init__(self):
        self.bids, self.asks, self.updated, self.valid = {}, {}, 0, False

    def replace(self, bids, asks):
        self.bids = {float(p): float(s) for p, s in bids if float(s) > 0}
        self.asks = {float(p): float(s) for p, s in asks if float(s) > 0}
        self.updated, self.valid = now_ms(), True

    def apply(self, bids, asks):
        for side, other, rows, is_bid in ((self.bids, self.asks, bids, True), (self.asks, self.bids, asks, False)):
            for p, s in rows:
                p, s = float(p), float(s)
                if s <= 0:
                    side.pop(p, None)
                else:
                    side[p] = s
                    # 連続取引中は買いと売りの値段が交差しない。交差する反対側の段は、差分の取りこぼしで残った古い段として消す
                    for q in [q for q in other if (q <= p if is_bid else q >= p)]:
                        del other[q]
        self.updated = now_ms()

    def top(self):
        b = sorted(self.bids.items(), key=lambda x: -x[0])[:DEPTH]
        a = sorted(self.asks.items(), key=lambda x: x[0])[:DEPTH]
        return b, a


BOOKS = {}            # (ex, pair) -> Book
LAST_TOP = {}         # (ex, pair) -> 前回書いた上位5段
SNAPS, TRADES, STATUS = [], [], []
LOCK = threading.Lock()


def book(ex, pair):
    k = (ex, pair)
    if k not in BOOKS:
        BOOKS[k] = Book()
    return BOOKS[k]


def trade(ex, pair, ts, side, price, size, tid):
    """side：taker（板を食った側）が買いなら +1、売りなら -1"""
    TRADES.append((ex, pair, int(ts), int(side), float(price), float(size), str(tid), now_ms()))


def status(ex, event, detail=""):
    STATUS.append((now_ms(), ex, event, str(detail)[:300]))
    log(ex, event, str(detail)[:200])


def invalidate(ex):
    for (e, _), b in BOOKS.items():
        if e == ex:
            b.valid = False


# -----------------------------------------------------------------------------
# 取引所ごとの受信
# -----------------------------------------------------------------------------
async def forever(ex, fn):
    delay = 1
    while time.time() - T0 < DURATION:
        try:
            status(ex, "connect")
            await fn()
            delay = 1
        except Exception as e:
            status(ex, "error", f"{type(e).__name__}: {e}")
        invalidate(ex)
        status(ex, "disconnected")
        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)


SAVED = pathlib.Path(__file__).resolve().parents[1] / "docs" / "raw"   # 接続確認で保存した一覧（取れないときの代わり）


def _listing(url, saved, pick, name):
    """銘柄の一覧を取る。取引所の保守中などで取れなければ、保存した一覧を使う（起動で落ちないように。2026-12-19 の直し）。"""
    import requests
    for k in range(3):
        try:
            out = pick(requests.get(url, headers=UA, timeout=30).json())
            if out:
                return out
        except Exception as e:     # noqa: BLE001
            log(name, "一覧が取れない", type(e).__name__, str(e)[:120])
        time.sleep(5 * (k + 1))
    out = pick(json.loads((SAVED / saved).read_text()))
    log(name, f"一覧が取れないので、保存した一覧（{len(out)}）を使う")
    return out


def bitbank_pairs():
    return _listing("https://api.bitbank.cc/v1/spot/pairs", "bitbank_pairs.json",
                    lambda js: [p["name"] for p in js["data"]["pairs"]
                                if p["quote_asset"] == "jpy" and p["is_enabled"] and not p["stop_order"]], "bitbank")


async def bitbank(pairs):
    url = "wss://stream.bitbank.cc/socket.io/?EIO=4&transport=websocket"
    pending = {p: [] for p in pairs}          # depth_whole を待つあいだの差分
    seq = {p: -1 for p in pairs}
    async with websockets.connect(url, open_timeout=20, max_size=2**24, ping_interval=None) as ws:
        hello = await asyncio.wait_for(ws.recv(), 20)
        assert hello.startswith("0{"), hello[:100]
        await ws.send("40")
        while True:
            m = await asyncio.wait_for(ws.recv(), 20)
            if m.startswith("40"):
                break
        for p in pairs:
            for room in (f"transactions_{p}", f"depth_diff_{p}", f"depth_whole_{p}"):
                await ws.send("42" + json.dumps(["join-room", room]))
        status("bitbank", "subscribed", len(pairs))
        while time.time() - T0 < DURATION:
            m = await asyncio.wait_for(ws.recv(), 90)
            if m == "2":
                await ws.send("3")
                continue
            if not m.startswith("42"):
                continue
            ev, body = json.loads(m[2:])
            if ev != "message":
                continue
            room, data = body["room_name"], body["message"]["data"]
            if room.startswith("transactions_"):
                p = room[len("transactions_"):]
                for t in data["transactions"]:
                    trade("bitbank", p, t["executed_at"], 1 if t["side"] == "buy" else -1, t["price"], t["amount"],
                          t["transaction_id"])
            elif room.startswith("depth_diff_"):
                p = room[len("depth_diff_"):]
                s = int(data["s"])
                b = book("bitbank", p)
                if b.valid and s > seq[p]:
                    b.apply(data.get("b", []), data.get("a", []))
                    seq[p] = s
                else:
                    pending[p].append((s, data))
                    pending[p] = pending[p][-500:]
            elif room.startswith("depth_whole_"):
                p = room[len("depth_whole_"):]
                s = int(data["sequenceId"])
                b = book("bitbank", p)
                b.replace(data["bids"], data["asks"])
                seq[p] = s
                for s2, d in sorted(pending[p], key=lambda x: x[0]):
                    if s2 > s:
                        b.apply(d.get("b", []), d.get("a", []))
                        seq[p] = s2
                pending[p] = []


GMO_SEEN = {}
GMO = ["BTC", "ETH", "BCH", "LTC", "XRP", "XLM", "DOT", "ATOM", "FCR", "ADA", "LINK", "DOGE", "SOL", "ASTR", "NAC",
       "WILD", "SUI", "MNT", "BNB"]


def gmo_symbols():
    return _listing("https://api.coin.z.com/public/v1/symbols", "gmo_symbols.json",
                    lambda js: [x["symbol"] for x in js["data"] if "_" not in x["symbol"]], "gmo")   # 現物だけ（_JPY はレバレッジ）


async def gmo(symbols):
    url = "wss://api.coin.z.com/ws/public/v1"
    async with websockets.connect(url, open_timeout=20, max_size=2**24) as ws:
        async def sub():
            for s in symbols:          # 同じIPからの購読は1秒に1回まで
                await ws.send(json.dumps({"command": "subscribe", "channel": "trades", "symbol": s, "option": "TAKER_ONLY"}))
                await asyncio.sleep(1.2)
                await ws.send(json.dumps({"command": "subscribe", "channel": "orderbooks", "symbol": s}))
                await asyncio.sleep(1.2)
            status("gmo", "subscribed", len(symbols))
        task = asyncio.create_task(sub())
        try:
            while time.time() - T0 < DURATION:
                d = json.loads(await asyncio.wait_for(ws.recv(), 90))
                ch = d.get("channel")
                if ch == "orderbooks":
                    book("gmo", d["symbol"]).replace([(x["price"], x["size"]) for x in d["bids"]],
                                                     [(x["price"], x["size"]) for x in d["asks"]])
                elif ch == "trades":
                    ts = datetime.fromisoformat(d["timestamp"].replace("Z", "+00:00")).timestamp() * 1000
                    key = f'{d["timestamp"]}|{d["price"]}|{d["size"]}|{d["side"]}'
                    GMO_SEEN[key] = GMO_SEEN.get(key, 0) + 1          # 同じ時刻・値段・数量の約定が複数あっても別のものとして残す
                    trade("gmo", d["symbol"], ts, 1 if d["side"] == "BUY" else -1, d["price"], d["size"],
                          f"{key}#{GMO_SEEN[key]}")
                    if len(GMO_SEEN) > 200_000:
                        GMO_SEEN.clear()
                elif "error" in d:
                    status("gmo", "server_error", d)
        finally:
            task.cancel()


BITFLYER = ["BTC_JPY", "XRP_JPY", "ETH_JPY", "XLM_JPY", "MONA_JPY", "ELF_JPY"]


async def bitflyer(products):
    url = "wss://ws.lightstream.bitflyer.com/json-rpc"
    async with websockets.connect(url, open_timeout=20, max_size=2**24) as ws:
        for p in products:
            for ch in (f"lightning_executions_{p}", f"lightning_board_snapshot_{p}", f"lightning_board_{p}"):
                await ws.send(json.dumps({"method": "subscribe", "params": {"channel": ch}}))
        status("bitflyer", "subscribed", len(products))
        while time.time() - T0 < DURATION:
            d = json.loads(await asyncio.wait_for(ws.recv(), 90))
            if d.get("method") != "channelMessage":
                continue
            ch, msg = d["params"]["channel"], d["params"]["message"]
            if ch.startswith("lightning_executions_"):
                p = ch[len("lightning_executions_"):]
                for e in msg:
                    ts = datetime.fromisoformat(e["exec_date"][:26].rstrip("Z") + "+00:00").timestamp() * 1000
                    side = 1 if e["side"] == "BUY" else (-1 if e["side"] == "SELL" else 0)
                    trade("bitflyer", p, ts, side, e["price"], e["size"], e["id"])
            elif ch.startswith("lightning_board_snapshot_"):
                p = ch[len("lightning_board_snapshot_"):]
                book("bitflyer", p).replace([(x["price"], x["size"]) for x in msg["bids"]],
                                            [(x["price"], x["size"]) for x in msg["asks"]])
            elif ch.startswith("lightning_board_"):
                p = ch[len("lightning_board_"):]
                b = book("bitflyer", p)
                if b.valid:
                    b.apply([(x["price"], x["size"]) for x in msg["bids"]], [(x["price"], x["size"]) for x in msg["asks"]])


COINCHECK = ["btc_jpy", "eth_jpy", "etc_jpy", "lsk_jpy", "xrp_jpy", "xem_jpy", "bch_jpy", "mona_jpy", "iost_jpy", "chz_jpy",
             "imx_jpy", "shib_jpy", "avax_jpy", "fnct_jpy", "wbtc_jpy", "bril_jpy", "doge_jpy", "pepe_jpy", "mask_jpy",
             "mana_jpy", "trx_jpy", "grt_jpy", "sol_jpy", "fpl_jpy", "sui_jpy"]


async def coincheck_rest(session, pairs):
    """差分だけでは板が崩れるので、2分ごとに REST の板で作り直す（1ペアずつ、1秒あける）。"""
    while time.time() - T0 < DURATION:
        for p in pairs:
            try:
                async with session.get(f"https://coincheck.com/api/order_books?pair={p}", headers=UA, timeout=20) as r:
                    if r.status == 200:
                        d = await r.json()
                        book("coincheck", p).replace(d["bids"], d["asks"])
            except Exception as e:
                status("coincheck", "rest_error", f"{p} {type(e).__name__}")
            await asyncio.sleep(1.0)
        await asyncio.sleep(max(0, 120 - len(pairs)))


async def coincheck(pairs):
    url = "wss://ws-api.coincheck.com/"
    async with aiohttp.ClientSession() as session:
        rest = asyncio.create_task(coincheck_rest(session, pairs))
        try:
            async with websockets.connect(url, open_timeout=20, max_size=2**24) as ws:
                for p in pairs:
                    await ws.send(json.dumps({"type": "subscribe", "channel": f"{p}-trades"}))
                    await ws.send(json.dumps({"type": "subscribe", "channel": f"{p}-orderbook"}))
                status("coincheck", "subscribed", len(pairs))
                while time.time() - T0 < DURATION:
                    d = json.loads(await asyncio.wait_for(ws.recv(), 120))
                    if isinstance(d, list) and d and isinstance(d[0], list):          # 約定（2次元配列）
                        for t in d:
                            if t[8] is not None:      # 板寄せ（Itayose）は taker がないので、向きなしで残す
                                trade("coincheck", t[2], int(t[0]) * 1000, 0, t[3], t[4], t[1])
                            else:
                                trade("coincheck", t[2], int(t[0]) * 1000, 1 if t[5] == "buy" else -1, t[3], t[4], t[1])
                    elif isinstance(d, list) and len(d) == 2 and isinstance(d[1], dict):  # 板の差分
                        b = book("coincheck", d[0])
                        if b.valid:
                            b.apply(d[1].get("bids", []), d[1].get("asks", []))
        finally:
            rest.cancel()


# -----------------------------------------------------------------------------
# 2秒ごとの板の記録と、30分ごとの保存
# -----------------------------------------------------------------------------
async def snapshots():
    while time.time() - T0 < DURATION:
        t = now_ms()
        for (ex, pair), b in list(BOOKS.items()):
            if not b.valid or not b.bids or not b.asks:
                continue
            if ex == "gmo" and t - b.updated > 120_000:       # GMO は変化がないと送られてこないことがあるので長め
                continue
            bt, at = b.top()
            key = (tuple(bt), tuple(at))
            if LAST_TOP.get((ex, pair)) == key:
                continue
            LAST_TOP[(ex, pair)] = key
            row = [ex, pair, t]
            for lv in range(DEPTH):
                row += [bt[lv][0] if lv < len(bt) else None, bt[lv][1] if lv < len(bt) else None]
            for lv in range(DEPTH):
                row += [at[lv][0] if lv < len(at) else None, at[lv][1] if lv < len(at) else None]
            SNAPS.append(row)
        await asyncio.sleep(SNAP_SEC - (time.time() % SNAP_SEC))


SNAP_COLS = ["ex", "pair", "ts"] + [f"b{c}{i}" for i in range(1, DEPTH + 1) for c in ("p", "s")] + \
            [f"a{c}{i}" for i in range(1, DEPTH + 1) for c in ("p", "s")]
TRADE_COLS = ["ex", "pair", "ts", "side", "price", "size", "id", "recv"]
STATUS_COLS = ["ts", "ex", "event", "detail"]


def to_table(rows, cols):
    data = list(zip(*rows)) if rows else [[] for _ in cols]
    arrays = []
    for c, v in zip(cols, data):
        if c in ("ex", "pair", "event"):
            arrays.append(pa.array(v, pa.string()).dictionary_encode())
        elif c in ("ts", "recv"):
            arrays.append(pa.array(v, pa.int64()))
        elif c == "side":
            arrays.append(pa.array(v, pa.int8()))
        elif c in ("id", "detail"):
            arrays.append(pa.array(v, pa.string()))
        elif c.startswith(("bs", "as")) or c == "size":
            arrays.append(pa.array(v, pa.float64()))
        else:
            arrays.append(pa.array(v, pa.float64()))
    return pa.table(arrays, names=cols)


def upload(paths, day):
    if not UPLOAD:
        return
    tag = f"data-{day}"
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    r = subprocess.run(["gh", "release", "view", tag, "-R", repo], capture_output=True)
    if r.returncode != 0:
        subprocess.run(["gh", "release", "create", tag, "-R", repo, "--title", tag,
                        "--notes", f"{day}（UTC）の板（上位5段、変化したときだけ）と約定。公開APIから。"], capture_output=True)
    for p in paths:
        for k in range(4):
            r = subprocess.run(["gh", "release", "upload", tag, str(p), "--clobber", "-R", repo], capture_output=True, text=True)
            if r.returncode == 0:
                break
            log("アップロード失敗", p.name, r.stderr[:200])
            time.sleep(10 * (k + 1))


def flush(final=False):
    global SNAPS, TRADES, STATUS
    snaps, trades, st = SNAPS, TRADES, STATUS
    SNAPS, TRADES, STATUS = [], [], []
    stamp = datetime.now(timezone.utc)
    day = stamp.strftime("%Y%m%d")
    folder = OUT / day
    folder.mkdir(parents=True, exist_ok=True)
    paths = []
    for name, rows, cols in (("book", snaps, SNAP_COLS), ("trades", trades, TRADE_COLS), ("status", st, STATUS_COLS)):
        p = folder / f"{name}_{stamp:%Y%m%dT%H%M%S}_{RUN_ID}.parquet"
        pq.write_table(to_table(rows, cols), p, compression="zstd", compression_level=9)
        paths.append(p)
    log(f"保存：板 {len(snaps)} 行、約定 {len(trades)} 件、記録 {len(st)} 件 → {sum(p.stat().st_size for p in paths) / 1e6:.2f} MB")
    th = threading.Thread(target=upload, args=(paths, day))
    th.start()
    if final:
        th.join()
    return th


async def flusher():
    last = time.time()
    while time.time() - T0 < DURATION:
        await asyncio.sleep(5)
        if time.time() - last >= FLUSH_SEC:
            flush()
            last = time.time()


async def handoff():
    """終わる少し前に次の実行を起動する（重ねて切れ目をなくす）。"""
    await asyncio.sleep(max(0, HANDOFF - (time.time() - T0)))
    if os.environ.get("GITHUB_ACTIONS"):
        r = subprocess.run(["gh", "workflow", "run", "record.yml", "-R", os.environ["GITHUB_REPOSITORY"], "--ref", "main"],
                           capture_output=True, text=True)
        status("all", "handoff", r.returncode if r.returncode else "next run dispatched")


async def main():
    pairs_bb = bitbank_pairs()
    syms_gmo = gmo_symbols()
    log("bitbank", len(pairs_bb), "GMO", len(syms_gmo), "bitFlyer", len(BITFLYER), "Coincheck", len(COINCHECK))
    tasks = [
        asyncio.create_task(forever("bitbank", lambda: bitbank(pairs_bb))),
        asyncio.create_task(forever("gmo", lambda: gmo(syms_gmo))),
        asyncio.create_task(forever("bitflyer", lambda: bitflyer(BITFLYER))),
        asyncio.create_task(forever("coincheck", lambda: coincheck(COINCHECK))),
        asyncio.create_task(snapshots()),
        asyncio.create_task(flusher()),
        asyncio.create_task(handoff()),
    ]
    while time.time() - T0 < DURATION:
        await asyncio.sleep(5)
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    status("all", "end")
    flush(final=True)


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

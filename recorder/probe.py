"""GitHub のサーバーから各取引所の公開API・WebSocketにつながるかを確かめ、公式ページを保存する。
APIキーは使わない。注文はしない（注文のための関数はこのリポジトリにない）。"""
import asyncio
import html
import json
import pathlib
import re
import sys
import time

import requests
import websockets

UA = {"User-Agent": "crypto-jp-recorder/0.1 (public market data research)"}
OUT = pathlib.Path("docs/raw")
OUT.mkdir(parents=True, exist_ok=True)

REST = {
    "bitbank_pairs": "https://api.bitbank.cc/v1/spot/pairs",
    "bitbank_tickers_jpy": "https://public.bitbank.cc/tickers_jpy",
    "bitbank_depth": "https://public.bitbank.cc/xrp_jpy/depth",
    "bitbank_tx": "https://public.bitbank.cc/xrp_jpy/transactions",
    "gmo_symbols": "https://api.coin.z.com/public/v1/symbols",
    "gmo_ticker": "https://api.coin.z.com/public/v1/ticker",
    "gmo_book": "https://api.coin.z.com/public/v1/orderbooks?symbol=XRP",
    "gmo_trades": "https://api.coin.z.com/public/v1/trades?symbol=XRP&page=1&count=100",
    "gmo_status": "https://api.coin.z.com/public/v1/status",
    "bitflyer_markets": "https://api.bitflyer.com/v1/markets",
    "bitflyer_board": "https://api.bitflyer.com/v1/board?product_code=XRP_JPY",
    "bitflyer_exec": "https://api.bitflyer.com/v1/executions?product_code=XRP_JPY&count=100",
    "coincheck_book": "https://coincheck.com/api/order_books?pair=xrp_jpy",
    "coincheck_trades": "https://coincheck.com/api/trades?pair=xrp_jpy&limit=100",
    "coincheck_ticker": "https://coincheck.com/api/ticker?pair=btc_jpy",
}

# 公式のページ（手数料・最小注文・回数制限）
PAGES = {
    "gmo_api_docs": "https://api.coin.z.com/docs/",
    "gmo_fee": "https://coin.z.com/jp/corporate/info/fee/",
    "bitflyer_api_docs": "https://lightning.bitflyer.com/docs?lang=ja",
    "bitflyer_fee": "https://bitflyer.com/ja-jp/s/commission",
    "coincheck_api_docs": "https://coincheck.com/ja/documents/exchange/api",
    "coincheck_fee": "https://coincheck.com/ja/exchange/fee",
    "coincheck_order_rules": "https://faq.coincheck.com/answer/687f631987e2e0e20860c083/",
    "coincheck_ratelimit_news": "https://corporate.coincheck.com/news/zBj-x_Xq",
    "bitbank_fee": "https://bitbank.cc/docs/fees/",
    "bitbank_api_readme": "https://raw.githubusercontent.com/bitbankinc/bitbank-api-docs/master/rest-api.md",
    "bitbank_public_api": "https://raw.githubusercontent.com/bitbankinc/bitbank-api-docs/master/public-api.md",
    "bitbank_pairs_doc": "https://raw.githubusercontent.com/bitbankinc/bitbank-api-docs/master/pairs.md",
}


def text_of(body):
    body = re.sub(r"(?is)<(script|style|noscript)[^>]*>.*?</\1>", " ", body)
    body = re.sub(r"(?i)<br\s*/?>|</(p|div|tr|li|h\d|table|section)>", "\n", body)
    body = re.sub(r"(?i)</t[dh]>", " | ", body)
    body = re.sub(r"<[^>]+>", " ", body)
    body = html.unescape(body)
    lines = [re.sub(r"[ \t\u3000]+", " ", x).strip() for x in body.splitlines()]
    return "\n".join(x for x in lines if x)


def rest():
    rows = []
    for name, url in REST.items():
        t0 = time.time()
        try:
            r = requests.get(url, headers=UA, timeout=20)
            ms = (time.time() - t0) * 1000
            rows.append(f"| {name} | {r.status_code} | {ms:.0f} | {len(r.content)} |")
            if r.ok and name in ("bitbank_pairs", "gmo_symbols", "bitflyer_markets", "bitbank_tickers_jpy", "gmo_ticker"):
                (OUT / f"{name}.json").write_text(json.dumps(r.json(), ensure_ascii=False, indent=1))
            if r.ok and name in ("bitbank_depth", "gmo_book", "bitflyer_board", "coincheck_book", "bitbank_tx", "gmo_trades",
                                 "bitflyer_exec", "coincheck_trades"):
                (OUT / f"sample_{name}.json").write_text(r.text[:4000])
        except Exception as e:
            rows.append(f"| {name} | {type(e).__name__} | | |")
    return rows


def pages():
    rows = []
    for name, url in PAGES.items():
        try:
            r = requests.get(url, headers={**UA, "Accept-Language": "ja"}, timeout=60)
            if not r.encoding or r.encoding.lower() == "iso-8859-1":
                r.encoding = "utf-8"          # 文字コードの指定がないページを正しく読む
            txt = r.text if url.endswith(".md") else text_of(r.text)
            (OUT / f"{name}.txt").write_text(f"取得元：{url}\n取得日時：{time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime())}\n"
                                              f"HTTP {r.status_code}\n\n{txt}")
            rows.append(f"| {name} | {r.status_code} | {len(txt)} |")
        except Exception as e:
            rows.append(f"| {name} | {type(e).__name__} | |")
    return rows


async def ws_one(name, url, subs, wait=12):
    t0 = time.time()
    try:
        async with websockets.connect(url, open_timeout=15, max_size=2**23) as ws:
            for s in subs:
                await ws.send(s)
                await asyncio.sleep(1.1)
            got = []
            end = time.time() + wait
            while time.time() < end and len(got) < 6:
                try:
                    m = await asyncio.wait_for(ws.recv(), timeout=max(0.1, end - time.time()))
                except asyncio.TimeoutError:
                    break
                if isinstance(m, bytes):
                    m = m.decode()
                if m == "2":           # socket.io の ping
                    await ws.send("3")
                    continue
                if m.startswith("0{"):  # socket.io の接続
                    await ws.send("40")
                    continue
                got.append(m[:300])
            (OUT / f"ws_{name}.txt").write_text("\n".join(got))
            return f"| {name} | 接続できた | {len(got)}通 | {(time.time() - t0):.1f}秒 |"
    except Exception as e:
        return f"| {name} | {type(e).__name__}: {str(e)[:80]} | | |"


async def ws_all():
    tests = [
        ("bitbank", "wss://stream.bitbank.cc/socket.io/?EIO=4&transport=websocket",
         ['42["join-room","transactions_xrp_jpy"]', '42["join-room","depth_whole_xrp_jpy"]']),
        ("gmo", "wss://api.coin.z.com/ws/public/v1",
         [json.dumps({"command": "subscribe", "channel": "trades", "symbol": "XRP"}),
          json.dumps({"command": "subscribe", "channel": "orderbooks", "symbol": "XRP"})]),
        ("bitflyer", "wss://ws.lightstream.bitflyer.com/json-rpc",
         [json.dumps({"method": "subscribe", "params": {"channel": "lightning_executions_XRP_JPY"}}),
          json.dumps({"method": "subscribe", "params": {"channel": "lightning_board_snapshot_XRP_JPY"}})]),
        ("coincheck", "wss://ws-api.coincheck.com/",
         [json.dumps({"type": "subscribe", "channel": "xrp_jpy-trades"}),
          json.dumps({"type": "subscribe", "channel": "xrp_jpy-orderbook"})]),
    ]
    # bitbank は socket.io の接続のあとに join する必要があるので、最初の数通で接続を済ませる
    return [await ws_one(*t) for t in tests]


def main():
    lines = ["# GitHub のサーバーからの接続確認", "", f"日時：{time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime())}", "",
             "## 公開API（REST）", "", "| 名前 | HTTP | ミリ秒 | バイト |", "|---|---|---|---|"]
    lines += rest()
    lines += ["", "## WebSocket", "", "| 取引所 | 結果 | 受け取った数 | 時間 |", "|---|---|---|---|"]
    lines += asyncio.run(ws_all())
    lines += ["", "## 公式のページ", "", "| 名前 | HTTP | 文字数 |", "|---|---|---|"]
    lines += pages()
    pathlib.Path("docs/connectivity.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    sys.exit(main())

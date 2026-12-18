# GitHub のサーバーからの接続確認

日時：2026-12-18 02:34:36 UTC

## 公開API（REST）

| 名前 | HTTP | ミリ秒 | バイト |
|---|---|---|---|
| bitbank_pairs | 200 | 725 | 69527 |
| bitbank_tickers_jpy | 200 | 300 | 7401 |
| bitbank_depth | 200 | 489 | 9245 |
| bitbank_tx | 200 | 500 | 6599 |
| gmo_symbols | 200 | 247 | 4443 |
| gmo_ticker | 200 | 378 | 4956 |
| gmo_book | 200 | 432 | 31374 |
| gmo_trades | 200 | 397 | 8589 |
| gmo_status | 200 | 457 | 80 |
| bitflyer_markets | 200 | 340 | 435 |
| bitflyer_board | 200 | 424 | 17314 |
| bitflyer_exec | 200 | 246 | 21967 |
| coincheck_book | 200 | 201 | 7404 |
| coincheck_trades | 200 | 228 | 12770 |
| coincheck_ticker | 200 | 92 | 129 |

## WebSocket

| 取引所 | 結果 | 受け取った数 | 時間 |
|---|---|---|---|
| bitbank | ConnectionClosedOK: received 1005 (no status received [internal]); then sent 1005 (no status receive | | |
| gmo | 接続できた | 6通 | 4.7秒 |
| bitflyer | 接続できた | 3通 | 14.5秒 |
| coincheck | 接続できた | 6通 | 4.3秒 |

## 公式のページ

| 名前 | HTTP | 文字数 |
|---|---|---|
| gmo_api_docs | 200 | 598098 |
| gmo_fee | 200 | 0 |
| bitflyer_api_docs | 200 | 36638 |
| bitflyer_fee | ReadTimeout | |
| coincheck_api_docs | 200 | 39778 |
| coincheck_fee | 200 | 3964 |
| coincheck_order_rules | 200 | 829 |
| coincheck_ratelimit_news | 200 | 34 |
| bitbank_fee | 200 | 0 |
| bitbank_api_readme | 200 | 57876 |
| bitbank_public_api | 200 | 10620 |
| bitbank_pairs_doc | 200 | 2275 |

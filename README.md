# crypto-jp-recorder

日本の登録暗号資産取引所（bitbank・GMOコイン・bitFlyer・Coincheck）の**公開API**から、板（上位5段）と約定を記録する。
研究用。APIキーは使わず、注文もしない（このリポジトリに注文のためのコードはない）。

## 保存のしかた（容量を抑える。2026-12-18 に決めた）
- 生データは **git に入れない**。リリース `data-YYYYMMDD`（UTC の日付）にだけ置く。
  GitHub のリリースは 1ファイル 2 GiB 未満・1つのリリースに 1,000 ファイルまでで、合計の容量の上限はない
  （[About releases](https://docs.github.com/en/repositories/releasing-projects-on-github/about-releases)）。
  リポジトリ本体（git）はコードと小さな文書だけなので、大きくならない。
- 記録中は30分ごとに小さなファイル（`book_` / `trades_` / `status_`）を置く（約100 MB/日）。
- **3日たった日**は `pack.yml`（毎日 03:17 UTC）が、種類ごとに1ファイル（`pack_book_` / `pack_trades_` / `pack_status_`）にまとめる。
  並べ替えと時刻の差分の符号化と zstd 15 で約半分（約50 MB/日）。中身は1行も変えず、行数が合ってから元を消す。
  あわせて1分ごとの集計 `agg_1m_`（約5 MB/日）を置く。
- **180日たった日**は、まとめた板と約定を消し、集計と接続の記録だけ残す。
- 見込み：生データは最大 約9 GB（180日 × 50 MB）、集計は1年で約2 GB。

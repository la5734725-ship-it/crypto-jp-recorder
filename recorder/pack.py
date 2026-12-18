"""保存のしかた（容量を抑える）。毎日1回、GitHub Actions（pack.yml）から動く。

1. 生データは git に入れない。リリース data-YYYYMMDD（UTC の日付）にだけ置く。
   GitHub のリリースは、1ファイル 2 GiB 未満・1つのリリースに 1,000 ファイルまで。合計の容量の上限はない。
2. 3日たった日（UTC）は、30分ごとの小さなファイルを、種類ごとに1つにまとめる（pack_book / pack_trades / pack_status）。
   並べ替え（取引所・ペア・時刻）と時刻の差分の符号化と zstd 15 で、板は約半分になる（2026-12-18 の6時間分で 28.2 → 13.6 MB）。
   中身は1行も変えない（記録の実行の番号 run も列に残す）。行数が合うことを確かめてから、元のファイルを消す。
3. 同時に、1分ごとの集計（agg_1m：仲値の四本値、スプレッド、最良気配の厚さ、約定の量）を作って置く。小さいのでずっと残す。
4. 180日たった日は、まとめた板と約定（pack_book / pack_trades）を消し、集計（agg_1m）と接続の記録（pack_status）だけ残す。
   シミュレーションの結果は edge-research の results/crypto/ に毎日残っている。

  python recorder/pack.py               # 3日より前の日をまとめる、180日より前の生データを消す
  python recorder/pack.py --dry         # 何をするかだけ出す
"""
import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

REPO = os.environ.get("GITHUB_REPOSITORY", "la5734725-ship-it/crypto-jp-recorder")
PIECE = re.compile(r"^(book|trades|status)_(\d{8}T\d{6})_(\w+)\.parquet$")
PACK = re.compile(r"^pack_(book|trades|status)_(\d{8})\.parquet$")
KEYS = {"book": ["ex", "pair", "ts"], "trades": ["ex", "pair", "ts"], "status": ["ts"]}
CUT_MS = 300_000     # 記録の実行が重なったところは、新しい実行がつながって5分たつまで古い実行を使う（edge-research と同じ）


def gh(*args, check=True):
    r = subprocess.run(["gh", *args], capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"gh {' '.join(args[:3])}: {r.stderr[:300]}")
    return r.stdout


def releases():
    out, page = [], 1
    while True:
        x = json.loads(gh("api", f"repos/{REPO}/releases?per_page=100&page={page}"))
        out += x
        if len(x) < 100:
            return out
        page += 1


def assets(rel_id):
    out, page = [], 1
    while True:
        x = json.loads(gh("api", f"repos/{REPO}/releases/{rel_id}/assets?per_page=100&page={page}"))
        out += x
        if len(x) < 100:
            return out
        page += 1


def fetch(url, path):
    for k in range(4):
        try:
            urllib.request.urlretrieve(url, path)
            return
        except Exception as e:     # noqa: BLE001
            if k == 3:
                raise
            print("取得のやり直し", path.name, e)


def to_plain(t):
    """辞書型の文字列の列を、ふつうの文字列にそろえる（ファイルごとに辞書が違うため）。"""
    cols = []
    for f in t.schema:
        c = t[f.name]
        cols.append(pc.cast(c, pa.string()) if pa.types.is_dictionary(f.type) else c)
    return pa.table(cols, names=t.column_names)


def write(t, path, kind):
    enc = {"ts": "DELTA_BINARY_PACKED"}
    if "recv" in t.column_names:
        enc["recv"] = "DELTA_BINARY_PACKED"
    dict_cols = [c for c in ("ex", "pair", "event", "run") if c in t.column_names]
    pq.write_table(t, path, compression="zstd", compression_level=15, row_group_size=2_000_000,
                   use_dictionary=dict_cols, column_encoding=enc)


def cut_overlap(t):
    """重なった実行の二重の行を除いた表（集計用。まとめたファイル自体は全部の行を残す）。"""
    if t.num_rows == 0:
        return t
    runs = t.group_by("run").aggregate([("ts", "min")]).sort_by("ts_min")
    names, starts = runs["run"].to_pylist(), runs["ts_min"].to_pylist()
    keep = None
    for i, (r, s) in enumerate(zip(names, starts)):
        m = pc.equal(t["run"], r)
        if i > 0:
            m = pc.and_(m, pc.greater_equal(t["ts"], s + CUT_MS))
        if i + 1 < len(names):
            m = pc.and_(m, pc.less(t["ts"], starts[i + 1] + CUT_MS))
        keep = m if keep is None else pc.or_(keep, m)
    return t.filter(keep)


def agg_1m(book, trades):
    """取引所・ペア・1分ごとの集計（ずっと残す小さいファイル）。"""
    b = cut_overlap(book)
    mid = pc.divide(pc.add(b["bp1"], b["ap1"]), 2.0)
    spr = pc.multiply(pc.divide(pc.subtract(b["ap1"], b["bp1"]), mid), 1e4)
    b = pa.table({"ex": b["ex"], "pair": b["pair"], "minute": pc.multiply(pc.divide(b["ts"], 60_000), 60_000),
                  "mid": mid, "spread_bps": spr,
                  "bid1_jpy": pc.multiply(b["bp1"], b["bs1"]), "ask1_jpy": pc.multiply(b["ap1"], b["as1"])})
    g = b.group_by(["ex", "pair", "minute"], use_threads=False).aggregate(
        [("mid", "first"), ("mid", "max"), ("mid", "min"), ("mid", "last"), ("spread_bps", "mean"),
         ("bid1_jpy", "mean"), ("ask1_jpy", "mean"), ("mid", "count")])
    g = g.rename_columns(["ex", "pair", "minute", "mid_open", "mid_high", "mid_low", "mid_close", "spread_bps",
                          "bid1_jpy", "ask1_jpy", "book_updates"])
    if trades.num_rows:
        tr = cut_overlap(trades)
        idx = pc.unique(pc.binary_join_element_wise(tr["ex"], tr["pair"], tr["id"], "|"))
        if len(idx) < tr.num_rows:     # 同じ約定が2つの実行に入っていたら1つにする
            key = pc.binary_join_element_wise(tr["ex"], tr["pair"], tr["id"], "|")
            first = pc.index_in(idx, key)
            tr = tr.take(first)
        jpy = pc.multiply(tr["price"], tr["size"])
        buy = pc.equal(tr["side"], 1)
        sell = pc.equal(tr["side"], -1)
        t = pa.table({"ex": tr["ex"], "pair": tr["pair"], "minute": pc.multiply(pc.divide(tr["ts"], 60_000), 60_000),
                      "trades": pa.array([1] * tr.num_rows, pa.int32()),
                      "buy_size": pc.if_else(buy, tr["size"], 0.0), "sell_size": pc.if_else(sell, tr["size"], 0.0),
                      "buy_jpy": pc.if_else(buy, jpy, 0.0), "sell_jpy": pc.if_else(sell, jpy, 0.0)})
        h = t.group_by(["ex", "pair", "minute"], use_threads=False).aggregate(
            [("trades", "sum"), ("buy_size", "sum"), ("sell_size", "sum"), ("buy_jpy", "sum"), ("sell_jpy", "sum")])
        h = h.rename_columns(["ex", "pair", "minute", "trades", "buy_size", "sell_size", "buy_jpy", "sell_jpy"])
        g = g.join(h, ["ex", "pair", "minute"], join_type="full outer")
    return g.sort_by([("ex", "ascending"), ("pair", "ascending"), ("minute", "ascending")])


def pack_day(rel, files, tmp, dry):
    """1日分の小さなファイルをまとめる。行数が合ったら元を消す。"""
    tag = rel["tag_name"]
    day = tag.split("-")[1]
    pieces = [a for a in files if PIECE.match(a["name"])]
    packs = {PACK.match(a["name"]).group(1): a for a in files if PACK.match(a["name"])}
    if not pieces:
        return
    print(f"{tag}：小さなファイル {len(pieces)} 個（{sum(a['size'] for a in pieces) / 1e6:.1f} MB）をまとめる")
    if dry:
        return
    d = Path(tmp) / day
    d.mkdir(exist_ok=True)
    tables, rows_in = {}, {}
    for kind in ("book", "trades", "status"):
        parts = []
        if kind in packs:      # 前にまとめた分のあとに届いたファイルがあれば、合わせてまとめ直す
            p = d / packs[kind]["name"]
            fetch(packs[kind]["browser_download_url"], p)
            parts.append(to_plain(pq.read_table(p)))
        for a in pieces:
            m = PIECE.match(a["name"])
            if m.group(1) != kind:
                continue
            p = d / a["name"]
            fetch(a["browser_download_url"], p)
            t = to_plain(pq.read_table(p))
            parts.append(t.append_column("run", pa.array([m.group(3)] * t.num_rows, pa.string())))
        if not parts:
            continue
        t = pa.concat_tables(parts, promote_options="default")
        rows_in[kind] = t.num_rows
        tables[kind] = t.sort_by([(k, "ascending") for k in KEYS[kind]] + [("run", "ascending")])
    out = []
    for kind, t in tables.items():
        p = d / f"pack_{kind}_{day}.parquet"
        write(t, p, kind)
        back = pq.read_table(p)
        if back.num_rows != rows_in[kind]:
            raise RuntimeError(f"{p.name}：行数が合わない {back.num_rows} != {rows_in[kind]}")
        out.append(p)
    if "book" in tables:
        p = d / f"agg_1m_{day}.parquet"
        pq.write_table(agg_1m(tables["book"], tables.get("trades", pa.table({}))), p,
                       compression="zstd", compression_level=15)
        out.append(p)
    for p in out:
        gh("release", "upload", tag, str(p), "--clobber", "-R", REPO)
    now = {a["name"]: a for a in assets(rel["id"])}
    for p in out:     # 置けたことを確かめてから元を消す
        if p.name not in now or now[p.name]["size"] != p.stat().st_size or now[p.name]["state"] != "uploaded":
            raise RuntimeError(f"{p.name} が置けていないので、元のファイルを消さない")
    for a in pieces:
        gh("api", "-X", "DELETE", f"repos/{REPO}/releases/assets/{a['id']}")
    size = sum(p.stat().st_size for p in out)
    print(f"  → {', '.join(f'{p.name} {p.stat().st_size / 1e6:.1f} MB' for p in out)}（合計 {size / 1e6:.1f} MB）")
    for p in d.iterdir():
        p.unlink()


def expire_day(rel, files, dry):
    """古い日は、まとめた板と約定を消す（集計と接続の記録は残す）。"""
    old = [a for a in files if re.match(r"^pack_(book|trades)_\d{8}\.parquet$", a["name"])]
    if not old:
        return
    print(f"{rel['tag_name']}：古いので板と約定の生データを消す（{sum(a['size'] for a in old) / 1e6:.1f} MB）。集計は残す")
    if dry:
        return
    if not any(a["name"].startswith("agg_1m_") for a in files):
        print("  集計がないので消さない")
        return
    for a in old:
        gh("api", "-X", "DELETE", f"repos/{REPO}/releases/assets/{a['id']}")
    note = (rel.get("body") or "") + "\n\n保存期間を過ぎたので、板と約定の生データは消した。1分ごとの集計（agg_1m）と接続の記録は残している。"
    gh("api", "-X", "PATCH", f"repos/{REPO}/releases/{rel['id']}", "-f", f"body={note.strip()}")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--older-than", type=int, default=3, help="この日数より前の日（UTC）をまとめる")
    ap.add_argument("--retain", type=int, default=180, help="この日数より前の日は、板と約定の生データを消す")
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args(argv)
    today = datetime.now(timezone.utc).date()
    total = 0
    with tempfile.TemporaryDirectory() as tmp:
        for rel in sorted(releases(), key=lambda r: r["tag_name"]):
            m = re.match(r"^data-(\d{8})$", rel["tag_name"])
            if not m:
                continue
            day = datetime.strptime(m.group(1), "%Y%m%d").date()
            files = assets(rel["id"])
            if day <= today - timedelta(days=a.retain):
                expire_day(rel, files, a.dry)
            elif day <= today - timedelta(days=a.older_than):
                pack_day(rel, files, tmp, a.dry)
            total += sum(x["size"] for x in assets(rel["id"])) if not a.dry else sum(x["size"] for x in files)
    print(f"リリースの合計：{total / 1e9:.2f} GB")
    return 0


if __name__ == "__main__":
    sys.exit(main())

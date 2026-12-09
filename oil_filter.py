#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""把 dukascopy-node 抓的原油 tick CSV 过滤成我们要的日文件。

输入（dukascopy-node -v -f csv 的输出）：
    timestamp,askPrice,bidPrice,askVolume,bidVolume
    1605488400026,43.119,43.069,0.000036,0.0000272
    （timestamp 是毫秒 UTC）

输出（与 data/duka_daily 完全一致的列与格式）：
    timestamp,ask,bid,ask_volume,bid_volume
    2020-11-16 01:00:00.026,43.119,43.069,0.000036,0.000027

只输出 --days 指定的日期（这些是本地无量日），其余行丢弃——这样一年 4.8M 行
的 CSV 最终只落地几十个小文件，artifact 不会爆。

用法：
    oil_filter.py --sym BRENTCMDUSD --csv dl/brentcmdusd-tick-....csv --days-file days.txt --out out
"""
import argparse
import csv
import datetime
import glob
import gzip
import io
import json
import os
import sys


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sym", required=True)
    ap.add_argument("--csv", default="", help="单个 csv；留空则扫 --dir")
    ap.add_argument("--dir", default="dl")
    ap.add_argument("--days-file", required=True)
    ap.add_argument("--out", default="out")
    args = ap.parse_args()

    want = {x.strip() for x in open(args.days_file).read().replace(",", "\n").split() if x.strip()}
    print("需要输出 %d 天" % len(want))

    files = [args.csv] if args.csv else sorted(glob.glob(os.path.join(args.dir, "*.csv")))
    if not files:
        print("没有找到 CSV")
        return 1
    print("输入 CSV:", files)

    os.makedirs(args.out, exist_ok=True)
    status = {}
    total_rows = 0

    for path in files:
        with open(path, newline="", encoding="utf-8", errors="replace") as fh:
            r = csv.reader(fh)
            try:
                head = next(r)
            except StopIteration:
                print("  空文件，跳过:", os.path.basename(path), flush=True)
                continue
            if not head:
                print("  无表头，跳过:", os.path.basename(path), flush=True)
                continue
            idx = {c.strip(): i for i, c in enumerate(head)}
            need = ["timestamp", "askPrice", "bidPrice", "askVolume", "bidVolume"]
            miss = [c for c in need if c not in idx]
            if miss:
                print("  表头缺列，跳过:", os.path.basename(path), miss, "实际", head, flush=True)
                continue
            ti, ai, bi, avi, bvi = (idx[c] for c in need)

            cur_day = None
            buf = []
            wrote = 0

            def flush(day, rows):
                if not rows:
                    return
                rows.sort(key=lambda x: x[0])
                p = os.path.join(args.out, "%s_%s.csv.gz" % (args.sym, day))
                b = io.BytesIO()
                with gzip.GzipFile(fileobj=b, mode="wb", mtime=0, compresslevel=6) as g:
                    g.write(b"timestamp,ask,bid,ask_volume,bid_volume\n")
                    for ts, a, bb, av, bv in rows:
                        g.write(("%s,%.3f,%.3f,%.6f,%.6f\n" % (ts, a, bb, av, bv)).encode())
                with open(p + ".part", "wb") as fo:
                    fo.write(b.getvalue())
                os.replace(p + ".part", p)
                volsum = sum(x[3] + x[4] for x in rows)
                status[day] = {"rows": len(rows), "volsum": round(volsum, 6),
                               "complete": True, "src": "dukascopy-node -v"}
                print("  %s rows=%d volsum=%.6f" % (day, len(rows), volsum), flush=True)

            for row in r:
                total_rows += 1
                try:
                    ms = int(row[ti])
                except Exception:
                    continue
                dt = datetime.datetime(1970, 1, 1) + datetime.timedelta(milliseconds=ms)
                day = dt.strftime("%Y-%m-%d")
                if day != cur_day:
                    if cur_day in want:
                        flush(cur_day, buf)
                    buf = []
                    cur_day = day
                if day not in want:
                    continue
                ts = dt.strftime("%Y-%m-%d %H:%M:%S.") + "%03d" % (dt.microsecond // 1000)
                try:
                    buf.append((ts, float(row[ai]), float(row[bi]),
                                float(row[avi]), float(row[bvi])))
                except Exception:
                    continue
            if cur_day in want:
                flush(cur_day, buf)

    with open(os.path.join(args.out, "status.json"), "w") as f:
        json.dump({"sym": args.sym, "days": status}, f, ensure_ascii=False, indent=1)

    print("读完 %d 行，输出 %d 天，缺 %d 天"
          % (total_rows, len(status), len(want) - len(status)))
    missing = sorted(want - set(status))
    if missing:
        print("未覆盖:", ",".join(missing[:20]), "..." if len(missing) > 20 else "")
    return 0


if __name__ == "__main__":
    sys.exit(main())

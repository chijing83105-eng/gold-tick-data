#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Dukascopy bi5 直连采集器（不依赖 dukascopy-node）。

为什么要自己写：
1. dukascopy-node 默认 UA 被 Dukascopy 拒（返回 429 / 0 字节），这是 12-09 探针
   0 字节的真正原因；带浏览器 UA + Referer 后同一 URL 返回 200。
2. 自己抓可以精确控制并发、重试与「每小时是否真的拿到数据」，
   而不是像 dukascopy-node 那样把 429/503 静默当空结果跳过整小时。

解码格式（已用 LIGHTCMDUSD 2023-05-10 00h 逐条核对 737/737、0 mismatch）：
    每条 20 字节，大端：time(4, 小时内毫秒) price_ask(4) price_bid(4) vol_ask(f32) vol_bid(f32)
    价格 = 整数 / 1000（三位小数），量 = float32（单位百万）

用法：
    fetch_bi5.py --sym LIGHTCMDUSD --from 2013-10-01 --to 2013-10-31 --out DIR
输出：DIR/<SYM>_<date>.csv.gz，列与 data/duka_daily 完全一致。
"""
import argparse
import concurrent.futures as cf
import datetime
import gzip
import io
import lzma
import os
import struct
import subprocess
import sys
import tempfile
import time

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
REF = "https://www.dukascopy.com/"
BASE = "https://datafeed.dukascopy.com/datafeed"
SCALE = {"XAUUSD": 1000.0, "LIGHTCMDUSD": 1000.0, "BRENTCMDUSD": 1000.0}


def url_of(sym, d, h):
    # Dukascopy 月份 0-based：1 月 = 00
    return "%s/%s/%04d/%02d/%02d/%02dh_ticks.bi5" % (BASE, sym, d.year, d.month - 1, d.day, h)


def curl_one(sym, d, h, tries=4):
    """抓一个小时，返回 (code, bytes) 或 None。"""
    u = url_of(sym, d, h)
    last = None
    for i in range(tries):
        with tempfile.NamedTemporaryFile(suffix=".bi5", delete=False) as f:
            p = f.name
        r = subprocess.run(["curl", "-sS", "-m", "30", "-A", UA, "-e", REF,
                            "-o", p, "-w", "%{http_code}", u],
                           capture_output=True, text=True)
        code = (r.stdout or "0").strip()
        size = os.path.getsize(p) if os.path.exists(p) else 0
        if code == "200":
            with open(p, "rb") as fh:
                raw = fh.read()
            os.unlink(p)
            return raw, code, size
        os.unlink(p)
        last = (code, size)
        if code == "404":       # 该小时真的没有数据，不必重试
            return None, code, 0
        # 429/503/000 都是限流或瞬断，退避重试
        time.sleep(1.5 * (i + 1))
    return None, last[0] if last else "0", last[1] if last else 0


def decode(raw, d, h, scale):
    """返回 [(ts_str, ask, bid, av, bv)]，按记录顺序。"""
    try:
        blob = lzma.decompress(raw)
    except Exception:
        return []
    n = len(blob) // 20
    base = datetime.datetime(d.year, d.month, d.day, h)
    out = []
    for i in range(n):
        t, pa, pb = struct.unpack(">III", blob[i * 20:i * 20 + 12])
        av, bv = struct.unpack(">ff", blob[i * 20 + 12:i * 20 + 20])
        ts = base + datetime.timedelta(milliseconds=t)
        out.append((ts.strftime("%Y-%m-%d %H:%M:%S.") + "%03d" % (ts.microsecond // 1000),
                    pa / scale, pb / scale, av, bv))
    return out


def fetch_day(sym, d, par=6):
    """抓一天 24 小时，返回 (rows, hours_ok, hours_404, hours_fail, stats)。"""
    scale = SCALE.get(sym, 1000.0)
    rows = []
    codes = {}
    with cf.ThreadPoolExecutor(par) as ex:
        futs = {ex.submit(curl_one, sym, d, h): h for h in range(24)}
        for f in cf.as_completed(futs):
            h = futs[f]
            raw, code, size = f.result()
            codes[code] = codes.get(code, 0) + 1
            if raw:
                rows.extend(decode(raw, d, h, scale))
    rows.sort(key=lambda r: r[0])
    ok = codes.get("200", 0)
    h404 = codes.get("404", 0)
    fail = sum(v for k, v in codes.items() if k not in ("200", "404"))
    return rows, ok, h404, fail, codes


def write_csv(path, rows):
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0, compresslevel=6) as g:
        g.write(b"timestamp,ask,bid,ask_volume,bid_volume\n")
        for ts, a, b, av, bv in rows:
            g.write(("%s,%.3f,%.3f,%.6f,%.6f\n" % (ts, a, b, av, bv)).encode())
    tmp = path + ".part"
    with open(tmp, "wb") as f:
        f.write(buf.getvalue())
    os.replace(tmp, path)
    return len(buf.getvalue())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sym", required=True)
    ap.add_argument("--from", dest="frm", required=True)
    ap.add_argument("--to", dest="to", required=True)
    ap.add_argument("--out", default="/tmp/bi5out")
    ap.add_argument("--par", type=int, default=6)
    ap.add_argument("--sleep", type=float, default=0.0, help="天与天之间的间隔秒")
    ap.add_argument("--skip-weekend", action="store_true", default=True)
    args = ap.parse_args()

    os.makedirs(args.out, exist_ok=True)
    d0 = datetime.date.fromisoformat(args.frm)
    d1 = datetime.date.fromisoformat(args.to)
    cur = d0
    while cur <= d1:
        if cur.weekday() == 5 and cur != d0:          # 周六无报价（周日 23 点才开始）
            cur += datetime.timedelta(days=1)
            continue
        rows, ok, h404, fail, codes = fetch_day(args.sym, cur, args.par)
        outp = os.path.join(args.out, "%s_%s.csv.gz" % (args.sym, cur.isoformat()))
        if rows:
            nbytes = write_csv(outp, rows)
            print("%s rows=%d hours_ok=%d 404=%d fail=%d bytes=%d codes=%s"
                  % (cur, len(rows), ok, h404, fail, nbytes, codes), flush=True)
        else:
            print("%s EMPTY hours_ok=%d 404=%d fail=%d codes=%s"
                  % (cur, ok, h404, fail, codes), flush=True)
        cur += datetime.timedelta(days=1)
        if args.sleep:
            time.sleep(args.sleep)


if __name__ == "__main__":
    main()

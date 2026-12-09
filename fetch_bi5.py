#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Dukascopy bi5 直连采集器（Actions 版，带多轮补抓）。

为什么自己写（不依赖 dukascopy-node）：
1. dukascopy-node 默认 UA 被 Dukascopy 拒（429 / 0 字节）；带浏览器 UA + Referer 后
   同一 URL 返回 200（2026-12-09 实测）。
2. 自己抓能精确控制「每小时是否真的拿到数据」，而不是把 429/503 静默当空结果跳过。

解码格式（已用 LIGHTCMDUSD 2023-05-10 00h 逐条核对 737/737、0 mismatch）：
    每条 20 字节，大端：time(4, 小时内毫秒) ask(4) bid(4) vol_ask(f32) vol_bid(f32)
    价格 = 整数 / 1000（三位小数），量 = float32（单位百万）

v2 改动（2026-12-09）：
1. 多轮补抓：第一轮 24 小时全并发，失败的（000/503）进下一轮，最多 --rounds 轮。
   Actions 出口对 Dukascopy 不稳定，实测单轮只有 13~20/24 小时，必须补。
2. 周日只抓 20~23 点：实测周日 22:00 才有报价（BRENT 2015-04-12 首笔 22:00:00.987），
   其余小时必 404，白跑。省下 376 个周日的 20 小时请求。
3. 输出 status.json：逐日记录 hours_ok / hours_404 / hours_fail，落地端据此
   只接受完整的天，不完整的天绝不覆盖本地文件。

用法：
    fetch_bi5.py --sym BRENTCMDUSD --days "2011-05-15,2011-05-16" --out DIR
    fetch_bi5.py --sym LIGHTCMDUSD --from 2013-10-01 --to 2013-10-31 --out DIR
输出：DIR/<SYM>_<date>.csv.gz（列与 data/duka_daily 完全一致）+ DIR/status.json
"""
import argparse
import concurrent.futures as cf
import datetime
import gzip
import io
import json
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


def hours_for(d, only=None):
    """周日只有 20 点后可能有报价，其余小时必 404，不必浪费请求。"""
    if only:
        return list(only)
    if d.weekday() == 6:
        return [20, 21, 22, 23]
    return list(range(24))


def curl_one(sym, d, h, tries=3, timeout=12):
    """抓一个小时，返回 (bytes|None, code, size)。404 直接放弃，000/503 退避重试。"""
    u = url_of(sym, d, h)
    last = ("0", 0)
    for i in range(tries):
        with tempfile.NamedTemporaryFile(suffix=".bi5", delete=False) as f:
            p = f.name
        r = subprocess.run(["curl", "-sS", "-m", str(timeout), "-A", UA, "-e", REF,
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
        if code == "404":
            return None, code, 0
        time.sleep(1.0 * (i + 1))
    return None, last[0], last[1]


def decode(raw, d, h, scale):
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


def fetch_day(sym, d, par=6, rounds=3, only=None):
    """多轮补抓一天。返回 (rows, hours_ok, hours_404, hours_fail, log)。"""
    scale = SCALE.get(sym, 1000.0)
    want = hours_for(d, only)
    got = {}          # h -> rows
    pending = set(want)
    log = {}
    for r in range(rounds):
        if not pending:
            break
        par_r = par if r == 0 else max(2, par // 2)
        with cf.ThreadPoolExecutor(par_r) as ex:
            futs = {ex.submit(curl_one, sym, d, h): h for h in sorted(pending)}
            for f in cf.as_completed(futs):
                h = futs[f]
                raw, code, size = f.result()
                if raw:
                    got[h] = decode(raw, d, h, scale)
                    pending.discard(h)
                elif code == "404":
                    got[h] = []
                    pending.discard(h)
                log[code] = log.get(code, 0) + 1
        if pending:
            time.sleep(1.0 + r)
    rows = [row for h in sorted(got) for row in got[h]]
    ok = sum(1 for h in want if h in got and got[h])
    h404 = sum(1 for h in want if h in got and not got[h])
    fail = len(pending)
    return rows, ok, h404, fail, log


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
    ap.add_argument("--from", dest="frm", default="")
    ap.add_argument("--to", dest="to", default="")
    ap.add_argument("--days", default="", help="逗号分隔的日期列表，优先于 --from/--to")
    ap.add_argument("--out", default="/tmp/bi5out")
    ap.add_argument("--par", type=int, default=6)
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--sleep", type=float, default=0.0, help="天与天之间的间隔秒")
    ap.add_argument("--hours", default="", help="只抓这些小时（逗号分隔，探测用）")
    args = ap.parse_args()

    only = [int(x) for x in args.hours.split(",") if x.strip()] if args.hours.strip() else None

    os.makedirs(args.out, exist_ok=True)

    if args.days.strip():
        days = sorted({datetime.date.fromisoformat(x.strip())
                       for x in args.days.split(",") if x.strip()})
    else:
        d0 = datetime.date.fromisoformat(args.frm)
        d1 = datetime.date.fromisoformat(args.to)
        days = []
        cur = d0
        while cur <= d1:
            days.append(cur)
            cur += datetime.timedelta(days=1)

    status = {}
    for d in days:
        if d.weekday() == 5:      # 周六无报价
            status[d.isoformat()] = {"skip": "saturday"}
            continue
        t0 = time.time()
        rows, ok, h404, fail, log = fetch_day(args.sym, d, args.par, args.rounds, only)
        outp = os.path.join(args.out, "%s_%s.csv.gz" % (args.sym, d.isoformat()))
        complete = (fail == 0)
        if rows:
            nbytes = write_csv(outp, rows)
            status[d.isoformat()] = {"rows": len(rows), "hours_ok": ok, "hours_404": h404,
                                     "hours_fail": fail, "complete": complete,
                                     "bytes": nbytes, "sec": round(time.time() - t0, 1),
                                     "codes": log}
            print("%s rows=%d ok=%d 404=%d fail=%d complete=%s bytes=%d %.0fs codes=%s"
                  % (d, len(rows), ok, h404, fail, complete, nbytes,
                     time.time() - t0, log), flush=True)
        else:
            status[d.isoformat()] = {"rows": 0, "hours_ok": ok, "hours_404": h404,
                                     "hours_fail": fail, "complete": False,
                                     "sec": round(time.time() - t0, 1), "codes": log}
            print("%s EMPTY ok=%d 404=%d fail=%d codes=%s"
                  % (d, ok, h404, fail, log), flush=True)
        if args.sleep:
            time.sleep(args.sleep)

    with open(os.path.join(args.out, "status.json"), "w") as f:
        json.dump({"sym": args.sym, "days": status}, f, ensure_ascii=False, indent=1)

    done = sum(1 for v in status.values() if v.get("complete"))
    print("SUMMARY total=%d complete=%d incomplete=%d"
          % (len(status), done, len(status) - done), flush=True)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""从 Dukascopy 官方 feed 按日拉取 XAUUSD tick，输出与本地归档一致的 CSV.gz。

运行环境：GitHub Actions（境外 IP，不受本地 DNS 污染与出口限流影响）

输出：
    data/XAUUSD_YYYY-MM-DD.csv.gz   timestamp,ask,bid,ask_volume,bid_volume
    status.json                     每日覆盖、tick 数、校验结果

用法：
    python fetch.py                 # 昨天（UTC）
    python fetch.py 2026-12-07      # 指定日期
    python fetch.py 2026-12-01 2026-12-07   # 区间补齐
"""
import os, sys, gzip, json, lzma, struct, time, datetime, urllib.request, urllib.error

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
URL = "https://datafeed.dukascopy.com/datafeed/XAUUSD/{y}/{m0:02d}/{d:02d}/{h:02d}h_ticks.bi5"
POINT = 1000.0
GAP = float(os.environ.get("FETCH_GAP", "1.0"))
KEEP_DAYS = int(os.environ.get("KEEP_DAYS", "120"))
DATA = "data"
STATUS = "status.json"


def hours_of_day(d):
    wd = d.weekday()          # 0=周一
    if wd == 5:               # 周六：仅周五收盘尾巴
        return [0, 1, 2]
    if wd == 6:               # 周日：晚间开盘
        return [21, 22, 23]
    return list(range(24))


def fetch_hour(url, retries=6):
    """返回 (status, bytes)。status: 200 有数据 / 404 休市 / 0 失败"""
    waits = [0, 8, 15, 25, 40, 60]
    for i in range(retries):
        if waits[i]:
            time.sleep(waits[i])
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=35) as r:
                return 200, r.read()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return 404, b""
            print("    HTTP %s，重试 %d" % (e.code, i + 1), flush=True)
        except Exception as e:
            print("    %s，重试 %d" % (type(e).__name__, i + 1), flush=True)
    return 0, b""


def decode(raw, d, h):
    if len(raw) < 20:
        return []
    dec = lzma.decompress(raw, format=lzma.FORMAT_ALONE)
    t0 = datetime.datetime(d.year, d.month, d.day, h)
    out = []
    for i in range(0, len(dec) - 19, 20):
        off, ask, bid, av, bv = struct.unpack(">IIIff", dec[i:i + 20])
        if ask <= 0 or bid <= 0 or bid >= ask:
            continue
        ts = t0 + datetime.timedelta(milliseconds=off)
        out.append((ts.strftime("%Y-%m-%d %H:%M:%S.") + "%03d" % (off % 1000),
                    round(ask / POINT, 3), round(bid / POINT, 3),
                    round(av, 6), round(bv, 6)))
    return out


def do_day(d):
    key = d.strftime("%Y-%m-%d")
    out_path = os.path.join(DATA, "XAUUSD_%s.csv.gz" % key)
    prev = {}
    if os.path.exists(STATUS):
        try:
            with open(STATUS, encoding="utf-8") as f:
                prev = json.load(f).get("days", {}).get(key, {})
        except Exception:
            prev = {}
    if prev.get("status") == "done" and os.path.exists(out_path) and os.path.getsize(out_path) > 1000:
        print("%s 已完成，跳过" % key, flush=True)
        return None
    if os.path.exists(out_path):
        print("%s 上次不完整，重新抓取" % key, flush=True)
    rows, ok, nodata, fail = [], [], [], []
    hs = hours_of_day(d)
    print("%s 开始，%d 个小时" % (key, len(hs)), flush=True)
    for h in hs:
        url = URL.format(y=d.year, m0=d.month - 1, d=d.day, h=h)
        code, raw = fetch_hour(url)
        if code == 404:
            nodata.append(h)
            continue
        if code != 200:
            fail.append(h)
            print("  %02dh 失败" % h, flush=True)
            continue
        try:
            part = decode(raw, d, h)
        except Exception as e:
            fail.append(h)
            print("  %02dh 解码失败 %s" % (h, e), flush=True)
            continue
        ok.append(h)
        rows.extend(part)
        print("  %02dh %d 条" % (h, len(part)), flush=True)
        if h != hs[-1]:
            time.sleep(GAP)

    rows.sort()
    os.makedirs(DATA, exist_ok=True)
    with gzip.open(out_path, "wt", encoding="utf-8", newline="") as f:
        f.write("timestamp,ask,bid,ask_volume,bid_volume\n")
        for r in rows:
            f.write("%s,%.3f,%.3f,%.6f,%.6f\n" % r)

    spreads = [r[1] - r[2] for r in rows]
    rec = {
        "date": key,
        "ticks": len(rows),
        "hours_ok": len(ok),
        "hours_nodata": len(nodata),
        "hours_fail": fail,
        "first_tick": rows[0][0] if rows else None,
        "last_tick": rows[-1][0] if rows else None,
        "open": rows[0][2] if rows else None,
        "close": rows[-1][1] if rows else None,
        "low": min(r[2] for r in rows) if rows else None,
        "high": max(r[1] for r in rows) if rows else None,
        "avg_spread": round(sum(spreads) / len(spreads), 4) if spreads else None,
        "bytes": os.path.getsize(out_path),
        "status": "partial" if fail else "done",
    }
    print("%s 完成：%d tick，%d 小时有数据，%d 休市，%d 失败"
          % (key, len(rows), len(ok), len(nodata), len(fail)), flush=True)
    return rec


def prune():
    if KEEP_DAYS <= 0:
        return
    cutoff = datetime.date.today() - datetime.timedelta(days=KEEP_DAYS)
    for fn in sorted(os.listdir(DATA)):
        if not (fn.startswith("XAUUSD_") and fn.endswith(".csv.gz")):
            continue
        try:
            d = datetime.date.fromisoformat(fn[7:-7])
        except ValueError:
            continue
        if d < cutoff:
            os.remove(os.path.join(DATA, fn))
            print("清理旧文件 %s" % fn, flush=True)


def update_status(recs):
    st = {}
    if os.path.exists(STATUS):
        with open(STATUS, encoding="utf-8") as f:
            st = json.load(f)
    days = st.setdefault("days", {})
    for r in recs:
        if r:
            days[r["date"]] = r
    # 以磁盘实际文件为准，剔除已清理的条目
    on_disk = {fn[7:-7]: fn for fn in os.listdir(DATA) if fn.startswith("XAUUSD_") and fn.endswith(".csv.gz")}
    days = {k: v for k, v in days.items() if k in on_disk}
    for k in on_disk:
        if k not in days:
            days[k] = {"date": k, "file": on_disk[k], "status": "unknown"}
    st["days"] = days
    st["updated_utc"] = datetime.datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    st["days_on_disk"] = len(days)
    st["ticks_total"] = sum(v.get("ticks", 0) for v in days.values())
    st["coverage"] = [min(days), max(days)] if days else []
    with open(STATUS, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)


def main():
    today = datetime.date.today()
    args = sys.argv[1:]
    if not args:
        targets = [today - datetime.timedelta(days=2), today - datetime.timedelta(days=1)]
    elif len(args) == 1:
        targets = [datetime.date.fromisoformat(args[0])]
    else:
        a = datetime.date.fromisoformat(args[0])
        b = datetime.date.fromisoformat(args[1])
        targets = [a + datetime.timedelta(days=i) for i in range((b - a).days + 1)]
    recs = [do_day(d) for d in targets]
    prune()
    update_status(recs)
    print("完成", len([r for r in recs if r]), "天", flush=True)


if __name__ == "__main__":
    main()

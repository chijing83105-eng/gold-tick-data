#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""从 Dukascopy 官方 feed 按日拉取 tick，输出与本地归档一致的 CSV.gz。

支持多品种（环境变量 SYMBOLS，逗号分隔）：
    XAUUSD        现货黄金 XAU/USD
    BRENTCMDUSD   布伦特原油 BRENT.CMD/USD
    LIGHTCMDUSD   WTI 轻质原油 LIGHT.CMD/USD

运行环境：GitHub Actions（境外 IP，不受本地 DNS 污染与出口限流影响）

输出：
    data/<SYMBOL>_YYYY-MM-DD.csv.gz   timestamp,ask,bid,ask_volume,bid_volume
    status_<SYMBOL>.json              每日覆盖、tick 数、校验结果
    （旧 status.json 首次运行自动迁移为 status_XAUUSD.json）

用法：
    python fetch.py                          # 所有品种，昨天+前天（UTC）
    python fetch.py 2026-12-07               # 指定日期
    python fetch.py 2026-12-01 2026-12-07    # 区间补齐
    SYMBOLS=BRENTCMDUSD python fetch.py      # 只跑布伦特
"""
import os, sys, gzip, json, lzma, struct, time, datetime, urllib.request, urllib.error
import concurrent.futures as cf

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
URL = "https://datafeed.dukascopy.com/datafeed/{sym}/{y}/{m0:02d}/{d:02d}/{h:02d}h_ticks.bi5"
POINT = 1000.0
GAP = float(os.environ.get("FETCH_GAP", "0.2"))
WORKERS = max(1, int(os.environ.get("WORKERS", "1")))
NO_STATUS = os.environ.get("NO_STATUS") == "1"
KEEP_DAYS = int(os.environ.get("KEEP_DAYS", "120"))
SYMBOLS = [s.strip().upper() for s in os.environ.get("SYMBOLS", "XAUUSD").split(",") if s.strip()]
DATA = "data"

# 各品种的交易小时（UTC）。留空则为 24 小时全扫，404 视为休市。
# 原油 CFD 与黄金同属 Dukascopy 的 CMD 类，周末窗口基本一致；
# 为防漏数据，原油默认全扫，跑满一周后再按实测收窄。
HOURS = {
    "XAUUSD": None,
    "BRENTCMDUSD": None,
    "LIGHTCMDUSD": None,
}


def hours_of_day(d, sym):
    custom = HOURS.get(sym)
    if custom is not None:
        return custom
    if sym == "XAUUSD":
        wd = d.weekday()          # 0=周一
        if wd == 5:               # 周六：仅周五收盘尾巴
            return [0, 1, 2]
        if wd == 6:               # 周日：晚间开盘
            return [21, 22, 23]
        return list(range(24))
    return list(range(24))


def status_path(sym):
    if sym == "XAUUSD":
        return "status.json"
    return "status_%s.json" % sym


def migrate_legacy():
    """旧版单品种 status.json → status_XAUUSD.json（一次性）。"""
    if os.path.exists("status.json") and not os.path.exists("status_XAUUSD.json"):
        os.replace("status.json", "status_XAUUSD.json")
        print("迁移 status.json -> status_XAUUSD.json", flush=True)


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


def _read_lines(fp):
    """读回已有 CSV 的数据行（不含表头），原样保留以便合并。"""
    out = []
    try:
        with gzip.open(fp, "rt", encoding="utf-8") as f:
            f.readline()
            for line in f:
                line = line.rstrip("\n")
                if line:
                    out.append(line)
    except Exception:
        return []
    return out


def _stats(lines):
    nums = []
    for ln in lines:
        p = ln.split(",")
        try:
            nums.append((float(p[1]), float(p[2])))
        except Exception:
            pass
    spreads = [a - b for a, b in nums]
    return {
        "ticks": len(lines),
        "first_tick": lines[0][:23] if lines else None,
        "last_tick": lines[-1][:23] if lines else None,
        "open": nums[0][1] if nums else None,
        "close": nums[-1][0] if nums else None,
        "low": min(b for a, b in nums) if nums else None,
        "high": max(a for a, b in nums) if nums else None,
        "avg_spread": round(sum(spreads) / len(spreads), 4) if spreads else None,
    }


def rebuild(sym):
    """从 data 目录全量扫描，重建 status（大批量回补后使用，避免并发写冲突）。"""
    pref = "%s_" % sym
    try:
        files = sorted(fn for fn in os.listdir(DATA)
                       if fn.startswith(pref) and fn.endswith(".csv.gz"))
    except Exception:
        files = []
    days = {}
    for i, fn in enumerate(files, 1):
        d = fn[len(pref):-7]
        fp = os.path.join(DATA, fn)
        lines = _read_lines(fp)
        st = _stats(lines)
        st["date"] = d
        st["symbol"] = sym
        st["file"] = fn
        st["bytes"] = os.path.getsize(fp)
        st["status"] = "done"
        days[d] = st
        if i % 200 == 0:
            print("  已扫描 %d/%d" % (i, len(files)), flush=True)
    out = {
        "symbol": sym,
        "days": days,
        "updated_utc": datetime.datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
        "days_on_disk": len(days),
        "ticks_total": sum(v.get("ticks", 0) for v in days.values()),
        "coverage": [min(days), max(days)] if days else [],
    }
    with open(status_path(sym), "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print("[%s] 重建完成：%d 天，%s tick" % (sym, len(days), format(out["ticks_total"], ",")), flush=True)


def do_day(d, sym):
    key = d.strftime("%Y-%m-%d")
    pref = "%s_" % sym
    out_path = os.path.join(DATA, "%s%s.csv.gz" % (pref, key))
    st_path = status_path(sym)
    prev = {}
    if os.path.exists(st_path):
        try:
            with open(st_path, encoding="utf-8") as f:
                prev = json.load(f).get("days", {}).get(key, {})
        except Exception:
            prev = {}
    if prev.get("status") == "done" and os.path.exists(out_path) and os.path.getsize(out_path) > 1000:
        print("[%s] %s 已完成，跳过" % (sym, key), flush=True)

        return None

    # 回补分片模式不写状态文件，直接以文件是否存在判断，保证重复触发是幂等的
    if NO_STATUS and os.path.exists(out_path) and os.path.getsize(out_path) > 1000:
        print("[%s] %s 文件已存在，跳过" % (sym, key), flush=True)
        return None

    # 上次只是部分小时失败 → 只补那些小时，避免重跑整天
    only_hours = None
    if (prev.get("status") == "partial" and prev.get("hours_fail")
            and os.path.exists(out_path) and os.path.getsize(out_path) > 1000):
        only_hours = sorted(set(int(h) for h in prev["hours_fail"]))
        print("[%s] %s 只补失败小时 %s" % (sym, key, only_hours), flush=True)
    elif os.path.exists(out_path):
        print("[%s] %s 上次不完整，重新抓取" % (sym, key), flush=True)

    prev_fail = set(int(h) for h in (prev.get("hours_fail") or [])) if only_hours else set()
    rows, ok, nodata, fail = [], [], [], []
    hs = hours_of_day(d, sym)
    target = sorted(set(only_hours)) if only_hours else hs
    print("[%s] %s 开始，%d 个小时（并发 %d）" % (sym, key, len(target), WORKERS), flush=True)

    def _job(h):
        return h, fetch_hour(URL.format(sym=sym, y=d.year, m0=d.month - 1, d=d.day, h=h))

    if WORKERS > 1 and len(target) > 1:
        with cf.ThreadPoolExecutor(WORKERS) as ex:
            results = list(ex.map(_job, target))
    else:
        results = []
        for i, h in enumerate(target):
            results.append(_job(h))
            if i != len(target) - 1:
                time.sleep(GAP)

    for h, (code, raw) in sorted(results, key=lambda x: x[0]):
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
        if part and WORKERS <= 1:
            print("  %02dh %d 条" % (h, len(part)), flush=True)

    # 非重试路径下，未被抓取的小时视为上次已成功
    if only_hours:
        for h in hs:
            if h not in target and h not in prev_fail:
                ok.append(h)

    # 合并：已有行去掉被重抓的小时，再并入新行，按时间戳排序去重
    if only_hours:
        keep = [ln for ln in _read_lines(out_path) if int(ln[11:13]) not in set(only_hours)]
        merged = {}
        for ln in keep:
            merged[ln[:23]] = ln
        for r in rows:
            merged[r[0]] = "%s,%.3f,%.3f,%.6f,%.6f" % r
        lines = [merged[k] for k in sorted(merged)]
    else:
        rows.sort()
        lines = ["%s,%.3f,%.3f,%.6f,%.6f" % r for r in rows]

    # 整日无数据：早期年份 Dukascopy 会返回 200 但内容为空，不能写空文件污染仓库
    if not lines:
        if os.path.exists(out_path):
            try:
                os.remove(out_path)
            except Exception:
                pass
        print("[%s] %s 无有效行情（%d 小时全空），跳过不写文件"
              % (sym, key, len(target)), flush=True)
        return {
            "date": key, "symbol": sym, "ticks": 0,
            "hours_ok": 0, "hours_nodata": len(nodata), "hours_fail": fail,
            "status": "nodata",
        }

    os.makedirs(DATA, exist_ok=True)
    with gzip.open(out_path, "wt", encoding="utf-8", newline="") as f:
        f.write("timestamp,ask,bid,ask_volume,bid_volume\n")
        for ln in lines:
            f.write(ln + "\n")

    # 汇总统计从最终文件重算，保证 partial 合并后口径一致
    nums = []
    for ln in lines:
        p = ln.split(",")
        try:
            nums.append((float(p[1]), float(p[2])))
        except Exception:
            pass
    spreads = [a - b for a, b in nums]
    rec = {
        "date": key,
        "symbol": sym,
        "ticks": len(lines),
        "hours_ok": len(ok),
        "hours_nodata": len(nodata),
        "hours_fail": fail,
        "first_tick": lines[0][:23] if lines else None,
        "last_tick": lines[-1][:23] if lines else None,
        "open": nums[0][1] if nums else None,
        "close": nums[-1][0] if nums else None,
        "low": min(b for a, b in nums) if nums else None,
        "high": max(a for a, b in nums) if nums else None,
        "avg_spread": round(sum(spreads) / len(spreads), 4) if spreads else None,
        "bytes": os.path.getsize(out_path),
        "status": "partial" if fail else "done",
    }
    print("[%s] %s 完成：%d tick，%d 小时有数据，%d 休市，%d 失败"
          % (sym, key, len(lines), len(ok), len(nodata), len(fail)), flush=True)
    return rec


def prune(sym):
    if KEEP_DAYS <= 0:
        return
    pref = "%s_" % sym
    cutoff = datetime.date.today() - datetime.timedelta(days=KEEP_DAYS)
    for fn in sorted(os.listdir(DATA)):
        if not (fn.startswith(pref) and fn.endswith(".csv.gz")):
            continue
        try:
            d = datetime.date.fromisoformat(fn[len(pref):-7])
        except ValueError:
            continue
        if d < cutoff:
            os.remove(os.path.join(DATA, fn))
            print("清理旧文件 %s" % fn, flush=True)


def update_status(sym, recs):
    st_path = status_path(sym)
    st = {}
    if os.path.exists(st_path):
        with open(st_path, encoding="utf-8") as f:
            st = json.load(f)
    days = st.setdefault("days", {})
    for r in recs:
        if r:
            days[r["date"]] = r
    pref = "%s_" % sym
    on_disk = {fn[len(pref):-7]: fn for fn in os.listdir(DATA)
               if fn.startswith(pref) and fn.endswith(".csv.gz")}
    days = {k: v for k, v in days.items() if k in on_disk}
    for k in on_disk:
        if k not in days:
            days[k] = {"date": k, "symbol": sym, "file": on_disk[k], "status": "unknown"}
    st["symbol"] = sym
    st["days"] = days
    st["updated_utc"] = datetime.datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    st["days_on_disk"] = len(days)
    st["ticks_total"] = sum(v.get("ticks", 0) for v in days.values())
    st["coverage"] = [min(days), max(days)] if days else []
    with open(st_path, "w", encoding="utf-8") as f:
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
    migrate_legacy()
    if os.environ.get("REBUILD") == "1":
        for sym in SYMBOLS:
            rebuild(sym)
        return
    no_status = os.environ.get("NO_STATUS") == "1"
    grand = 0
    for sym in SYMBOLS:
        print("=== %s：%d 天 ===" % (sym, len(targets)), flush=True)
        recs = [do_day(d, sym) for d in targets]
        prune(sym)
        if not no_status:
            update_status(sym, recs)
        n = len([r for r in recs if r])
        grand += n
        print("=== %s 完成 %d 天 ===" % (sym, n), flush=True)
    print("全部完成，共 %d 个品种日" % grand, flush=True)


if __name__ == "__main__":
    main()

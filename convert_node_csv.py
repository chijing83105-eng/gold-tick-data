#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""把 dukascopy-node 的 tick CSV 转成本服务统一的归档格式。

输入（dukascopy-node -t tick -f csv -v 输出）：
    timestamp,askPrice,bidPrice,askVolume,bidVolume
    1714636800175,79.683,79.633,0.00009,0.000225

输出（与 data/duka_daily 完全一致）：
    data/tick/<SYMBOL>_<YYYY-MM-DD>.csv.gz
    timestamp,ask,bid,ask_volume,bid_volume
    2024-05-02 08:00:00.175,79.683,79.633,0.00009,0.000225

要点：
- dukascopy-node 的 timestamp 是 UTC 毫秒，按 UTC 日历日切分（与现有归属规则一致）
- 价格保留 3 位小数，成交量保留 6 位
- 已存在的目标文件默认跳过，--force 才覆盖
- 不删除任何已有文件
"""
import argparse
import collections
import csv
import datetime
import glob
import gzip
import os
import sys

SYMBOL_MAP = {
    'lightcmdusd': 'LIGHTCMDUSD',
    'brentcmdusd': 'BRENTCMDUSD',
    'xauusd': 'XAUUSD',
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--src', default='download', help='dukascopy-node 输出目录')
    ap.add_argument('--symbol', required=True, help='LIGHTCMDUSD / BRENTCMDUSD / XAUUSD')
    ap.add_argument('--out', default='data/tick')
    ap.add_argument('--force', action='store_true')
    a = ap.parse_args()

    sym = SYMBOL_MAP.get(a.symbol.lower(), a.symbol.upper())
    files = sorted(glob.glob(os.path.join(a.src, '*.csv')))
    if not files:
        print('没有找到 CSV：', a.src)
        return 2

    rows = collections.defaultdict(list)
    total = 0
    bad = 0
    for f in files:
        with open(f, 'r', encoding='utf-8', errors='replace') as fh:
            rd = csv.DictReader(fh)
            for x in rd:
                try:
                    ts = int(x['timestamp'])
                    ask = float(x['askPrice'])
                    bid = float(x['bidPrice'])
                    av = float(x.get('askVolume') or 0)
                    bv = float(x.get('bidVolume') or 0)
                except Exception:
                    bad += 1
                    continue
                if ask <= 0 or bid <= 0 or bid >= ask:
                    bad += 1
                    continue
                dt = datetime.datetime.fromtimestamp(ts / 1000.0, datetime.UTC)
                day = dt.strftime('%Y-%m-%d')
                t = dt.strftime('%Y-%m-%d %H:%M:%S.') + '%03d' % (ts % 1000)
                rows[day].append((t, ask, bid, av, bv))
                total += 1

    os.makedirs(a.out, exist_ok=True)
    written = 0
    skipped = 0
    grand = 0
    for day in sorted(rows):
        fp = os.path.join(a.out, '%s_%s.csv.gz' % (sym, day))
        if os.path.exists(fp) and not a.force:
            skipped += 1
            continue
        rs = sorted(set(rows[day]))
        tmp = fp + '.tmp'
        with gzip.open(tmp, 'wt', compresslevel=6) as g:
            g.write('timestamp,ask,bid,ask_volume,bid_volume\n')
            for t, ask, bid, av, bv in rs:
                g.write('%s,%.3f,%.3f,%.6f,%.6f\n' % (t, ask, bid, av, bv))
        os.replace(tmp, fp)
        written += 1
        grand += len(rs)
        print('  %s %d 条' % (day, len(rs)))

    print('输入 %d 个文件，解析 %d 行（丢弃 %d 行）' % (len(files), total, bad))
    print('写出 %d 天 / %d 条，跳过已存在 %d 天' % (written, grand, skipped))
    return 0


if __name__ == '__main__':
    sys.exit(main())

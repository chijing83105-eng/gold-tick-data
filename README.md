# tick-data

多品种毫秒级 tick 行情归档：**现货黄金（XAUUSD）**、**布伦特原油（BRENTCMDUSD）**、**WTI 轻质原油（LIGHTCMDUSD）**。

数据源为 Dukascopy 官方 datafeed，由 GitHub Actions 每日北京时间 11:00 从境外出口抓取（国内网络无法稳定直连 Dukascopy），抓取后以 gzip CSV 形式提交到本仓库，再由内网主机每日 12:00 拉取归档。

## 文件命名

```
data/<SYMBOL>_YYYY-MM-DD.csv.gz   # 单日文件
status_<SYMBOL>.json              # 该品种的覆盖区间与每日统计
```

## 字段

CSV 首行为表头，各列依次为：

| 列 | 含义 |
|---|---|
| `timestamp` | UTC 时间，格式 `YYYY-MM-DD HH:MM:SS.mmm` |
| `ask` | 卖价 |
| `bid` | 买价 |
| `ask_volume` | 卖量 |
| `bid_volume` | 买量 |

价格为 3 位小数；黄金单位为美元/金衡盎司，原油为美元/桶。恒有 `bid < ask`。

## 采集机制

- GitHub Actions 每日 UTC 03:00（北京 11:00）自动运行，拉取昨日全部小时文件
- 数据源：`https://datafeed.dukascopy.com/datafeed/{SYMBOL}/{年}/{月0基}/{日}/{时}h_ticks.bi5`
  注意**月份是 0 基**（12 月写作 `11`），这是 Dukascopy 的约定
- 原始 bi5 为 LZMA（FORMAT_ALONE）压缩，每条记录 20 字节大端 `>IIIff`：
  `offset_ms, ask, bid, ask_vol, bid_vol`，价格需除以 1000
- 休市小时返回 404，自动跳过；返回 503 为限流，脚本内置 6 次退避重试

## 采集脚本

`fetch.py` 支持多品种与分片回补：

```bash
python fetch.py                          # 默认品种，前天+昨天
python fetch.py 2026-12-07               # 指定日期
python fetch.py 2026-12-01 2026-12-07    # 区间

SYMBOLS=BRENTCMDUSD python fetch.py 2023-01-01 2023-01-15
```

环境变量：

| 变量 | 说明 |
|---|---|
| `SYMBOLS` | 品种，逗号分隔 |
| `FETCH_GAP` | 请求间隔秒数，默认 1.0 |
| `KEEP_DAYS` | 仓库内保留天数，0 表示不清理 |
| `NO_STATUS` | 设为 1 时不写状态文件（并行分片回补用，避免写冲突） |
| `REBUILD` | 设为 1 时扫描 `data/` 全量重建 status |

## 手动补数据

Actions 页面 → daily-tick → Run workflow，填起止日期、品种，回补时把 `nostatus` 设 1、`keep_days` 设 0。

## 保留策略

日常模式下仓库只保留最近 120 天，更早的自动清理；长期归档保存在内网服务器。

## 校验

黄金：已与 Touhid-HZ 的 GitHub 镜像逐条比对，2026-12-04 14 时共 45,198 条，**完全一致率 100.0000%**。

原油：布伦特与 WTI 同一时刻价差稳定在 0.05 美元/桶，Brent − WTI 约 8 美元/桶，与两者正常价差区间吻合。

# gold-tick-data

XAUUSD（现货黄金）tick 数据，来自 **Dukascopy 官方公开数据源**，每日自动增量。

## 数据内容

- 品种：XAUUSD（Spot Gold / US Dollar，OTC）
- 时区：UTC
- 精度：毫秒时间戳，价格 3 位小数
- 文件：`data/XAUUSD_YYYY-MM-DD.csv.gz`，按日一个

## 字段

| 字段 | 类型 | 说明 |
|---|---|---|
| timestamp | string | `YYYY-MM-DD HH:MM:SS.mmm`，UTC |
| ask | float | 卖方最优要价（买入价） |
| bid | float | 买方最优出价（卖出价） |
| ask_volume | float | 该档可成交量，Dukascopy 以百万单位计 |
| bid_volume | float | 同上，买侧 |

## 采集机制

- GitHub Actions 每天 UTC 03:00 自动运行，拉取**昨日**全部 24 个小时文件
- 数据源：`https://datafeed.dukascopy.com/datafeed/XAUUSD/{年}/{月0基}/{日}/{时}h_ticks.bi5`
  注意**月份是 0 基**（12 月写作 `11`）
- 原始 bi5 为 LZMA 压缩，每条记录 20 字节大端：`offset_ms, ask, bid, ask_vol, bid_vol`
- 休市小时返回 404，自动跳过（周六仅 0–2 时，周日晚间 21–23 时）

## 手动补数据

Actions 页面 → daily-gold-tick → Run workflow，填起止日期即可。

## 保留策略

仓库内只保留最近 120 天（约 130 MB），更早的自动清理，长期归档在本地服务器。

## 校验

已与 Touhid-HZ 的 GitHub 镜像逐条比对：2026-12-04 14 时共 45,198 条，**完全一致率 100.0000%**。

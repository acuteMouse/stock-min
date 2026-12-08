# 分钟线下载器 使用文档

基于 [zzshare](https://github.com/zzquant/zzshare) 批量下载 A 股历史 **1 分钟 K 线**，
输出格式与 TSP 的 `kline_minute` 数据集完全一致。

---

## 一、目录结构

```text
stock-min/
├── download_minute.py      主程序
├── run.bat                 Windows 一键运行（自动建虚拟环境 + 装依赖）
├── run.sh                  macOS / Linux 一键运行
├── requirements.txt        依赖清单
├── config.json             配置（限速、并发等）
├── .cache/                 股票池缓存（可删，删了会重新拉）
└── data/                   ← 数据输出目录
    ├── download.log        运行日志（带时间戳）
    └── kline_minute/
        ├── .failed.csv     彻底失败的股票清单（重跑会自动补）
        └── date=2026-01-05/
            ├── part.parquet      数据
            ├── .coverage.npz     K 线级断点位图
            └── .done.json        已完成的股票清单
```

> `.cache`、`.coverage.npz`、`.done.json`、`.failed.csv` 以点开头，
> 在 Windows 资源管理器里默认隐藏，需开启「显示隐藏的项目」才可见。

---

## 二、快速开始

### Windows

```powershell
# 第一次运行会自动创建虚拟环境并安装依赖
run.bat --market all --start 20260101 --end 20260131
```

### macOS / Linux

```bash
chmod +x run.sh
./run.sh --market all --start 20260101 --end 20260131
```

### 直接跑 Python（依赖已装好的情况）

```powershell
python download_minute.py --market all --start 20260101 --end 20260131
```

---

## 三、常用命令

### 按市场下载

```powershell
# 全市场
run.bat --market all --start 20260101 --end 20260131

# 只下沪市主板
run.bat --market sh --start 20260101 --end 20260131

# 只下创业板
run.bat --market gem --start 20260105 --end 20260109
```

| 参数 | 市场 |
| --- | --- |
| `sh` / `sse` / `沪市` / `沪主板` | 上交所主板 |
| `sz` / `szse` / `深市` / `深主板` | 深交所主板 |
| `gem` / `cyb` / `创业板` | 创业板 |
| `star` / `ksh` / `kcb` / `科创板` | 科创板 |
| `bj` / `bse` / `北交所` | 北交所 |
| `all` / `全部` / `全市场` | 全部 5 个市场 |

### 下载指定股票

```powershell
run.bat --codes 600519.SH,000001.SZ --start 20260101 --end 20260131
```

代码可以不写后缀（`600519` 会自动补成 `600519.SH`）：

```powershell
run.bat --codes 600519,000001 --start 20260101 --end 20260131
```

### 用文件指定股票池

```powershell
run.bat --codes-file my_stocks.txt --start 20260101 --end 20260131
```

`my_stocks.txt` 格式（每行一个代码，`#` 开头为注释）：

```
# 我的自选股
600519.SH
000001.SZ
300750
```

### 先看计划不下载（强烈建议首次使用）

```powershell
run.bat --market all --start 20260101 --end 20260131 --dry-run
```

输出示例：

```text
市场规模    : 全市场 5607 只
待补缺口    : 11.21万 个股票-交易日（共缺 2690.88万 根 K 线）
分块        : 每 100 只股票写一次盘，共 113 块
预估请求    : 约 4.5万 次
限速        : 30 次/分钟，并发 4
预估耗时    : 约 1500 分钟
```

### 列出支持的市场

```powershell
run.bat --list-markets
```

---

## 四、日期规则

| 参数 | 说明 |
| --- | --- |
| `--start 20260105` | 起始日期，**包含**当天 |
| `--end 20260109` | 结束日期，**包含**当天 |
| 省略 `--end` | 默认今天 |
| 省略 `--start` | 默认结束日期往前 90 天 |

日期支持三种写法：`20260105`、`2026-01-05`、`2026/01/05`

**非交易日自动跳过**，跑 `--start 20260103 --end 20260104`（周末）不会有任何下载。

---

## 五、断点续传

这是本工具的核心特性，**精确到单根 K 线**。

### 怎么工作

每个日期分区目录下有个 `.coverage.npz`，为每只股票记录 240 个时间槽的状态：

| 值 | 含义 | 重跑行为 |
| --- | --- | --- |
| `0` | 还没查过 | **会重新下载** |
| `1` | 已有数据 | 跳过 |
| `2` | 服务端确认这天无此 K 线（停牌等） | 跳过，永不再请求 |

### 实际效果

```powershell
# 中断了就重跑同一条命令，自动从断点继续
run.bat --market all --start 20260101 --end 20260131
```

- 已完成的股票-日期不会重复请求
- 只补真正缺失的 K 线
- 中途放着 3 小时、断电、关终端都没关系

### 强制重下

```powershell
run.bat --market all --start 20260101 --end 20260131 --overwrite
```

`--overwrite` 会忽略断点记录和已有文件，那天全部重下。**只想补漏时不要加它。**

### 失败清单

彻底失败（重试 5 次仍失败）的会记到 `data/kline_minute/.failed.csv`：

```powershell
Get-Content data\kline_minute\.failed.csv -Encoding UTF8
```

重跑同一条命令即可自动补上，不需要手动处理。

---

## 六、输出格式

### 路径

```
data/kline_minute/date=YYYY-MM-DD/part.parquet
```

按日期分区，一个文件装当天全部股票。

### 字段

| 列名 | 类型 | 说明 |
| --- | --- | --- |
| `symbol` | large_string | 证券代码，如 `000001.SZ` |
| `datetime` | timestamp[us] | K 线**结束**时刻，如 `2026-01-05 09:31:00` |
| `open` | double | 开盘价（不复权） |
| `high` | double | 最高价 |
| `low` | double | 最低价 |
| `close` | double | 收盘价 |
| `volume` | double | 成交量（**手**） |
| `amount` | double | 成交额（元） |

行序：`symbol, datetime` 升序。压缩：ZSTD。

### 读取示例

```python
import pyarrow.parquet as pq

df = pq.read_table("data/kline_minute/date=2026-01-05/part.parquet").to_pandas()
print(df.head())

# 看某只股票
one = df[df["symbol"] == "000001.SZ"].sort_values("datetime")
```

用 DuckDB 读全部（更快）：

```python
import duckdb

duckdb.sql("""
    SELECT * FROM 'data/kline_minute/date=*/part.parquet'
    WHERE symbol = '600519.SH'
    ORDER BY datetime
""").show()
```

### 时间戳含义

`datetime` 是该根 K 线的**结束时刻**，与 TSP 一致：

```
09:31 表示 09:30:00 ~ 09:30:59 这一分钟
15:00 表示 14:59:00 ~ 14:59:59（收盘集合竞价）
```

每天标准 240 根：`09:31~11:30` + `13:01~15:00`

停牌或成交极少时可能少于 240 根，这是正常的。

---

## 七、参数详解

### 性能相关

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--workers` `-w` | 4 | 并发线程数 |
| `--rpm` | 30 | 全局限速（次/分钟） |
| `--window-days` | 5 | 每个下载窗口含几天，**越大越快** |
| `--batch-symbols` | 100 | 每处理多少只股票落盘一次 |
| `--mode` | cursor | `cursor`=跨日游标翻页（快）；`daily`=逐日拉取（稳） |

关键组合：

```powershell
# 最快（默认配置就是这套）
run.bat --market all --start 20260101 --end 20260131 --window-days 5 --batch-symbols 100

# 想更频繁看到进度、更少中断损失
run.bat --market all --start 20260101 --end 20260131 --batch-symbols 50

# 服务端不稳定时用最稳的模式
run.bat --market all --start 20260101 --end 20260131 --mode daily
```

> `--window-days` 从 5 改成 1，请求数会涨 2.5 倍。别为了「看进度」把它调成 1，
> 改用 `--batch-symbols` 更划算。

### 重试相关

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--retries` | 3 | 单次请求的 SDK 重试次数 |
| `--day-retries` | 5 | 单个股票-交易日的重试次数 |
| `--max-requests-per-symbol` | 2000 | 单只股票单窗口的请求上限（防死循环） |

### 其他

| 参数 | 说明 |
| --- | --- |
| `--out` `-o` | 输出根目录，默认脚本同级的 `data/` |
| `--limit N` | 只处理前 N 只股票（试跑用） |
| `--dry-run` | 只看计划不下载 |
| `--overwrite` | 忽略断点记录，全部重下 |
| `--refresh-list` | 强制刷新股票池缓存 |
| `--log-file` | 日志路径，默认 `<out>/download.log`；`off` 关闭 |
| `--quiet` `-q` | 静默模式 |
| `--token` | API Token（**一般不需要**，见下节） |

---

## 八、关于 Token（重要）

### 结论：不填 Token 更快

实测数据：

| | 有 Token | 匿名（不填） |
| --- | --- | --- |
| 频率限制 | 60 次/分钟 | 约 45 次/分钟 |
| **每日配额** | **7000 次，用完当天停** | **无限制** |
| 全市场一天可下 | 约 3.5 小时后就停 | 可跑一整天 |

Token 的日配额（7000 次）是硬上限，用完就报：

```
Daily SDK quota exceeded: 7000 requests for endpoint 'stk_mins'.
Resets at 00:00 Beijing time.
```

**所以默认配置里没有 token，匿名跑。** 目录里的 `config.json` 现在也没配 token。

如果你确实想用 Token（例如官网给了更高配额），三种方式：

```powershell
# 1. 命令行
run.bat --market all --start 20260101 --end 20260131 --token 你的token

# 2. 环境变量
$env:ZZSHARE_TOKEN = "你的token"

# 3. config.json
# { "token": "你的token", "rpm": 55 }
```

用了 Token 记得把 `rpm` 调高（如 55），否则会白白浪费额度。

---

## 九、配置文件

`config.json` 可以固化常用参数，命令行没传的才会读它：

```json
{
  "rpm": 30,
  "workers": 4,
  "retries": 3
}
```

命令行优先级高于配置文件：

```powershell
# 这次用 60 次/分钟，覆盖配置文件里的 30
run.bat --market all --start 20260101 --end 20260131 --rpm 60
```

---

## 十、日志

### 位置

默认 `data/download.log`，**追加写入**，每行带时间戳：

```
2026-12-07 15:07:18     块 1/27 | 股票 20/100 | 请求 70 次 | 失败 0 | 9 只/分钟 | 本块剩余约 8.9 分钟
2026-12-07 15:31:03 + 块 3/27 已落盘 5 天 / 12.00万 行 | 累计 31.92万 行 | 总进度 11.1% | 已用 26.0 分，剩余约 207.8 分
```

### 实时看进度

另开一个终端：

```powershell
Get-Content data\download.log -Tail 20 -Encoding UTF8 -Wait
```

### 自定义位置

```powershell
run.bat --market all --start 20260101 --end 20260131 --log-file D:\logs\sh.log
```

关掉日志文件（只输出到屏幕）：

```powershell
run.bat ... --log-file off
```

---

## 十一、后台运行（长时间任务）

全市场一个月约需 12 小时，别用前台跑。

### Windows

```powershell
cd D:\tool\stock-min
Start-Process cmd -ArgumentList "/c run.bat --market all --start 20260101 --end 20260131 > run_output.txt 2>&1" -WindowStyle Hidden
```

关掉终端、关掉窗口都不影响。

### macOS / Linux

```bash
nohup ./run.sh --market all --start 20260101 --end 20260131 > run_output.txt 2>&1 &
```

### 停止后台任务

```powershell
# Windows
Get-CimInstance Win32_Process -Filter "Name='python.exe'" |
  Where-Object { $_.CommandLine -like "*download_minute*" } |
  ForEach-Object { Stop-Process -Id $_.ProcessId -Force }
```

```bash
# macOS / Linux
pkill -f download_minute.py
```

停止后直接重跑同一条命令即可续传。

---

## 十二、耗时参考（实测）

测试环境：匿名访问、`--rpm 30 --workers 4`，约 0.36 次请求/股票日。

| 范围 | 股票日 | 实际耗时 |
| --- | --- | --- |
| 全市场 1 天 | 5,607 | 约 1 小时 |
| 全市场 1 周 | 28,000 | **3.5 小时**（已实测） |
| 全市场 1 月 | 112,000 | 约 12 小时 |
| 全市场 上半年 | 644,000 | 约 3 天 |
| 全市场 全年 | 1,360,000 | 约 6 天 |

磁盘占用（ZSTD 压缩后，约 14 字节/行）：

| 范围 | 行数 | 磁盘 |
| --- | --- | --- |
| 1 周 | 655 万 | 94 MB |
| 1 月 | 2,690 万 | 约 380 MB |
| 全年 | 3.3 亿 | 约 4.6 GB |

---

## 十三、常见问题

### Q: 股票数为什么不到 5607？

正常。停牌、当日无成交、期间未上市的股票没有分钟数据。
位图里标为 `2`（确认不存在），不会反复请求。

### Q: 某天只有 240 根以外的情况？

正常。停牌股可能只有几十根，成交极少的股票也可能少几根。

### Q: 数据能压缩得更小吗？

格式必须与 TSP 一致（不能改字段类型），只能调压缩级别。
实测 `zstd-22 + row_group_size=8192` 最多省 12%，意义不大，默认已够用。

### Q: 中途报 `ApiTimeoutError` 怎么办？

会自动重试。偶尔失败不影响，重跑命令会自动补。

### Q: 报 `Daily SDK quota exceeded`？

用了 Token 且当天额度用完了。**去掉 Token** 即可，见第八节。

### Q: 想换电脑

拷贝整个目录（含 `.venv` 可跳过）到新机器：

```powershell
pip install -r requirements.txt
python download_minute.py --market all --start 20260101 --end 20260131
```

新机器上直接跑 `run.bat` 会自动建环境。

### Q: 数据能直接给 TSP 用吗？

能。`data/kline_minute/` 的结构和 schema 与 TSP 的 `kline_minute` 完全相同。
但注意 `.coverage.npz`、`.done.json` 是本文档工具自己的元数据，
TSP 读取时会忽略，不影响使用。

---

## 十四、与 TSP 数据的差异（必读）

同一只股票同一天，本工具与 TSP 数据对比：

**完全一致的部分**

- schema 逐字段相同
- 全天首根 `open`、末根 `close`、全天 `high`/`low` 完全相同
- 全天总 `volume`、`amount` 差异 < 0.01%

**存在差异的部分**

- **K 线根数**：本工具 240 根，TSP 部分股票 238 根（TSP 缺 14:58、14:59）
- **单根成交量归属**：相邻分钟的成交量可能落在不同分钟（如 10:50 与 10:51 互换）
- **单根价格**：约 1 分钱的差异（低价股占比 0.08%，高价股占比 0.005%）

**原因**：两个数据源对「一分钟如何切分」的定义不同。这是数据源本身的差异，不是程序 bug。

**影响**：全天层面的统计不受影响；做分钟级高频信号（如比较相邻两根成交量放缩）时需注意。

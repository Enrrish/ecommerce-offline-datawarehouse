# 电商离线数据仓库 · Spark on Hive

基于 9,244,421 条电商行为日志构建的离线数仓。项目使用 Spark SQL 将原始事件加工为 **5 层、12 张表**，支持交易概览、行为漏斗、用户留存、商品榜、品类分析、品牌榜和 RFM 分层。整月回放核对得到 **291,157 笔购买事件、74,948,758.44 元 GMV**。

[查看经营分析看板](dashboard/index.html) · [数据模型](docs/01_分层设计与建模.md) · [指标字典](docs/02_指标口径字典.md)

## 性能优化

| 优化 | 实现 | 实测结果 |
| --- | --- | --- |
| 漏斗复用用户日表 | 在已有的用户 × 日粒度上，一次聚合完成行为人数和新老客成交统计，省去从 DWD 重复扫描、按用户日 Shuffle 聚合及写入、关联中间表。 | 31 天回放中，DWS 与 ADS 日报合计耗时中位数 **39.15 → 32.07 秒（下降 18.1%）**，Shuffle 写入 **402.13 → 330.40 MB（下降 17.8%）**。 [实验报告](docs/11_漏斗重构性能对照.md) |
| ORC 分区裁剪 | 单日取数直接过滤 `dt`。Spark 只扫描目标日期目录，查询仅需读取事件类型和金额。 | 同日订单数和 GMV 一致，ORC 扫描选入文件 **74 → 2 个**，任务输入字节 **7.12 → 1.03 MB（下降 85.5%）**。 [实验报告](docs/12_ORC分区裁剪性能对照.md) |
| AQE 与 Shuffle 分区 | 固定 SQL 和输入，对比 AQE 开关，再比较开启 AQE 的 8、16、32 个初始分区。当前双核配置默认开启 AQE，并使用 8 个初始分区。 | 固定 16 个初始分区时，开启 AQE 后任务数 **1,422 → 368（下降 74.1%）**，整月回放耗时中位数 **146.82 → 138.46 秒（下降 5.7%）**。 [实验报告](docs/13_AQE与Shuffle配置对照.md) |

性能对照使用同一虚拟机、同一源数据，各组运行三次。报告保留逐轮结果、Spark 物理执行计划和事件日志指标。漏斗及 AQE 实验逐字段核对七类报表。分区裁剪实验核对单日订单数和 GMV，读取量同时受分区裁剪和列裁剪影响。

## 架构与部署取舍

**单节点 Spark Standalone** 已在 4 vCPU、9 GiB 内存的 Linux 虚拟机上验证完整回放。Driver、Master、Worker 和 Executor 在同一节点运行，Worker 提供两个执行核心。对 1.2 GB 的输入，这个部署省去了多台虚拟机各自的操作系统和常驻服务开销，资源主要留给批处理，同时降低了复跑成本。

Spark 仍通过 **Driver 生成执行计划、Master 与 Worker 管理资源、Executor 并行处理分区**。分区扫描、按键 Shuffle、分阶段聚合和 AQE 可在单节点上用执行计划与事件日志观察。本项目的性能结论适用于这一单节点资源配置。扩展为多节点时，需要共享存储、可由各节点访问的 Metastore，以及重新验证资源分配。

Spark SQL 负责建表、登记分区和计算。内置 Hive Metastore 使用 Derby 保存表结构、存储位置和分区信息。ODS 使用 CSV 文本外部表，DWD 及后续表使用 ORC + Snappy。每次历史回放使用独立的仓库目录和元数据库。

```mermaid
flowchart LR
    Source["行为日志 CSV"] --> ODS["ODS · 原始事件"]
    ODS --> DWD["DWD · 清洗后的行为明细"]
    DWD --> DIM["DIM · 用户首活日"]
    DWD --> DWS["DWS · 用户日、商品日"]
    DIM --> DWS
    DIM -->|"留存与 RFM"| ADS["ADS · 七类应用表"]
    DWS --> ADS
    ADS --> Dashboard["ECharts 看板"]
```

## 数据模型

数据来自 Kaggle 的 *eCommerce behavior data from multi category store*，覆盖 2019 年 10 月的 31 天，包含浏览、加购和购买事件，以及用户、商品、品牌、品类、价格和会话等字段。 [原始数据集](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store)

| 层 | 表 | 粒度与职责 |
| --- | --- | --- |
| ODS | `ods_user_behavior_di` | 原始行为事件，按业务日期登记分区并保留源字段 |
| DWD | `dwd_user_behavior_di` | 清洗后的行为事件，完成类型转换、空值处理和分区内去重 |
| DIM | `dim_user_first_active` | 每个用户一行，保存可观测历史中的最早活跃日 |
| DWS | `dws_user_action_day`、`dws_product_action_day` | 用户 × 日、商品 × 日，维护浏览、加购、购买次数和金额 |
| ADS | `ads_trade_overview_day`、`ads_user_funnel_day` | 按日汇总交易、行为人数和新老客成交 |
| ADS | `ads_user_retention_day`、`ads_user_value_rfm` | 按首活日期计算留存，按用户及统计截止日生成 RFM 快照 |
| ADS | `ads_product_rank_day`、`ads_category_sales_day`、`ads_brand_sales_day` | 按日生成商品榜、品类汇总和品牌榜 |

- **成交金额**累加购买事件的价格。源数据缺少购买件数，GMV 表示成交单价之和。缺失品类或品牌单独归组，保留相应金额。
- **新老客与留存**共用首活日维表。数据起始日可能包含历史存量用户，单独标记该批用户。超过观察窗口的留存值保留 NULL。
- **行为漏斗**按日统计各类行为的去重人数。`strict_funnel_users` 为同一天发生浏览、加购和购买的用户数，计算条件未限定事件顺序。
- **RFM** 对最近购买时间和购买频次使用固定区间，金额等频分桶只对购买用户执行。未购买用户单独成组。

发布看板前，Spark 核对 12 张表的清单、ODS 和 DWD 的逐日行数、用户和商品日表的订单及金额、漏斗和交易概览的活跃及支付人数，以及 RFM 与 DIM 的用户总数。原始数据中的 `electronics.smartphone` 品类贡献约 64.2% 的月度 GMV，93.1% 的活跃用户在观测期内未购买。 [指标定义与计算细节](docs/02_指标口径字典.md)

## 快速复现

需要 Linux、Python 3.8–3.12 和 64 位 Java。以下命令以仓库根目录为起点，使用随仓库提供的样例。

```bash
python3 -m venv .runtime/spark-venv
.runtime/spark-venv/bin/python -m pip install -r scripts/spark/requirements.txt
bash scripts/spark/single_node.sh start
.runtime/spark-venv/bin/python scripts/spark/run.py data/sample/ecommerce_events_sample.csv \
  --master spark://127.0.0.1:7077 --dashboard-data .runtime/sample-dashboard
bash scripts/spark/single_node.sh stop
```

样例覆盖 4 天、10,000 条行为，预期得到 317 笔购买事件。仓库附带整月看板数据，可直接打开 [看板](dashboard/index.html)。回放原始整月数据时，将命令中的输入路径换成完整 CSV，并添加 `--verify-october`。需要刷新仓库内的看板数据时，省略 `--dashboard-data` 即可写入 `dashboard/data/`。性能实验的复跑命令见各报告。

## 代码与文档索引

| 路径 | 内容 |
| --- | --- |
| [scripts/](scripts/README.md) | 五层 DDL 和 Spark SQL，按层存放 |
| [scripts/spark/](scripts/spark/README.md) | 单机启停、回放入口、校验和性能实验脚本 |
| [dashboard/](dashboard/README.md) | ECharts 页面和七类报表导出文件 |
| [scheduling/](scheduling/README.md) | Hive 阶段的 DolphinScheduler T+1 工作流记录 |
| [data/](data/README.md) | 样例数据和完整输入说明 |
| [docs/](docs/README.md) | 数仓建模、指标定义、排障、部署与性能实验 |

[排障记录](docs/03_踩坑记录.md) · [历史调度部署](docs/05_DolphinScheduler部署手册.md) · [Spark 部署与操作记录](docs/10_Spark单机迁移记录.md)

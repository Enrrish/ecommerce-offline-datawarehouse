# 电商离线数据仓库（Spark on Hive）

基于 924 万条真实电商用户行为日志构建的离线数仓。Spark SQL 负责建表、分区管理、离线计算和看板导出，Hive Metastore 保存表结构、位置和分区信息。
采用 **ODS、DWD、DIM、DWS、ADS** 五层建模，共 12 张表、7 类主题报表，按日核对行数、订单数和成交金额。
单机入口依次处理五层与看板。原 DolphinScheduler T+1 工作流和三节点运维手册保留在仓库中，供查看调度设计与历史故障。

> 说明：本项目为个人学习项目，集群为本地 VMware 虚拟机。所有 SQL 与调度脚本均可复现，
> 真实开发过程中遇到的问题记录在 [`docs/03_踩坑记录.md`](docs/03_踩坑记录.md)。

---

## 一、项目背景

电商场景下，业务方关心的指标（GMV、留存、转化漏斗、用户价值分层）散落在原始日志里，
直接查明细表有三个问题：查询慢、口径不统一、每次都要重写 SQL。

本项目做的是把这些指标**按分层模型沉淀下来**：
明细数据只清洗一次，中间层固化主题粒度，应用层一表对一需求，业务方拿到表就能直接看数。

## 二、数据源

| 项目 | 说明 |
|---|---|
| 数据集 | Kaggle — *eCommerce behavior data from multi category store*（REES46 Marketing Platform） |
| 时间范围 | 2019-10-01 ~ 2019-10-31（31 天） |
| 规模 | 9,244,421 行 / 1.2 GB |
| 字段 | `event_time, event_type, product_id, category_id, category_code, brand, price, user_id, user_session` |
| 行为类型 | `view` 8,855,310 / `cart` 97,954 / `purchase` 291,157 |

**两个必须提前知道的数据事实**（影响所有下游口径）：

1. **数据没有 `quantity` 字段** —— 所以"GMV"严格含义是**成交单价之和**，不是含件数的商品交易总额。本项目所有金额字段的注释里都写明了这一点。
2. **`category_code` 缺失 31%、`brand` 缺失 13%** —— 本项目统一保留为"未知品类/未知品牌"分组，不做丢弃，以保证各表金额加总等于大盘。

## 三、技术栈与环境

| 组件 | 版本 / 说明 |
|---|---|
| 执行引擎 | Spark 3.5.8 Standalone，单个 Master 和单个 Worker，2 个计算核心 |
| Hive | Spark 内置 Hive Metastore，元数据保存在同一次运行的 Derby 数据库 |
| 存储格式 | ODS 为 TEXTFILE（贴源），DWD 及以上为 ORC + Snappy |
| 存储位置 | `hadoop1` 的本地文件系统，ODS、仓库数据和元数据分目录 |
| 运行环境 | VMware `hadoop1`，4 个 vCPU、9 GiB 配置内存，已验证 Python 3.11 与 64 位 JDK 8 |
| 语言 | Spark SQL + Python，历史工具保留 Bash |

## 四、分层架构

```mermaid
flowchart TD
    A["源数据 CSV<br/>1.2G / 924 万行"] -->|"split_source.sh<br/>按天拆成 31 个文件"| B["<b>ODS</b> 贴源层<br/>ods_user_behavior_di"]
    B -->|"类型收敛 · 空串转 NULL<br/>主键去重 · 行守恒"| C["<b>DWD</b> 明细层<br/>dwd_user_behavior_di"]
    C -->|"主题域聚合"| D["<b>DWS</b> 汇总层<br/>用户日表与商品日表"]
    C -->|"按用户取最早活跃日期"| I["<b>DIM</b> 用户首活日"]
    I -->|"提供首活日"| D
    I -->|"留存与 RFM"| E
    D -->|"一表一需求<br/>窗口函数排名 · RFM 分层"| E["<b>ADS</b> 应用层<br/>7 张报表表"]
    E --> F["ECharts 看板<br/>静态导出 · 离线可看"]

    G["Spark SQL<br/>单机会话 · 建表 · 写分区 · 计算"] -.-> B
    G -.-> C
    G -.-> I
    G -.-> D
    G -.-> E
    G -.->|"读写元数据"| H["Hive Metastore<br/>Derby"]

    style A fill:#e8eaf6,stroke:#3f51b5,color:#000
    style B fill:#e3f2fd,stroke:#1976d2,color:#000
    style C fill:#e8f5e9,stroke:#388e3c,color:#000
    style D fill:#fff8e1,stroke:#f9a825,color:#000
    style E fill:#fce4ec,stroke:#c2185b,color:#000
    style F fill:#f5f5f5,stroke:#9e9e9e,color:#000
    style G fill:#ede7f6,stroke:#5e35b1,color:#000
```

### 各层职责与表清单

| 层 | 表 | 粒度 | 行数 | 说明 |
|---|---|---|---|---|
| **ODS** | `ods_user_behavior_di` | 原始明细 | 9,244,421 | 外部表，全 STRING 贴源零加工，按 `dt` 分区 |
| **DWD** | `dwd_user_behavior_di` | 一行一次行为 | 9,244,421 | 类型收敛 + 去重 + 空值处理，**与 ODS 行数守恒** |
| **DIM** | `dim_user_first_active` | 用户 | 3,021,953 | 首次可观测活跃日 |
| **DWS** | `dws_user_action_day` | 用户 × 天 | 6,444,006 | |
| | `dws_product_action_day` | 商品 × 天 | 1,267,028 | |
| **ADS** | `ads_trade_overview_day` | 天 | 31 | 大盘日报 |
| | `ads_user_funnel_day` | 天 | 31 | 漏斗与新老人群结构 |
| | `ads_user_retention_day` | 新增日（cohort） | 31 | 留存分析 |
| | `ads_product_rank_day` | 天 × 排名 | 1,550 | 商品 TOP 50 |
| | `ads_category_sales_day` | 天 × 品类 | 3,843 | 品类分析（含一级品类下钻） |
| | `ads_brand_sales_day` | 天 × 品牌 | 930 | 品牌 TOP 30 |
| | `ads_user_value_rfm` | 用户 × 统计截止日 | 3,021,953 | RFM 价值分层快照 |

> 12 张表 = ODS 1 + DWD 1 + DIM 1 + DWS 2 + ADS 7。

## 五、核心口径

完整口径字典见 [`docs/02_指标口径字典.md`](docs/02_指标口径字典.md)，这里列三个最容易讲错的点：

**1. GMV** —— 无 `quantity` 字段，实为"成交单价之和"，非含件数的商品交易总额。所有金额字段注释均已标注。

**2. 行为漏斗**。各阶段按当天发生对应行为的去重人数计算，阶段人数的比值可以超过 100%。`strict_funnel_users` 统计同一天发生浏览、加购和购买三种行为的用户数，统计条件未限定事件顺序、商品或会话。

**3. 数据集首日的新用户是"伪新客"** —— 数据从 2019-10-01 开始，这天所有存量用户都会被判成新用户。实测该日"次日留存"8.44%，明显高于其他日期的 4~6%，正是因为这批人根本不是新客。留存表用 `is_data_start_cohort` 字段标记了该 cohort，看数时应排除。

## 六、关键设计决策

| # | 决策 | 原因 |
|---|---|---|
| 1 | ODS 用**外部表** | 误删表不会连带删掉 HDFS 上的原始数据 |
| 2 | DWD **不做 WHERE 过滤** | 保证 ODS 与 DWD 行数严格守恒（9,244,421），清洗逻辑可审计 |
| 3 | 首活日**固化成维表** | 现算 `MIN(dt)` 要全表扫描；且倒序补数时会算错——先跑 10-05 再跑 10-01，10-01 会被误判成老用户 |
| 4 | 日常增量与历史补数**两套 SQL** | 按天循环 31 天需 143 分钟；改成 `GROUP BY dt` + 动态分区批量补数，438 秒完成（快约 19 倍） |
| 5 | 留存**观察窗口不足置 NULL** | 数据仅 31 天，靠后的 cohort 算不出 15/30 日留存，宁可空着也不拿部分数据凑数 |
| 6 | RFM **三个分数用三种打分法** | R 固定区间（跨月可比）；F 固定区间（离散小整数，NTILE 会把并列值随机切进不同桶）；M 用 NTILE 等频但**只对有购买行为的用户分桶**，否则 281 万未购买用户会挤满第 1 桶、让所有购买用户分数失真 |
| 7 | **漏斗复用用户日表** | ADS 在一次按日聚合中计算行为人数及新老客成交指标，省去 DWD 的额外扫描、用户日 Shuffle 聚合和中间表写入及关联。 |

## 七、原三节点调度与运维

本节记录 Hive MapReduce 阶段的 T+1 调度和集群管理。Spark 单机入口见「快速开始」。

### 7.1 DolphinScheduler 工作流

```
ods_load  →  dwd_etl  →  dws_sum  →  ads_stat
 (ODS)       (DWD)       (DWS)       (ADS + 7 条校验)
```

| 配置项 | 值 | 说明 |
|---|---|---|
| 部署角色 | hadoop1：master / api / alert；hadoop2、hadoop3：worker | hadoop1 已承载 NameNode + RM + MySQL，不再放 worker |
| 全局参数 | `bizdate = $[yyyy-MM-dd-1]` | T+1 跑昨天；内置 `${system.biz.date}` 是 `yyyyMMdd`，与 `dt=2019-10-01` 不匹配 |
| 租户 | `cy` | 必须选真实 Linux 用户，`default` 是占位租户，任务会被直接拒绝 |
| 工作流失败策略 | **结束** | 上游失败就不跑下游，保住分层依赖 |
| 定时失败策略 | **继续** | 避免一次失败让定时永久停摆 |
| 负载保护 | system-mem 0.90（hadoop1 侧 0.95） | 默认 0.7 在 5.7G 虚拟机上会持续拦截任务 |

**一个必须记住的换算**：补数填的是**调度日**，`bizdate` 还要再减一天。
跑业务日期 `2019-10-01`，补数日期要填 `2019-10-02`。

工作流定义已导出为 [`scheduling/ecommerce_workflow.json`](scheduling/ecommerce_workflow.json)，
在 DS「工作流定义 → 导入」中可直接还原四个节点与依赖关系（前提：脚本已部署到 `/home/cy/scripts/`）。

> 完整部署过程、首次运行失败实录与排障命令见 [`docs/05_DolphinScheduler部署手册.md`](docs/05_DolphinScheduler部署手册.md)。

### 7.2 集群运维脚本

```bash
bash scripts/ops/dw-cluster.sh start     # ZK → HDFS/YARN → 等 safemode 退出 → DS master/api/alert → worker
bash scripts/ops/dw-cluster.sh check     # 7 项自检：ZK quorum / MySQL / HDFS / YARN / DS 进程 / 端口与 UI / OverLoad
bash scripts/ops/dw-cluster.sh status
bash scripts/ops/dw-cluster.sh stop
```

`check` 覆盖了"进程在、服务却不可用"的典型情况：DS 五个进程 RUNNING、UI 返回 200、
HDFS 退出安全模式且 DataNode 3/3、最近 10 分钟无 OverLoad 拦截，才判定集群健康。

## 八、快速开始

### Spark 单机运行

在 `hadoop1` 上以 `/home/cy/ecommerce-spark` 为项目目录。宿主机可关闭另外两台虚拟机以释放内存。准备 Python 3.8–3.12、64 位 Java 和一份完整的 `ecommerce_events.csv`。在仓库根目录执行：

```text
python3 -m venv .runtime/spark-venv
.runtime/spark-venv/bin/python -m pip install -r scripts/spark/requirements.txt
bash scripts/spark/single_node.sh start
.runtime/spark-venv/bin/python scripts/spark/run.py /home/cy/project/data/ecommerce_events.csv --master spark://127.0.0.1:7077 --verify-october
```

`hadoop1` 的项目专用 Python 3.11 安装在 `runtime/python/bin/python`。重建虚拟环境时，可以用它替换首行的 `python3`。

也可传入 `data/sample/ecommerce_events_sample.csv` 验证环境。样例运行可省略 `--verify-october`，并用 `--dashboard-data .runtime/sample-dashboard` 指定单独的导出目录。

- 每次运行在 `.runtime/spark/run-*` 中创建独立的 ODS 日文件、Hive 元数据库和 ORC 仓库。准备磁盘空间时需计入输入、副本、ORC 和 Spark 临时文件。
- Driver 与 Executor 各使用 1 GB JVM 堆，Master 和 Worker 各使用 256 MB JVM 堆。Spark RPC 使用回环地址。运行完成后可用 `bash scripts/spark/single_node.sh stop` 停止这两个服务。
- Spark 进程使用项目自己的 Spark、Hadoop 和 Hive 配置目录，内置 Metastore 使用 Derby。在已有 Hadoop、Hive 和 Spark 安装的机器上，仍可使用同样的命令。
- Spark 执行五层 DDL、DWD 日 SQL、DIM 首活维表、DWS 补数 SQL，以及 ADS 日报、留存和 RFM SQL，并负责建表、写分区和导出。
- 运行通过校验后导出原看板所需的 JSON 和 JS 文件。将虚拟机中的 `dashboard/data/` 同步到主机上的仓库后，打开 [经营分析看板](dashboard/index.html)。

2026 年 12 月 2 日，五层模型在 `hadoop1` 完成 31 天整月回放，实际建成 12 张表。ODS 和 DWD 逐日行数一致，合计 9,244,421 条。月度订单数为 291,157，GMV 为 74,948,758.44 元，RFM 覆盖 3,021,953 名用户。七类报表与重构前逐字段一致，2019-10-02 的单日漏斗结果也与历史补数一致。部署过程、代码变更及日志位置见 [Spark 单机操作记录](docs/10_Spark单机迁移记录.md)。

### 漏斗重构实测

在同一台 `hadoop1`、同一套 Spark 配置下，分别回放 13 表和 12 表方案各三次。DWS 与 ADS 日报的合计耗时中位数从 **39.15 秒降至 32.07 秒（18.1%）**，成功任务数从 **69 降至 56**，Shuffle 写入从 **402.13 MB 降至 330.40 MB**。六轮的七类报表逐字段一致。 [逐轮结果与执行计划](docs/11_漏斗重构性能对照.md)

### ORC 分区裁剪实测

对同一天的订单数和 GMV 查询，直接过滤 DWD 的 `dt` 后，ORC 扫描选入的文件数从 **74 个降至 2 个**，Spark 任务输入字节从 **7.12 MB 降至 1.03 MB（85.5%）**。两种写法各跑三次，结果一致。 [查询、执行计划与复跑命令](docs/12_ORC分区裁剪性能对照.md)

### AQE 与 Shuffle 配置实测

固定 16 个初始 Shuffle 分区，启用 AQE 后，整月回放的成功任务数从 **1,422 降至 368（74.1%）**，耗时中位数从 **146.82 秒降至 138.46 秒（5.7%）**。继续比较 8、16 和 32 个分区后，双核环境默认开启 AQE，使用 8 个初始分区。可通过 `--aqe` 和 `--shuffle-partitions` 覆盖。 [十二轮结果与复跑命令](docs/13_AQE与Shuffle配置对照.md)

### 原 Hive MapReduce 运行记录

前置：Hadoop + Hive + DolphinScheduler 集群可用，脚本部署到各节点的 `/home/cy/scripts/`，
源数据放到 `~/project/data/`。

```bash
# 0. 启动集群并自检（ZK / HDFS / YARN / DS 一次拉起）
bash scripts/ops/dw-cluster.sh start

# 1. 拆分源数据：按天拆成 31 个文件，去表头去 \r，产出行数基准清单
bash scripts/ods/split_source.sh

# 2. ODS：建库建表 → 上传并建立分区（幂等，重复执行行数不变）
hive --hivevar ods_location=/origin_data/ecommerce/mydb/ods_user_behavior_di/ -f scripts/ods/ods_ddl.sql
bash scripts/ods/ods_load.sh

# 3. DWD：建表 → 全量转换（单天用 bash scripts/dwd/dwd_load.sh 2019-10-01）
hive -f scripts/dwd/dwd_ddl.sql
bash scripts/dwd/dwd_load.sh all

# 4. DIM 建表 → DWS 建表及历史汇总（汇总前执行首活日构建）
hive -f scripts/dim/dim_ddl.sql
hive -f scripts/dws/dws_ddl.sql
bash scripts/dws/dws_load.sh all

# 5. ADS：建表 → 全量产出
hive -f scripts/ads/ads_ddl.sql
bash scripts/ads/ads_load.sh all

# 6. 看板：把 ADS 结果导成静态数据文件 → 双击 dashboard/index.html 即可看
bash scripts/ads/ads_export.sh
```

每个 `*_load.sh` 跑完会自动执行该层的校验，全部通过才会打印 `[PASS]`，否则以非 0 退出码结束，
可被调度系统捕获。

> 历史回填走命令行的 `all` 模式（批量 SQL 比按天循环快约 19 倍），逐层耗时见
> [`docs/04_运行与校验手册.md`](docs/04_运行与校验手册.md) 第四节。
> 不要用调度补数一次性跑 31 天——ADS 的留存表与 RFM 表每次都要全期重算，
> 单天全链路实测约 26 分钟（1567 s），31 天按天跑要十几个小时。

## 九、校验体系

Spark 单机入口核对 12 张表的清单，按日检查源文件、ODS 和 DWD 的行数，核对交易概览与用户日表、商品日表和品类报表的订单数或 GMV。漏斗与交易概览核对日期、活跃及支付人数，并检查新老客支付人数之和；RFM 总人数与首活日维表核对。`--verify-october` 另检查该数据集的日期范围、总行数、订单数和 GMV。

下表记录原 Hive Shell 脚本的校验项目。

数据分层最大的风险是"某一层算错，下游报表跟着错且没人发现"。本项目每层都建了跨层反查：

| 层 | 校验规则 |
|---|---|
| ODS | 各分区行数与拆分清单 `_manifest.txt` 逐日比对；重复上传行数不变（幂等） |
| DWD | ① ODS 行数 = DWD 行数 ② 主键组合唯一 ③ 输出文件数检查 |
| DIM | 首活日按用户唯一，RFM 用户数与首活维表核对 |
| DWS | 用户日表与商品日表的订单数和 GMV 逐日一致，历史脚本抽查 DWD 用户与商品去重数 |
| ADS | ① 大盘 GMV = DWS GMV = 74,948,758.44 ② 订单数 = 291,157 ③ **每个 `dt` 分区恰好 1 行**（无重复日期）；单天模式额外校验目标分区已产出，全量模式校验覆盖 31 天 ④ 品类 GMV 合计 = 大盘（证明未知分组没丢数） ⑤ 新客+老客下单人数 = 支付人数 ⑥ 留存 cohort 数与窗口约束 ⑦ RFM 用户数 = 维表用户数 |

## 十、数据结论

| 指标 | 值 |
|---|---|
| 全月 GMV | ¥74,948,758.44 |
| 订单数 | 291,157 |
| 活跃用户 / 商品 | 3,021,953 / 142,473 |
| 客单价 / ARPU | 227~296 元 / 9.7~17.1 元 |
| 浏览→支付转化率 | 3.5% ~ 5.1% |
| 次日留存 | 4% ~ 8%（首日 cohort 除外，见上文口径 3） |

**业务洞察：**

- **GMV 高度集中**：`electronics.smartphone` 单品类占全月 64.23%，未知品类占 11.2%，其余百余个品类合计不足 25%
- **10-14 是月度峰值**（GMV 355 万），10-15 加购数达月内最高（5,515）
- **用户价值集中在少数人**：仅 11,025 人（占活跃用户 0.36%）贡献了 1,596 万 GMV；93.1% 的用户全月未产生购买
- **ORC + Snappy 压缩效果**：DWD 层 459.8 MB，相比 CSV 源数据 1.1 GB 节省约 58%

## 十一、项目结构

```
.
├── README.md
├── .gitattributes            # 行尾统一为 LF，避免 Shell 脚本出现 bad interpreter
├── .gitignore
├── docs/
│   ├── 01_分层设计与建模.md
│   ├── 02_指标口径字典.md
│   ├── 03_踩坑记录.md
│   ├── 04_运行与校验手册.md
│   ├── 05_DolphinScheduler部署手册.md
│   ├── 06_ADS性能诊断与优化方向.md
│   ├── 07_ADS_SQL优化方案.md    # 单天 ADS 1385 s → 1062 s；生产复跑 1302 s → 1024 s
│   ├── 08_MR与Spark引擎评估.md  # 迁移前的引擎评估
│   ├── 09_可视化看板.md         # 静态 ECharts 看板：选型、口径、踩坑
│   ├── 10_Spark单机迁移记录.md   # 部署、建模调整与运行验证
│   ├── 11_漏斗重构性能对照.md    # 六轮回放、执行计划及运行指标
│   ├── 12_ORC分区裁剪性能对照.md # 单日查询、文件扫描及任务输入字节
│   ├── 13_AQE与Shuffle配置对照.md # 四种 Spark 配置与十二轮回放
│   └── notes/                # 学习笔记
│       ├── knowledge/        # 整理过的知识卡（分层思维 + Hive/MySQL/ZK/DS/Shell）
│       └── *.md              # 早期原始笔记（部分路径为旧版）
├── scripts/
│   ├── ods/    split_source.sh · ods_ddl.sql · ods_load.sh · ods_add_partition.sql
│   ├── dwd/    dwd_ddl.sql · dwd_etl.sql · dwd_load.sh
│   ├── dim/    dim_ddl.sql · dim_user_first_active.sql
│   ├── dws/    dws_ddl.sql · dws_etl_day.sql · dws_backfill.sql · dws_load.sh
│   ├── ads/    ads_ddl.sql · ads_etl_day.sql · ads_backfill.sql
│   │           ads_retention.sql · ads_rfm.sql · ads_load.sh · ads_export.sh
│   ├── ops/    dw-cluster.sh          # 原三节点集群运维
│   └── spark/  single_node.sh · run.py · validate.sql · requirements.txt
├── dashboard/                # 可视化看板（纯静态，双击 index.html 即可看）
│   ├── index.html            # 5 个板块 11 张图
│   ├── echarts.min.js        # 本地依赖，不依赖 CDN
│   └── data/                 # 看板读取的 JSON / JS
├── scheduling/
│   └── ecommerce_workflow.json        # DS 工作流定义，可在 UI 直接导入
└── data/
    └── sample/ecommerce_events_sample.csv   # 1 万行样本，供快速验证
```

## 十二、后续规划

- [x] **原 DolphinScheduler 工作流**：四层串行运行，全局参数 `bizdate` 支持 T+1 与补数。
- [ ] **Spark 定时调度**：完整回放入口已就绪，后续接入定时任务。
- [x] **可视化看板**：ADS 导出静态 JSON + ECharts 单页（[`docs/09`](docs/09_可视化看板.md)）。未用 Superset：环境无 python3/pip、HiveServer2 未启动、hadoop1 仅剩 1.5 GB 内存，而 ADS 全量仅 14.6 MB，静态导出的收益/成本比远高于装一套 BI
- [x] **ADS SQL 优化**：校验合并、留存去 DISTINCT、日期下推、CLI 合并（[`docs/07`](docs/07_ADS_SQL优化方案.md)），单天对照 1385 s → 1062 s（−23%），数据指纹零漂移；脚本同步到执行节点后**生产复跑 1302 s → 1024 s（17m04s，−21.4%）**
- [x] **Spark 单机运行**：在 `hadoop1` 上完成五层建表、计算、校验及看板导出。
- [x] **DIM 用户首活日**：独立建表与构建脚本，供 DWS、留存和 RFM 共用。

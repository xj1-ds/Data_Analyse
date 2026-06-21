# 电商用户行为数据仓库 — Spark ETL 项目总结方案书

---

## 目录

1. [项目背景与目标](#一项目背景与目标)
2. [数据说明](#二数据说明)
3. [技术架构](#三技术架构)
4. [数据仓库分层设计](#四数据仓库分层设计)
5. [11 张表详解](#五11-张表详解)
6. [ETL 代码详解](#六etl-代码详解)
7. [调试过程 — 10 个 Bug 及修复](#七调试过程--10-个-bug-及修复)
8. [测试策略](#八测试策略)
9. [Power BI 可视化](#九power-bi-可视化)
10. [项目总结](#十项目总结)

---

## 一、项目背景与目标

### 1.1 业务背景

模拟一家电商平台的用户行为分析需求。平台记录了用户对商品的三种行为：

- **浏览（view）**：用户查看了某商品详情页
- **加购（addtocart）**：用户将商品加入购物车
- **购买（transaction）**：用户完成下单支付

业务方需要 4 个看板来监控运营状况：

| 看板 | 需求 | 对应图表 |
|------|------|---------|
| 流量看板 | 总体流量、高峰时段 | KPI 卡片 + 热力图 |
| 转化看板 | 浏览→加购→购买转化率 | 漏斗图 + 星期效应 |
| 销售看板 | 哪些商品/品类卖得好 | 排行榜 + 树状图 |
| 用户看板 | 用户活跃度分层 | 饼图 + 明细表 |

### 1.2 技术目标

1. 用 **Spark (PySpark)** 搭建完整的 4 层数据仓库（ODS → DWD → DWS → ADS）
2. 数据存储于 **HDFS（Parquet）+ MySQL**
3. 最终通过 **Power BI** 呈现可视化看板
4. 建立本地测试→集群验证→正式运行的完整开发流程

---

## 二、数据说明

### 2.1 数据集

使用 **RetailRocket E-commerce** 公开数据集（Kaggle），包含：

| 文件 | 行数 | 内容 |
|------|------|------|
| `events.csv` | ~275 万 | 用户行为日志（timestamp, visitorid, event, itemid, transactionid） |
| `item_properties.csv` | ~2000 万 | 商品属性（取 categoryid 相关行 → 提取商品品类归属） |
| `category_tree.csv` | 1669 | 品类层级树（父品类、子品类） |

### 2.2 数据预处理

原始数据问题：

- **无商品价格** → 生成 `generate_price.py` 为每个商品随机分配固定价格（1~500 元）
- **时间戳是 Unix 毫秒** → 在 DWD 层转换为 `timestamp` 类型
- **品类隐藏在 item_properties 中** → 提取 `property=categoryid` 的行，窗口函数取最新值

---

## 三、技术架构

### 3.1 集群拓扑

```
                    ┌─────────────────────────────┐
                    │     Windows (开发机)           │
                    │  PyCharm + conda spark38      │
                    │  Power BI Desktop             │
                    └────────────┬────────────────┘
                                 │ SSH (NAT)
              ┌──────────────────┼──────────────────┐
              │                  │                  │
    ┌─────────▼──────┐  ┌───────▼──────┐  ┌───────▼──────┐
    │   node1 (161)  │  │  node2 (162) │  │  node3 (163) │
    │  NameNode      │  │  DataNode    │  │  DataNode    │
    │  ResourceMgr   │  │  NodeManager │  │  NodeManager │
    │  MySQL 5.1     │  │              │  │              │
    │  Spark Driver  │  │  Executor    │  │  Executor    │
    └────────────────┘  └──────────────┘  └──────────────┘
              │                  │                  │
              └──────────────────┴──────────────────┘
                         HDFS (3副本)
```

### 3.2 组件版本

| 组件 | 版本 | 角色 |
|------|------|------|
| VMware | 17.x | 虚拟化平台 |
| CentOS | 7.x | 操作系统 |
| Hadoop | 3.3.0 | 分布式文件系统 + 资源调度 |
| Spark | 3.2.0 | 分布式计算引擎（PySpark on YARN） |
| JDK | 1.8.0 | Java 运行时 |
| Python | 3.8.8 | PySpark 代码 |
| MySQL | 5.1 | 数据仓库目标库 |
| Power BI | Desktop | 可视化报表 |
| PyCharm | Professional | IDE + SSH + Deployment |

---

## 四、数据仓库分层设计

### 4.1 四层架构

```
┌──────────────────────────────────────────────────────────────────┐
│                        数据源 (CSV)                               │
│    events.csv / item_price.csv / item_category.csv / category.csv │
└──────────────────────────┬───────────────────────────────────────┘
                           │  spark.read.csv()
                           ▼
┌──────────────────────────────────────────────────────────────────┐
│  ODS 层（贴源层 — Operational Data Store）                        │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │ 职责: 与源数据完全一致，不做任何清洗转换                        │ │
│  │ 存储: HDFS Parquet (列式压缩，节省 60-80% 空间)               │ │
│  │ 表: ods_events / ods_item_price / ods_item_category         │ │
│  │ 行数: ~275万 (仅HDFS，不入MySQL)                             │ │
│  └─────────────────────────────────────────────────────────────┘ │
└──────────────────────────┬───────────────────────────────────────┘
                           │ 去重 / 关联价格 / 关联品类 / 维度退化
                           ▼
┌──────────────────────────────────────────────────────────────────┐
│  DWD 层（明细层 — Data Warehouse Detail）                         │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │ 职责: 数据清洗、维度退化、表关联，形成一张大宽表                 │ │
│  │ 核心操作:                                                     │ │
│  │  · dropDuplicates() → 去重                                   │ │
│  │  · from_unixtime() → 时间戳拆为 date/hour/weekday             │ │
│  │  · join + broadcast → 中小表用广播Join，避免Shuffle           │ │
│  │  · 窗口函数 → 每商品取最新品类                                 │ │
│  │ 存储: HDFS Parquet                                           │ │
│  │ 表: dwd_user_behavior (1行 = 1次事件)                         │ │
│  └─────────────────────────────────────────────────────────────┘ │
└──────────────────────────┬───────────────────────────────────────┘
                           │ groupBy + agg 按主题聚合
                           ▼
┌──────────────────────────────────────────────────────────────────┐
│  DWS 层（汇总层 — Data Warehouse Service）                        │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │ 职责: 按天/小时/商品/品类/用户等维度预聚合                     │ │
│  │ 核心操作: groupBy().agg(countDistinct / sum / avg / when)    │ │
│  │ 存储: HDFS Parquet + MySQL (小表)                            │ │
│  │ 表: 5张 (见下表)                                              │ │
│  └─────────────────────────────────────────────────────────────┘ │
└──────────────────────────┬───────────────────────────────────────┘
                           │ row_number() 排名 / concat 格式化 / TOP N
                           ▼
┌──────────────────────────────────────────────────────────────────┐
│  ADS 层（应用层 — Application Data Service）                      │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │ 职责: 直接面向报表，不再做复杂聚合                            │ │
│  │ 核心操作: row_number().over(Window) → TOP N 排名              │ │
│  │          spark.createDataFrame() → 手工构造小DataFrame        │ │
│  │ 存储: MySQL (全部)                                           │ │
│  │ 表: 6张 (对应4个看板)                                         │ │
│  └─────────────────────────────────────────────────────────────┘ │
└──────────────────────────┬───────────────────────────────────────┘
                           │ JDBC / CSV
                           ▼
                  ┌─────────────────┐
                  │   Power BI       │
                  │  4 个看板页面     │
                  └─────────────────┘
```

### 4.2 存储策略

| 层 | HDFS Parquet | MySQL | 原因 |
|------|-------------|-------|------|
| ODS | 全部 | 无 | 275万行太大，MySQL 写入 15+ 分钟 |
| DWD | 全部 | 无 | 275万行太大，供后续层直接读 |
| DWS | 全部 | 小表(≤139行) | 小表入 MySQL 供 BI 查询 |
| ADS | 无 | 全部 | 6张表合计 < 60行，秒级查询 |

### 4.3 为什么 ODS/DWD 不入 MySQL？

- 275 万行写入 MySQL 要 15-20 分钟，拖慢整个 ETL
- 后续 DWS/ADS 只需要汇总数据，明细层存在 HDFS 已足够
- 面试话术：**"大数据量明细层不适合关系型数据库，我用 HDFS Parquet 列式存储，需要时通过 Spark SQL 读取分析"**

---

## 五、11 张表详解

### 5.1 DWD 层（1 张明细表）

| 表名 | 行数 | 粒度 | 关键字段 |
|------|------|------|---------|
| `dwd_user_behavior` | ~275万 | 1行=1次事件 | user_id, item_id, event_type, event_date, event_hour, event_weekday, price, category_id |

这是整个数仓的**唯一事实表**，后续所有聚合都从这里出。关键维度退化（日期→年月日、时间戳→小时/星期）在 DWD 层一次完成，避免后续重复计算。

### 5.2 DWS 层（5 张汇总表）

| # | 表名 | 行数 | 粒度 | 用途 |
|---|------|------|------|------|
| 1 | `dws_daily_metrics` | 139 | 1天 | 每日 UV/PV/加购/购买/GMV/转化率（4个转化率） |
| 2 | `dws_hourly_behavior` | 24 | 1小时 | 全天24小时的浏览/加购/购买分布 |
| 3 | `dws_item_stats` | 23.5万 | 1个商品 | 每商品的销量/收入/价格/转化率 |
| 4 | `dws_category_stats` | ~1K | 1个品类 | 每品类的总销量/总收入/客单价 |
| 5 | `dws_user_tier_summary` | 7 | 1个层级 | 用户按活跃度分7档，统计人数和购买 |

### 5.3 ADS 层（6 张应用表）

| # | 表名 | 行数 | 看板 | 说明 |
|---|------|------|------|------|
| 1 | `ads_kpi_overview` | 9 | 流量/综合 | 9项核心指标：UV/PV/GMV/4个转化率/客单价/复购率/时间范围 |
| 2 | `ads_funnel` | 3 | 转化 | 浏览→加购→购买三步漏斗，含绝对转化率+相对转化率 |
| 3 | `ads_item_top_sales` | 20 | 销售 | 按销量排名TOP20商品，含销量/收入/价格/转化率 |
| 4 | `ads_category_top` | 10 | 销售 | 按销售额排名TOP10品类，含销售额/销量/商品数/客单价 |
| 5 | `ads_hourly_heatmap` | 24 | 流量 | 24小时时段标签("08:00")+浏览占比+购买占比 |
| 6 | `ads_weekday_analysis` | 7 | 转化 | 周一~周日平均UV/PV，含中文星期名 |

### 5.4 表关系图

```
dwd_user_behavior (275万行)
    │
    ├──→ groupBy(event_date) ──→ dws_daily_metrics (139行)
    │                                ├──→ ads_kpi_overview (9行)
    │                                ├──→ ads_funnel (3行)
    │                                └──→ ads_weekday_analysis (7行)
    │
    ├──→ groupBy(event_hour) ──→ dws_hourly_behavior (24行)
    │                                └──→ ads_hourly_heatmap (24行)
    │
    ├──→ groupBy(item_id) ────→ dws_item_stats (23.5万行)
    │    │                           └──→ ads_item_top_sales (20行)
    │    └──→ groupBy(category_id) ─→ dws_category_stats (~1K行)
    │                                     └──→ ads_category_top (10行)
    │
    └──→ groupBy(user_id) + 分桶 ──→ dws_user_tier_summary (7行)
```

---

## 六、ETL 代码详解

### 6.1 项目文件结构

```
spark_etl/
├── config.py                  # 全局配置
├── mysql_ddl.sql              # MySQL 11张表 DDL
├── spark_ods.py               # ODS：CSV → HDFS Parquet
├── spark_dwd.py               # DWD：清洗/去重/关联 (275万行)
├── spark_dws.py               # DWS：5张汇总表
├── spark_ads.py               # ADS：6张应用表
├── spark_all.py               # 主控脚本，一键串行4层
├── test_local.py              # 本地逻辑验证
├── test_cluster.py            # 集群数据验证
├── export_for_powerbi.sh      # 导出 MySQL → 管道符文件
└── README.md                  # 本方案书
```

### 6.2 各层关键代码逻辑

#### ODS 层核心逻辑

```
CSV (HDFS) ──spark.read──→ DataFrame ──.write.parquet──→ HDFS Parquet
  · Schema 手动定义 (StructType)，避免 Spark 自动推断扫描两次
  · 大表跳过 MySQL，仅存 HDFS
```

#### DWD 层核心逻辑

```
ODS Parquet ──→ 去重 → 时间戳展开 → JOIN 价格 → 窗口取品类 → 标准化命名
  核心算子: dropDuplicates / from_unixtime / join(broadcast) / na.fill
```

#### DWS 层核心逻辑

```
DWD ──groupBy(日期)──→ 每日指标 (UV/PV/GMV/4个转化率)
    ──groupBy(小时)──→ 时段分布 (浏览/加购/购买)
    ──groupBy(商品)──→ 商品统计 (销量/收入/转化率)
    ──groupBy(品类)──→ 品类统计 (销售额/销量/客单价)
    ──groupBy(用户)+when分桶──→ 用户分层 (7档)
  核心算子: groupBy().agg(countDistinct/sum/when) / withColumn / window函数
```

#### ADS 层核心逻辑

```
DWS Parquet ──→ 读每日/时段/商品/品类汇总
    ├── createDataFrame() → 手工构造 KPI 卡片 (9行)
    ├── createDataFrame() → 手工构造 漏斗数据 (3行)
    ├── row_number().over(Window.orderBy(desc)) → 取 TOP 20/10
    ├── concat + lpad → 格式化时段标签 "08:00"
    └── groupBy + when 映射 → 星期中文名
  全部写入 MySQL → 供 Power BI 查询
```

### 6.3 核心 Spark 算子速查表

| 算子 | 类型 | 等价 SQL | 用途 |
|------|------|---------|------|
| `df.groupBy("col").agg(countDistinct("x"), sum("y"))` | Transform | `SELECT col, COUNT(DISTINCT x), SUM(y) FROM t GROUP BY col` | 分组聚合 |
| `df.withColumn("new", col("a")/col("b"))` | Transform | `SELECT *, a/b AS new FROM t` | 新增列 |
| `df.join(broadcast(small), on="id", "left")` | Transform | `LEFT JOIN small ON t.id = small.id` | Map-Side Join |
| `when(cond, val).otherwise(val2)` | Transform | `CASE WHEN cond THEN val ELSE val2 END` | 条件分支 |
| `row_number().over(Window.orderBy(desc("cnt")))` | Transform | `ROW_NUMBER() OVER(ORDER BY cnt DESC)` | 排名 |
| `df.dropDuplicates(["a","b"])` | Transform | `SELECT DISTINCT a,b FROM t` | 去重 |
| `df.count()` | **Action** | `SELECT COUNT(*) FROM t` | 触发生效 |
| `df.write.parquet("hdfs://...")` | Sink | — | 写 HDFS |
| `df.write.jdbc(url, table, props)` | Sink | — | 写 MySQL |

### 6.4 3 个 PySpark 核心陷阱（本地测试必须覆盖）

| 陷阱 | 错误写法 | 正确写法 | 报错信息 |
|------|---------|---------|---------|
| `spark_round` 传 Python 值 | `spark_round(2.588, 2)` | `Python round(2.588, 2)` | `TypeError: Invalid argument, not a string or column` |
| `when` 传 Python 值 | `when(total > 0, lit(1))` | `when(lit(total) > 0, lit(1))` | `condition should be a Column` |
| `max` 函数冲突 | `max("category_id")` | `spark_max("category_id")` | `AttributeError: 'str' object has no attribute 'alias'` |

---

## 七、调试过程 — 10 个 Bug 及修复

这是本项目最核心的实战经验部分，记录了从首次部署到最终成功运行的全部排错过程。

| # | Bug | 根因 | 修复 | 教训 |
|---|-----|------|------|------|
| 1 | `mysql-connector-java-8.0.33.jar not found` | jar 路径写错 | 改为实际路径 `/export/server/spark/jars/mysql-connector-java-5.1.32.jar` | 部署前确认 jar 路径 |
| 2 | `Unsupported encoding 'utf8mb4'` | MySQL 5.1 驱动不支持 | 全部 JDBC URL 改为 `UTF-8` | 驱动版本与 MySQL 版本要匹配 |
| 3 | `AttributeError: 'str' object has no attribute 'alias'` | `max("col")` 调用了 Python 内置 `max()` | `from pyspark.sql.functions import max as spark_max` | PySpark 函数名会与 Python 内置冲突 |
| 4 | `MySQLIntegrityConstraintViolation: total_sales cannot be null` | 聚合结果有 NULL | `.na.fill(0, subset=[...])` 在写 MySQL 前填充 | MySQL 有 NOT NULL 约束时提前消除 NULL |
| 5 | `TypeError: Invalid argument: 2.588 of type float` | 把 Python float 传给了 `spark_round` | `round()` 用于 Python 值，`spark_round()` 只用于 Column | 理解 round vs spark_round 的区别 |
| 6 | `condition should be a Column` | `when(total_tx > 0, ...)` 传 Python int | `when(lit(total_tx) > 0, ...)` 用 lit() 包装 | Python 值出现在 PySpark 表达式里必须 lit() |
| 7 | `Cannot run program "python3": error=2` | executor 找不到 `python3` 命令 | `--conf spark.pyspark.python=/root/anaconda3/bin/python3` 写绝对路径 | executor 节点的 PATH 不同于 driver |
| 8 | 运行超 15 分钟 | 275万行写入 MySQL | ODS/DWD 大表跳过 MySQL，仅存 HDFS Parquet | 大数据不适合直接写关系型数据库 |
| 9 | Windows `SocketTimeoutException: Accept timed out` | Windows 无 `fork()`，PySpark daemon 启动慢 | ① local[1] ② `PYSPARK_PIN_THREAD=true` ③ 最终方案：上集群跑测试 | Windows PySpark 开发体验差，应优先集群测试 |
| 10 | Power BI 通过 MySQL 连接器报错 | Connector 版本与 MySQL 5.1 认证协议不匹配 | 导出为管道符分隔文本，Power BI 直接读取 | 跨平台连接时 ODBC/Connector 兼容性很玄学 |

---

## 八、测试策略

### 8.1 分层测试

```
          ┌──────────────────────────┐
          │ test_cluster.py           │  ← 集群 YARN 全量验证
          │ spark-submit on YARN      │     读 HDFS Parquet 真实数据
          │ 30+ 项校验                │     1-2分钟，数据值 == 正式结果
          ├──────────────────────────┤
          │ test_local.py             │  ← Windows 本地逻辑验证
          │ local[1] + 1% 采样        │     验证语法/陷阱/逻辑
          │ 27 项校验                 │     30-60秒
          └──────────────────────────┘
```

### 8.2 测试覆盖清单

| 层 | 校验项 | 方式 |
|------|-------|------|
| DWD | 列存在、event_type 合法、price 无 NULL、日期范围 | count + filter |
| DWS | 行数合理、列存在、NULL 填充 | count + columns |
| ADS | KPI 9行、漏斗3行、TOP行数、时段24行、星期7行 | count + createDataFrame |
| 陷阱 | spark_round/when/lit/round 4 项 | try/except 异常断言 |

---

## 九、Power BI 可视化

### 9.1 数据获取

由于虚拟机是 NAT 网络，Windows 无法直接访问，采用 **导出文本文件** 方式：

```bash
# VM 上一键导出
bash export_for_powerbi.sh

# Windows PowerShell 下载
scp -r root@192.168.88.161:/root/powerbi_data D:\powerbi_data
```

分隔符使用管道符 `|`，避免与数字千分位逗号冲突。

### 9.2 看板布局

| 页面 | 图表 | 数据表 |
|------|------|--------|
| **流量看板** | 多行卡片图（9个KPI）+ 堆积柱状图（时段热力） | ads_kpi_overview + ads_hourly_heatmap |
| **转化看板** | 漏斗图（浏览→加购→购买）+ 折线图（星期效应） | ads_funnel + ads_weekday_analysis |
| **销售看板** | 条形图（TOP20商品）+ 树状图（TOP10品类）+ 表格 | ads_item_top_sales + ads_category_top |
| **用户看板** | 饼图（用户分层）+ 明细表格 | dws_user_tier_summary |

---

## 十、项目总结

### 10.1 核心收获

1. **数据仓库分层思想**：ODS（贴源）→ DWD（清洗明细）→ DWS（主题汇总）→ ADS（应用报表），每层职责清晰，数据血缘可追溯

2. **PySpark 实战能力**：
   - `groupBy().agg()` 分组聚合模式
   - `Window` + `row_number()` 排名取 TOP N
   - `broadcast()` 广播 Join 避免 Shuffle
   - `spark.createDataFrame()` 手工构造小 DataFrame

3. **Java 生态的理解**：JDBC URL、MySQL 驱动版本兼容、JAR 依赖管理

4. **PySpark 陷阱**：`round` vs `spark_round`、`lit()` 包装、函数命名冲突

5. **Windows Spark 开发的限制**：`Accept timed out` 是 Windows 特有的底层问题，用 `PYSPARK_PIN_THREAD` 或直接上集群解决

6. **调试排错方法论**：看日志时**先找 `Caused by:`** 找到根因，再逐层往上回溯

### 10.2 技术栈全景

```
开发环境: Windows + PyCharm + conda
代码管理: PyCharm Deployment → VM
分布式存储: HDFS (NameNode + 2 DataNode)
分布式计算: PySpark on YARN (1 Driver + 3 Executor)
数据仓库: MySQL 5.1 (ecommerce_dw)
OLAP 引擎: Spark SQL / DataFrame API
数据可视化: Power BI Desktop
```

### 10.3 命令速查

```bash
# ===== Hadoop =====
start-all.sh                              # 启动 HDFS + YARN
hdfs dfsadmin -report                     # 查看集群状态
hdfs dfs -ls /user/data_analyse/          # 浏览 HDFS

# ===== MySQL =====
mysql -uroot -p123456                     # 登录
show databases;                           # 查看数据库
use ecommerce_dw; show tables;            # 查看表

# ===== 完整 ETL =====
cd /root/spark_etl
spark-submit --master yarn --deploy-mode client \
  --driver-memory 1g --executor-memory 2g --executor-cores 1 --num-executors 3 \
  --jars /export/server/spark/jars/mysql-connector-java-5.1.32.jar \
  --conf spark.pyspark.python=/root/anaconda3/bin/python3 \
  spark_all.py

# ===== 数据导出 =====
bash export_for_powerbi.sh                # MySQL → 文本文件
```

---

*项目完成时间：2026-06-19*  
*作者技术栈：Python · PySpark · Hadoop · MySQL · Power BI*

# 电商用户行为数据仓库 — Spark ETL

基于 **Spark + Hadoop + MySQL + Power BI** 的完整数据仓库项目，从 275 万行电商行为日志中搭建四层数仓（ODS → DWD → DWS → ADS），最终输出 4 个业务看板。

---

## 项目成果

| 看板 | 表 | 指标 |
|------|-----|------|
| 流量看板 | ads_kpi_overview, ads_hourly_heatmap | UV 140万, PV 266万, 24小时分布 |
| 转化看板 | ads_funnel, ads_weekday_analysis | 浏览→加购 2.59%, 加购→购买 32.56% |
| 销售看板 | ads_item_top_sales, ads_category_top | TOP20 商品, TOP10 品类 |
| 用户看板 | dws_user_tier_summary | 复购率 21.98%, 用户7档分层 |

---

## 技术栈

```
Python (PySpark)  ·  Spark on YARN  ·  HDFS  ·  MySQL  ·  Power BI  ·  Linux Shell
```

## 文件结构

```
├── generate_price.py            # 商品价格生成
├── analysis.py                  # Pandas 分析
└── spark_etl/
    ├── README.md                # 详细项目方案书
    ├── config.py                # 全局配置
    ├── mysql_ddl.sql            # MySQL 建库建表 DDL
    ├── spark_ods.py             # ODS 层：CSV → HDFS Parquet
    ├── spark_dwd.py             # DWD 层：清洗/去重/关联
    ├── spark_dws.py             # DWS 层：5张汇总表
    ├── spark_ads.py             # ADS 层：6张应用表
    ├── spark_all.py             # 一键串行执行 4 层
    ├── test_local.py            # 本地逻辑验证
    ├── test_cluster.py          # 集群验证
    └── export_for_powerbi.sh    # MySQL → 文本文件导出
```

## 数仓分层

```
数据源 (CSV 275万行)
    │ spark.read.csv()
    ▼
ODS (贴源层)     — HDFS Parquet, 不处理
    │ dropDuplicates / join / 维度退化
    ▼
DWD (明细层)     — 清洗后大宽表, 1行=1次事件
    │ groupBy + agg 按主题聚合
    ▼
DWS (汇总层)     — 5张汇总表: 日/时/商品/品类/用户
    │ row_number() TOP N / createDataFrame
    ▼
ADS (应用层)     — 6张看板表, 全部入 MySQL
    │
    ▼
Power BI 可视化
```

## 集群拓扑

| 节点 | IP | 角色 |
|------|-----|------|
| node1 | 192.168.88.161 | NameNode + ResourceManager + MySQL |
| node2 | 192.168.88.162 | DataNode + NodeManager |
| node3 | 192.168.88.163 | DataNode + NodeManager |

## 运行命令

```bash
# 完整 ETL
spark-submit --master yarn --deploy-mode client \
  --driver-memory 1g --executor-memory 2g --num-executors 3 \
  --jars /export/server/spark/jars/mysql-connector-java-5.1.32.jar \
  --conf spark.pyspark.python=/root/anaconda3/bin/python3 \
  spark_all.py

# 导出 Power BI 数据
bash export_for_powerbi.sh
```

## 详细方案书

参见 [spark_etl/README.md](spark_etl/README.md) — 包含表结构、代码详解、10 个 Bug 排错记录、PySpark 陷阱总结。

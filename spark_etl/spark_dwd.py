"""
================================================================================
Spark DWD 层 - 数据明细层 (最重要的一层！)
================================================================================
【功能】从 HDFS ODS 读数据 → 清洗/去重/维度退化 → 写入 MySQL DWD 表

【数仓分层知识 - DWD层做什么】
  DWD (Data Warehouse Detail) 明细层，是整个数仓的核心：
  - 数据清洗: 去重、处理NULL、统一格式
  - 维度退化: 把时间戳拆成 date/hour/weekday（减少后续JOIN）
  - 数据关联: 事实表关联维度表（商品→价格、商品→品类）
  - 标准化: 统一字段命名、统一数据类型

【本脚本用到的 Spark 算子（重点学习！）】
  ========== Transform 算子（惰性，不触发计算）==========
  .dropDuplicates()    → 去重，类似 SQL 的 SELECT DISTINCT
  .withColumn()        → 新增/替换列，最重要的转换算子
  .drop()              → 删除列
  .join()              → 表关联，类似 SQL 的 JOIN
  .filter() / .where() → 过滤行
  .select()            → 选择列
  .na.fill()           → 填充 NULL 值
  
  ========== Action 算子（触发计算）==========
  .count()             → 计数，触发整个 DAG 执行
  .show()              → 显示前 N 行
  .write.jdbc()        → 写入 MySQL

【DataFrame 与 RDD 的关系】
  DataFrame = RDD[Row] + Schema
  DataFrame 操作会被 Catalyst 优化器自动优化（比手写 RDD 快）
  但你学过的 map/filter/reduce 等 RDD 算子原理完全适用于 DataFrame

【spark-submit 提交命令】
  spark-submit \
    --master yarn \
    --deploy-mode client \
    --driver-memory 2g \
    --executor-memory 4g \
    --executor-cores 2 \
    --num-executors 3 \
    --jars /export/server/spark/jars/mysql-connector-java-5.1.32.jar \
    spark_dwd.py \
    --hdfs-namenode hdfs://node1.itcast.cn:8020 \
    --mysql-host 192.168.88.161 \
    --mysql-password root123
================================================================================
"""

import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_unixtime, to_date, hour, dayofweek, lit, when, broadcast
)
# 以上是常用的 Spark SQL 函数:
#   col("name")       → 引用列，等价于 df["name"]
#   from_unixtime()   → Unix时间戳转字符串
#   to_date()         → 转日期类型
#   hour()            → 提取小时
#   dayofweek()       → 提取星期几 (1=周日, 2=周一 ... 需要-1对齐)
#   lit(value)        → 创建常量列
#   when(条件, 值)    → 类似 SQL CASE WHEN
#   broadcast(df)     → 小表广播（让 JOIN 变成 Map-Side Join，避免 Shuffle）


def parse_args():
    parser = argparse.ArgumentParser(description="DWD层数据清洗与入库")
    parser.add_argument("--hdfs-namenode", default="hdfs://node1.itcast.cn:8020")
    parser.add_argument("--mysql-host", default="192.168.88.161")
    parser.add_argument("--mysql-port", default="3306")
    parser.add_argument("--mysql-user", default="root")
    parser.add_argument("--mysql-password", default="123456")
    parser.add_argument("--mysql-database", default="ecommerce_dw")
    return parser.parse_args()


def main():
    args = parse_args()
    hdfs_ods = f"{args.hdfs_namenode}/user/data_analyse/ods"
    hdfs_dwd = f"{args.hdfs_namenode}/user/data_analyse/dwd"
    jdbc_url = (
        f"jdbc:mysql://{args.mysql_host}:{args.mysql_port}/{args.mysql_database}"
        "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai"
        "&characterEncoding=UTF-8"
    )
    jdbc_props = {
        "user": args.mysql_user,
        "password": args.mysql_password,
        "driver": "com.mysql.jdbc.Driver",
        "batchsize": "5000",
        "truncate": "true",
    }

    # ==========================================================================
    # 1. 创建 SparkSession
    # ==========================================================================
    spark = SparkSession.builder \
        .appName("EcommerceDW_DWD") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("DWD 层 - 数据清洗与维度退化")
    print("=" * 60)

    # ==========================================================================
    # 2. 从 HDFS ODS 读取 Parquet
    # ==========================================================================
    # Parquet 读取比 CSV 快 5-10 倍，且自带 Schema 信息
    print("\n[Step 1] 从 HDFS ODS 读取数据...")
    df_events = spark.read.parquet(f"{hdfs_ods}/events")
    df_price = spark.read.parquet(f"{hdfs_ods}/item_price")
    df_category = spark.read.parquet(f"{hdfs_ods}/item_category")
    df_tree = spark.read.parquet(f"{hdfs_ods}/category_tree")

    print(f"  events:      {df_events.count():,} 行")
    print(f"  price:       {df_price.count():,} 行")
    print(f"  category:    {df_category.count():,} 行")
    print(f"  tree:        {df_tree.count():,} 行")

    # ==========================================================================
    # 3. 数据清洗 - 去重
    # ==========================================================================
    print("\n[Step 2] 去重...")
    before = df_events.count()
    
    # dropDuplicates(subset) 按指定列去重，保留第一条
    # 【与 RDD.distinct() 的区别】
    #   RDD.distinct() = 对所有列去重，会触发 Shuffle
    #   DataFrame.dropDuplicates(["a","b"]) = 只按 a,b 列去重
    df_clean = df_events.dropDuplicates(
        ["timestamp", "visitorid", "event", "itemid"]
    )
    after = df_clean.count()
    print(f"  去重前: {before:,} → 去重后: {after:,} ({before - after:,} 条重复)")

    # ==========================================================================
    # 4. 时间维度退化 (最重要的步骤！)
    # ==========================================================================
    # 【什么是"维度退化"？】
    #   把维度属性直接加到事实表中，避免后续每次查询都 JOIN 时间维度表。
    #   时间维度是最常用的，提前算好 date/hour/weekday 能极大加速后续分析。
    print("\n[Step 3] 时间维度退化...")

    df_dwd = df_clean \
        .withColumn(
            "event_datetime",
            # from_unixtime(col/1000) 把 Unix 毫秒 → 秒 → Timestamp
            # 除以 1000 是因为原始时间戳是毫秒
            from_unixtime(col("timestamp") / 1000).cast("timestamp")
        ) \
        .withColumn(
            "event_date",
            to_date(col("event_datetime"))  # 提取日期部分
        ) \
        .withColumn(
            "event_hour",
            hour(col("event_datetime")).cast("tinyint")  # 提取小时
        ) \
        .withColumn(
            "event_weekday",
            # dayofweek: 1=周日,2=周一...7=周六 → 减1变成 1=周一,0=周日
            ((dayofweek(col("event_datetime")) + 5) % 7).cast("tinyint")
        )

    # 预览转换结果
    print("  时间转换示例 (前5行):")
    df_dwd.select("timestamp", "event_datetime", "event_date",
                  "event_hour", "event_weekday").show(5, truncate=False)

    # ==========================================================================
    # 5. 关联维度表 - 获取价格
    # ==========================================================================
    print("\n[Step 4] 关联商品价格表...")
    # df_price 只有 235K 行，远小于主表，用 broadcast 做 Map-Side Join
    # 【broadcast join 原理】
    #   小表数据广播到每个 Executor 的内存
    #   大表不需要 Shuffle，直接在 Map 端完成 JOIN
    #   避免了大表到小表的 Shuffle 开销
    df_dwd = df_dwd \
        .join(broadcast(df_price), on="itemid", how="left") \
        .drop(df_price.price)  # df_price.price 和原表 price 重复，删掉一个

    # ==========================================================================
    # 6. 关联维度表 - 获取品类ID
    # ==========================================================================
    print("\n[Step 5] 关联商品品类表...")
    # 品类表中一个商品可能有多条记录（历史变更），取 timestamp 最大的那条
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number, desc

    # 窗口函数: 按 itemid 分组，按 timestamp 降序排序，取每组第一条
    # 【窗口函数 row_number() 的用法】
    #   row_number() OVER (PARTITION BY itemid ORDER BY timestamp DESC)
    #   这是标准的"取每组最新一条"的写法
    window_spec = Window.partitionBy("itemid").orderBy(desc("timestamp"))
    df_cat_latest = df_category \
        .withColumn("rn", row_number().over(window_spec)) \
        .filter(col("rn") == 1) \
        .select(
            col("itemid"),
            col("value").cast("bigint").alias("category_id")
            # CSV中列名是value，内容是categoryid数字，重命名为category_id
        )
    
    print(f"  品类记录: {df_category.count():,} → 去重后: {df_cat_latest.count():,}")

    # 广播 JOIN 品类信息
    df_dwd = df_dwd.join(broadcast(df_cat_latest), on="itemid", how="left")

    # ==========================================================================
    # 7. 字段标准化 & 选择最终列
    # ==========================================================================
    print("\n[Step 6] 字段标准化...")
    
    # 重命名列 + 选择需要的列，得到标准化的 DWD 表
    df_dwd = df_dwd.select(
        col("visitorid").alias("user_id"),
        col("itemid").alias("item_id"),
        col("event").alias("event_type"),
        col("timestamp").alias("event_timestamp"),
        "event_datetime",
        "event_date",
        "event_hour",
        "event_weekday",
        "price",
        "category_id",
        col("transactionid").alias("transaction_id"),
    )

    # 处理 NULL: transaction_id 在非购买行为时正常为NULL，不需要填充
    # 但 price 不应该为 NULL（理论上所有商品都有价格）
    null_price = df_dwd.filter(col("price").isNull()).count()
    if null_price > 0:
        print(f"  警告: {null_price} 行 price 为 NULL，用中位数填充")
        median_price = df_dwd.selectExpr("percentile_approx(price, 0.5)").first()[0]
        df_dwd = df_dwd.na.fill({"price": median_price})

    # ==========================================================================
    # 8. 写入 HDFS Parquet (按日期分区)
    # ==========================================================================
    print("\n[Step 7] 写入 HDFS Parquet (按日期分区)...")
    # partitionBy("event_date"): 按日期分目录存储
    # 目录结构: /dwd/user_behavior/event_date=2015-06-01/part-00000.parquet
    # 后续按日期查询时，Spark 可以跳过不相关的分区（Partition Pruning）
    df_dwd.write \
        .mode("overwrite") \
        .partitionBy("event_date") \
        .parquet(f"{hdfs_dwd}/user_behavior")
    print(f"  已保存: {hdfs_dwd}/user_behavior (按event_date分区)")
    # 【跳过MySQL】DWD 275万行太大，仅存HDFS Parquet
    print(f"  [跳过MySQL] dwd_user_behavior (275万行, 仅存HDFS Parquet)")

    # ==========================================================================
    # 10. 数据质量验证
    # ==========================================================================
    print("\n[Step 9] 数据质量验证:")
    
    # 各事件类型分布
    event_dist = df_dwd.groupBy("event_type").count().collect()
    for row in event_dist:
        print(f"  {row['event_type']:15s}: {row['count']:>10,}")
    
    # 时间范围
    min_date = df_dwd.selectExpr("min(event_date)").first()[0]
    max_date = df_dwd.selectExpr("max(event_date)").first()[0]
    print(f"  时间范围: {min_date} ~ {max_date}")

    print("\n" + "=" * 60)
    print("DWD 层处理完成！")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()

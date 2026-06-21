"""
================================================================================
Spark DWS 层 - 数据汇总层
================================================================================
【功能】从 HDFS DWD 读取明细 → 按主题聚合 → 写入 MySQL DWS 表

【数仓分层知识 - DWS层做什么】
  DWS (Data Warehouse Service) 汇总层:
  - 对 DWD 明细按主题维度聚合（按天/按小时/按商品/按品类/按用户）
  - 预计算常用统计指标，减轻 ADS 和应用层压力
  - 是"轻度汇总"，保留足够维度，不直接面向报表

【本脚本用到的 Spark 算子（重点学习！）】
  ========== 核心算子 ==========
  .groupBy("col").agg(...)   → 分组聚合，最常用的操作
    等价于 SQL: SELECT col, SUM(...), COUNT(...) FROM t GROUP BY col
  
  .agg() 内部的聚合函数:
    countDistinct("col")     → COUNT(DISTINCT col)  去重计数
    sum("col")               → SUM                   求和
    avg("col")               → AVG                   平均值
    count("col") / count("*") → COUNT                计数
    when(...).otherwise(...) → CASE WHEN 条件判断
    
  ========== 高级算子 ==========
  .withColumn("新列", expr)  → 计算衍生指标（如转化率、客单价）
  .na.fill(value, subset)    → NULL 填充（如分母为0时）
  .orderBy / .sort()         → 排序
  .limit(n)                  → 限制行数
  
  .join(broadcast(smallDf))  → 小表广播Join
  窗口函数 row_number()      → 排名

【聚合粒度设计】
  粒度 = 表中一行代表什么
  
  表名                      粒度           行数估算
  dws_daily_metrics        一天             139
  dws_hourly_behavior      一小时           24
  dws_item_stats           一个商品         235K
  dws_category_stats       一个品类         1K
  dws_user_tier_summary    一个行为层级     7
================================================================================
"""

import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, countDistinct, sum, avg, when, lit, round as spark_round,
    broadcast, row_number, desc, count, dayofweek, max as spark_max
)
from pyspark.sql.window import Window


def parse_args():
    parser = argparse.ArgumentParser(description="DWS层汇总计算")
    parser.add_argument("--hdfs-namenode", default="hdfs://node1.itcast.cn:8020")
    parser.add_argument("--mysql-host", default="192.168.88.161")
    parser.add_argument("--mysql-port", default="3306")
    parser.add_argument("--mysql-user", default="root")
    parser.add_argument("--mysql-password", default="123456")
    parser.add_argument("--mysql-database", default="ecommerce_dw")
    return parser.parse_args()


def main():
    args = parse_args()
    hdfs_dwd = f"{args.hdfs_namenode}/user/data_analyse/dwd"
    hdfs_dws = f"{args.hdfs_namenode}/user/data_analyse/dws"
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

    spark = SparkSession.builder \
        .appName("EcommerceDW_DWS") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("DWS 层 - 汇总计算")
    print("=" * 60)

    # ==========================================================================
    # 1. 读取 DWD 明细数据
    # ==========================================================================
    print("\n[Load] 读取 DWD 用户行为明细...")
    df = spark.read.parquet(f"{hdfs_dwd}/user_behavior")
    # 只缓存到内存，因为后续会多次使用
    df.cache()
    print(f"  DWD 明细行数: {df.count():,}")
    
    # 先读品类树（后面品类汇总要用）
    df_tree = spark.read.parquet(
        f"{args.hdfs_namenode}/user/data_analyse/ods/category_tree"
    )

    # ==========================================================================
    # 2. 每日指标汇总 (dws_daily_metrics)
    # ==========================================================================
    # 粒度: 一天一行
    # 【groupBy + agg 是最核心的聚合模式】
    #   1) groupBy 指定分组键（类比 SQL GROUP BY）
    #   2) agg() 内写聚合函数（类比 SQL SELECT 聚合列）
    #   3) 聚合结果是一个新的 DataFrame
    print("\n[1/5] 计算每日指标 (dws_daily_metrics)...")
    
    daily = df.groupBy("event_date") \
        .agg(
            # 独立访客 UV = COUNT(DISTINCT user_id)
            countDistinct("user_id").alias("uv"),
            
            # 浏览量 PV = 统计 event_type='view' 的行数
            # when(条件,1) 满足条件的行记 1，sum 汇总
            sum(when(col("event_type") == "view", 1)).alias("pv"),
            
            # 加购次数
            sum(when(col("event_type") == "addtocart", 1)).alias("addtocart_cnt"),
            
            # 购买次数
            sum(when(col("event_type") == "transaction", 1)).alias("transaction_cnt"),
            
            # GMV = 所有购买行为的价格总和
            # when(条件, price) 只有购买行才取价格
            sum(when(col("event_type") == "transaction", col("price"))) \
                .alias("gmv"),
        ) \
        .withColumnRenamed("event_date", "dt") \
        .withColumn("weekday", 
                     ((dayofweek(col("dt")) + 5) % 7).cast("tinyint"))

    # 计算衍生指标
    # AOV = GMV / 交易数（当天无交易时避免除零）
    # when(condition, value).otherwise(null) 是标准做法
    daily = daily \
        .withColumn("aov",
            when(col("transaction_cnt") > 0,
                 spark_round(col("gmv") / col("transaction_cnt"), 2)
            ).otherwise(None)
        ) \
        .withColumn("view_to_cart",
            when(col("pv") > 0,
                 spark_round(col("addtocart_cnt") / col("pv"), 4)
            ).otherwise(None)
        ) \
        .withColumn("cart_to_buy",
            when(col("addtocart_cnt") > 0,
                 spark_round(col("transaction_cnt") / col("addtocart_cnt"), 4)
            ).otherwise(None)
        ) \
        .withColumn("view_to_buy",
            when(col("pv") > 0,
                 spark_round(col("transaction_cnt") / col("pv"), 4)
            ).otherwise(None)
        )

    # 填充 NULL，避免 MySQL NOT NULL 约束报错 及 Power BI 解析失败
    daily = daily.na.fill(0, subset=["gmv", "uv", "pv", "addtocart_cnt", "transaction_cnt",
                                      "aov", "view_to_cart", "cart_to_buy", "view_to_buy"])

    # 写入 HDFS
    daily.write.mode("overwrite").parquet(f"{hdfs_dws}/daily_metrics")
    # 写入 MySQL
    daily.write.jdbc(url=jdbc_url, table="dws_daily_metrics",
                     mode="overwrite", properties=jdbc_props)
    print(f"  -> dws_daily_metrics: {daily.count()} 行")

    # ==========================================================================
    # 3. 时段行为分布 (dws_hourly_behavior)
    # ==========================================================================
    # 粒度: 一小时一行 (24行)
    # 分析用户在不同时段的行为习惯
    print("\n[2/5] 计算时段分布 (dws_hourly_behavior)...")
    
    hourly = df.groupBy("event_hour") \
        .agg(
            sum(when(col("event_type") == "view", 1)).alias("view_cnt"),
            sum(when(col("event_type") == "addtocart", 1)).alias("addtocart_cnt"),
            sum(when(col("event_type") == "transaction", 1)).alias("transaction_cnt"),
        ) \
        .withColumnRenamed("event_hour", "hour") \
        .orderBy("hour")

    hourly.write.mode("overwrite").parquet(f"{hdfs_dws}/hourly_behavior")
    hourly.write.jdbc(url=jdbc_url, table="dws_hourly_behavior",
                      mode="overwrite", properties=jdbc_props)
    print(f"  -> dws_hourly_behavior: {hourly.count()} 行")

    # ==========================================================================
    # 4. 商品统计 (dws_item_stats)
    # ==========================================================================
    # 粒度: 一个商品一行 (~235K行)
    print("\n[3/5] 计算商品统计 (dws_item_stats)...")
    
    item_stats = df.groupBy("item_id") \
        .agg(
            sum(when(col("event_type") == "view", 1)).alias("view_cnt"),
            sum(when(col("event_type") == "addtocart", 1)).alias("addtocart_cnt"),
            sum(when(col("event_type") == "transaction", 1)).alias("sale_cnt"),
            sum(when(col("event_type") == "transaction", col("price"))) \
                .alias("revenue"),
            # 每个商品价格固定，取第一个非NULL即可
            # first(col, ignorenulls=True) 取第一个非NULL值
            # 等价于: max(price) / min(price) 因为同一商品价格相同
            avg("price").alias("price"),
            # 品类ID，同样取第一个
            # first("category_id", ignorenulls=True) 在旧版 Spark 中语法不同
            # 这里用 max 替代（同一商品品类ID相同）
            spark_max("category_id").alias("category_id"),
        ) \
        .withColumn("view_to_cart",
            when(col("view_cnt") > 0,
                 spark_round(col("addtocart_cnt") / col("view_cnt"), 4)
            ).otherwise(None)
        ) \
        .withColumn("view_to_buy",
            when(col("view_cnt") > 0,
                 spark_round(col("sale_cnt") / col("view_cnt"), 4)
            ).otherwise(None)
        )

    # 填充可能的 NULL
    item_stats = item_stats.na.fill({"revenue": 0, "price": 0, "category_id": 0})

    item_stats.write.mode("overwrite").parquet(f"{hdfs_dws}/item_stats")
    print(f"  -> dws_item_stats: {item_stats.count():,} 行")
    print(f"     [跳过MySQL: 23.5万行, 仅存HDFS Parquet]")

    # ==========================================================================
    # 5. 品类统计 (dws_category_stats)
    # ==========================================================================
    # 粒度: 一个品类一行 (~1K行)
    print("\n[4/5] 计算品类统计 (dws_category_stats)...")
    
    # 先在商品粒度上聚合，然后 JOIN 品类树获取 parent_id
    cat_stats = item_stats \
        .filter(col("category_id").isNotNull() & (col("category_id") != 0)) \
        .groupBy("category_id") \
        .agg(
            count("item_id").alias("item_cnt"),
            sum("view_cnt").alias("total_views"),
            sum("sale_cnt").alias("total_sales"),
            sum("revenue").alias("total_revenue"),
        ) \
        .withColumn("aov",
            when(col("total_sales") > 0,
                 spark_round(col("total_revenue") / col("total_sales"), 2)
            ).otherwise(None)
        ) \
        .withColumn("view_to_buy",
            when(col("total_views") > 0,
                 spark_round(col("total_sales") / col("total_views"), 4)
            ).otherwise(None)
        )

    # LEFT JOIN 品类树获取父品类ID
    cat_stats = cat_stats \
        .join(broadcast(df_tree.select("categoryid", "parentid")),
              cat_stats.category_id == df_tree.categoryid,
              how="left") \
        .select(
            cat_stats.category_id,
            df_tree.parentid.alias("parent_id"),
            "item_cnt", "total_views", "total_sales", "total_revenue",
            "aov", "view_to_buy"
        )

    # 填充 NULL 为 0，满足 MySQL NOT NULL 约束
    cat_stats = cat_stats.na.fill(0, subset=["total_sales", "total_views", "total_revenue", "item_cnt"])

    cat_stats.write.mode("overwrite").parquet(f"{hdfs_dws}/category_stats")
    cat_stats.write.jdbc(url=jdbc_url, table="dws_category_stats",
                         mode="overwrite", properties=jdbc_props)
    print(f"  -> dws_category_stats: {cat_stats.count()} 行")

    # ==========================================================================
    # 6. 用户行为分层 (dws_user_tier_summary)
    # ==========================================================================
    # 粒度: 一个行为层级一行 (7行)
    # 分析用户活跃度与购买意愿的关系
    print("\n[5/5] 计算用户行为分层 (dws_user_tier_summary)...")
    
    # Step 1: 先按用户统计
    user_agg = df.groupBy("user_id").agg(
        count("event_type").alias("total_events"),
        sum(when(col("event_type") == "view", 1)).alias("view_cnt"),
        sum(when(col("event_type") == "addtocart", 1)).alias("cart_cnt"),
        sum(when(col("event_type") == "transaction", 1)).alias("buy_cnt"),
    )

    # Step 2: 按行为次数分桶 (bucketing)
    # 【分桶逻辑】
    #   when + otherwise 链式 = SQL CASE WHEN
    #   结果是一个字符串列，如 "1次"、"3-5次"
    user_tier = user_agg.withColumn(
        "tier_name",
        when(col("total_events") == 1, "1次")
        .when(col("total_events") == 2, "2次")
        .when((col("total_events") >= 3) & (col("total_events") <= 5), "3-5次")
        .when((col("total_events") >= 6) & (col("total_events") <= 10), "6-10次")
        .when((col("total_events") >= 11) & (col("total_events") <= 20), "11-20次")
        .when((col("total_events") >= 21) & (col("total_events") <= 50), "21-50次")
        .otherwise("50次以上")
    )

    # Step 3: 按分层汇总
    tier_summary = user_tier.groupBy("tier_name").agg(
        count("user_id").alias("user_cnt"),
        sum("buy_cnt").alias("total_buy_cnt"),
    ).withColumn(
        "avg_buy_per_user",
        when(col("user_cnt") > 0,
             spark_round(col("total_buy_cnt") / col("user_cnt"), 2)
        ).otherwise(0)
    )

    # 定义排序（不是按字母，是按逻辑顺序）
    tier_order = [
        "1次", "2次", "3-5次", "6-10次", "11-20次", "21-50次", "50次以上"
    ]
    
    # 添加排序字段
    tier_summary = tier_summary.withColumn(
        "sort_order",
        when(col("tier_name") == "1次", 1)
        .when(col("tier_name") == "2次", 2)
        .when(col("tier_name") == "3-5次", 3)
        .when(col("tier_name") == "6-10次", 4)
        .when(col("tier_name") == "11-20次", 5)
        .when(col("tier_name") == "21-50次", 6)
        .otherwise(7)
    ).orderBy("sort_order").drop("sort_order")

    # 手动添加 tier_min/tier_max
    tier_summary = tier_summary.withColumn("tier_min", lit(0)) \
        .withColumn("tier_max", lit(0))
    # MySQL dws_user_tier_summary 表包含了 tier_min/tier_max 列
    # 这里用 lit(0) 占位（该表主要是分层汇总，不存每层的具体范围）

    tier_summary.write.jdbc(url=jdbc_url, table="dws_user_tier_summary",
                            mode="overwrite", properties=jdbc_props)
    print(f"  -> dws_user_tier_summary: {tier_summary.count()} 行")
    
    # 打印分层结果
    tier_summary.show(10, truncate=False)

    # 清理缓存
    df.unpersist()

    print("\n" + "=" * 60)
    print("DWS 层汇总完成！")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()

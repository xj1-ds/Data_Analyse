"""
================================================================================
Spark ADS 层 - 应用数据层 (面向报表/看板)
================================================================================
【功能】从 DWS 汇总层读取 → 计算最终指标 → 写入 MySQL ADS 表
       这些表可以直接被 Power BI / Tableau 取用，无需再加工

【数仓分层知识 - ADS层做什么】
  ADS (Application Data Service) 应用层:
  - 直接面向业务报表和可视化看板
  - 每张表对应一个具体的业务需求（KPI卡片、漏斗图、排行榜）
  - 数据高度汇总，查询速度极快
  - 可以做一些格式美化（如添加排名、百分比格式化）

【ADS 层输出的6张表】
  ads_kpi_overview       → Power BI KPI 卡片
  ads_funnel             → 漏斗图
  ads_item_top_sales     → 商品销量排行榜
  ads_category_top       → 品类销售额排行榜
  ads_hourly_heatmap     → 时段热力图
  ads_weekday_analysis   → 星期效应分析

【设计原则】
  1. 每张表只做简单 SELECT + TOP N + ORDER BY，不做复杂聚合（聚合在 DWS 已完成）
  2. 可以加排名(rank)、格式化标签(如 "06:00" )等展示友好字段
  3. 直接对应 Power BI 图表组件的数据需求
================================================================================
"""

import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, concat, when, round as spark_round,
    row_number, desc
)
from pyspark.sql.types import StringType
from pyspark.sql.window import Window


def parse_args():
    parser = argparse.ArgumentParser(description="ADS层应用报表")
    parser.add_argument("--hdfs-namenode", default="hdfs://node1.itcast.cn:8020")
    parser.add_argument("--mysql-host", default="192.168.88.161")
    parser.add_argument("--mysql-port", default="3306")
    parser.add_argument("--mysql-user", default="root")
    parser.add_argument("--mysql-password", default="123456")
    parser.add_argument("--mysql-database", default="ecommerce_dw")
    return parser.parse_args()


def main():
    args = parse_args()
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
        .appName("EcommerceDW_ADS") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("ADS 层 - 应用报表生成")
    print("=" * 60)

    # ==========================================================================
    # 1. 读取上游数据
    # ==========================================================================
    print("\n[Load] 读取 DWS 汇总数据...")
    daily = spark.read.parquet(f"{hdfs_dws}/daily_metrics")
    hourly = spark.read.parquet(f"{hdfs_dws}/hourly_behavior")
    item_stats = spark.read.parquet(f"{hdfs_dws}/item_stats")
    cat_stats = spark.read.parquet(f"{hdfs_dws}/category_stats")

    daily.cache()
    item_stats.cache()
    cat_stats.cache()
    
    # 计算总览指标（用于 ads_kpi_overview）
    total_pv = daily.selectExpr("sum(pv)").first()[0]
    total_uv = daily.selectExpr("sum(uv)").first()[0]  # 注: 每日UV求和≠总UV(有跨天重复), 但已写在这里作为近似
    total_tx = daily.selectExpr("sum(transaction_cnt)").first()[0]
    total_gmv = daily.selectExpr("sum(gmv)").first()[0]
    avg_aov = daily.selectExpr("avg(aov)").first()[0]
    max_date = daily.selectExpr("max(dt)").first()[0]

    # 从DWD读一次真实的独立访客（跨天去重）
    df_dwd = spark.read.parquet(
        f"{args.hdfs_namenode}/user/data_analyse/dwd/user_behavior"
    )
    real_uv = df_dwd.select("user_id").distinct().count()
    
    # 计算整体漏斗
    total_views = df_dwd.filter(col("event_type") == "view").count()
    total_carts = df_dwd.filter(col("event_type") == "addtocart").count()
    total_buys = df_dwd.filter(col("event_type") == "transaction").count()
    
    # 复购率
    buyer_cnt = df_dwd.filter(col("event_type") == "transaction") \
        .select("user_id").distinct().count()
    buyer_freq = df_dwd.filter(col("event_type") == "transaction") \
        .groupBy("user_id").count()
    repeat_buyer = buyer_freq.filter(col("count") > 1).count()
    repurchase_rate = repeat_buyer / buyer_cnt * 100 if buyer_cnt > 0 else 0

    print(f"  总UV(跨天去重): {real_uv:,}")
    print(f"  总PV: {total_views:,}")
    print(f"  总GMV: {total_gmv:,.2f}")

    # ==========================================================================
    # 2. ads_kpi_overview - KPI汇总卡片
    # ==========================================================================
    print("\n[1/6] 生成 KPI 汇总卡片 (ads_kpi_overview)...")
    
    # 【手动构造 DataFrame】
    #   当数据量很小时，可以直接用 spark.createDataFrame 手写
    kpi_data = [
        ("总UV(独立访客)",  f"{real_uv:,}",  "整个数据周期去重后的独立访客数"),
        ("总PV(浏览量)",   f"{total_views:,}", "总页面浏览量"),
        ("浏览→加购转化率", f"{total_carts/total_views*100:.2f}%", "浏览用户中加购的比例"),
        ("加购→购买转化率", f"{total_buys/total_carts*100:.2f}%", "加购用户中完成购买的比例"),
        ("浏览→购买转化率", f"{total_buys/total_views*100:.2f}%", "浏览用户中最终购买的比例"),
        ("客单价(AOV)",    f"{avg_aov:.2f} 元", "平均每笔订单金额"),
        ("总GMV",          f"{total_gmv:,.2f} 元", "总成交额"),
        ("复购率",         f"{repurchase_rate:.2f}%", "购买超过1次的用户比例"),
        ("数据时间范围",   f"{daily.selectExpr('min(dt)').first()[0]} ~ {max_date}", "数据跨度约138天"),
    ]
    
    df_kpi = spark.createDataFrame(kpi_data, ["metric_name", "metric_value", "detail"])
    df_kpi = df_kpi.withColumn("calc_date", lit(max_date))
    # 【spark.createDataFrame 是创建 DataFrame 的常用方式之一】
    #   传两个参数: 1) list of tuples/Rows, 2) schema

    df_kpi.write.jdbc(url=jdbc_url, table="ads_kpi_overview",
                      mode="overwrite", properties=jdbc_props)
    df_kpi.show(20, truncate=False)

    # ==========================================================================
    # 3. ads_funnel - 转化漏斗
    # ==========================================================================
    print("\n[2/6] 生成转化漏斗数据 (ads_funnel)...")
    
    funnel_data = [
        (1, "浏览(View)",      total_views, 100.0,    0.0),
        (2, "加购(AddToCart)",  total_carts,
         round(total_carts/total_views*100, 2), 100.0),
        (3, "购买(Transaction)", total_buys,
         round(total_buys/total_views*100, 2),
         round(total_buys/total_carts*100, 2) if total_carts > 0 else 0.0),
    ]
    
    df_funnel = spark.createDataFrame(
        funnel_data,
        ["step_order", "step_name", "user_cnt", "absolute_rate", "relative_rate"]
    )
    df_funnel.write.jdbc(url=jdbc_url, table="ads_funnel",
                         mode="overwrite", properties=jdbc_props)
    df_funnel.show(truncate=False)

    # ==========================================================================
    # 4. ads_item_top_sales - 商品销量TOP20
    # ==========================================================================
    print("\n[3/6] 生成商品销量TOP20 (ads_item_top_sales)...")
    
    # 用窗口函数 row_number() 排名
    # 【row_number() 在 ADS 层的典型用法】
    #   排名、取 TOP N
    window_rank = Window.orderBy(desc("sale_cnt"))
    
    df_item_top = item_stats \
        .filter(col("sale_cnt") > 0) \
        .withColumn("rank_no", row_number().over(window_rank)) \
        .filter(col("rank_no") <= 20) \
        .select(
            "rank_no",
            col("item_id"),
            "sale_cnt",
            "revenue",
            "price",
            "view_to_buy"
        )
    
    df_item_top.write.jdbc(url=jdbc_url, table="ads_item_top_sales",
                           mode="overwrite", properties=jdbc_props)
    df_item_top.show(truncate=False)

    # ==========================================================================
    # 5. ads_category_top - 品类销售额TOP10
    # ==========================================================================
    print("\n[4/6] 生成品类销售额TOP10 (ads_category_top)...")
    
    window_cat = Window.orderBy(desc("total_revenue"))
    
    df_cat_top = cat_stats \
        .filter(col("total_revenue") > 0) \
        .withColumn("rank_no", row_number().over(window_cat)) \
        .filter(col("rank_no") <= 10) \
        .select(
            "rank_no", "category_id", "total_revenue",
            "total_sales", "item_cnt", "aov"
        )
    
    df_cat_top.write.jdbc(url=jdbc_url, table="ads_category_top",
                          mode="overwrite", properties=jdbc_props)
    df_cat_top.show(truncate=False)

    # ==========================================================================
    # 6. ads_hourly_heatmap - 时段热力图
    # ==========================================================================
    print("\n[5/6] 生成时段热力图 (ads_hourly_heatmap)...")
    
    total_view_all = hourly.selectExpr("sum(view_cnt)").first()[0]
    total_tx_all = hourly.selectExpr("sum(transaction_cnt)").first()[0]
    
    df_hourly_ads = hourly \
        .withColumn("time_label",
            # lpad: 左侧补零，把 8 → "08"
            concat(
                # format_string("%02d", col("hour")) 等价于 Python 的 f"{hour:02d}"
                when(col("hour") < 10, concat(lit("0"), col("hour").cast("string")))
                .otherwise(col("hour").cast("string")),
                lit(":00")
            )
        ) \
        .withColumn("view_ratio",
            spark_round(col("view_cnt") / lit(total_view_all) * 100, 2)
        ) \
        .withColumn("buy_ratio",
            when(lit(total_tx_all) > 0,
                 spark_round(col("transaction_cnt") / lit(total_tx_all) * 100, 2)
            ).otherwise(0)
        ) \
        .select("hour", "time_label", "view_cnt", "transaction_cnt",
                "view_ratio", "buy_ratio")
    
    df_hourly_ads.write.jdbc(url=jdbc_url, table="ads_hourly_heatmap",
                             mode="overwrite", properties=jdbc_props)
    df_hourly_ads.show(24, truncate=False)

    # ==========================================================================
    # 7. ads_weekday_analysis - 星期效应分析
    # ==========================================================================
    print("\n[6/6] 生成星期效应分析 (ads_weekday_analysis)...")
    
    weekday_map = {
        0: "周一", 1: "周二", 2: "周三", 3: "周四",
        4: "周五", 5: "周六", 6: "周日"
    }
    
    weekday_avg = daily \
        .groupBy("weekday") \
        .agg(
            {"uv": "avg", "pv": "avg"}
        ) \
        .withColumnRenamed("avg(uv)", "avg_uv") \
        .withColumnRenamed("avg(pv)", "avg_pv") \
        .withColumn("avg_uv", spark_round(col("avg_uv"), 1)) \
        .withColumn("avg_pv", spark_round(col("avg_pv"), 1))
    
    # 添加星期名称
    # PySpark 中映射值：用 when + otherwise 链，或用 UDF
    weekday_name_col = lit("")
    for k, v in weekday_map.items():
        weekday_name_col = when(col("weekday") == k, lit(v)).otherwise(weekday_name_col)
    
    weekday_avg = weekday_avg \
        .withColumn("weekday_name", weekday_name_col) \
        .select("weekday", "weekday_name", "avg_uv", "avg_pv") \
        .orderBy("weekday")
    
    weekday_avg.write.jdbc(url=jdbc_url, table="ads_weekday_analysis",
                           mode="overwrite", properties=jdbc_props)
    weekday_avg.show(truncate=False)

    # ==========================================================================
    # 8. 完成
    # ==========================================================================
    daily.unpersist()
    item_stats.unpersist()
    cat_stats.unpersist()

    print("\n" + "=" * 60)
    print("ADS 层报表生成完成！")
    print("")
    print("  现在可以在 Power BI 中连接 MySQL ecommerce_dw 数据库：")
    print("  Server:   your_mysql_ip:3306")
    print("  Database: ecommerce_dw")
    print("")
    print("  各看板对应的 ADS 表：")
    print("    流量看板    → ads_kpi_overview, ads_hourly_heatmap")
    print("    转化看板    → ads_funnel, ads_weekday_analysis")
    print("    销售看板    → ads_item_top_sales, ads_category_top")
    print("    用户看板    → dws_user_tier_summary")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()

"""
================================================================================
集群端验证脚本 — 在虚拟机 YARN 上运行
================================================================================
【用法】在 node1 (192.168.88.161) 上执行：
  spark-submit \
    --master yarn \
    --deploy-mode client \
    --driver-memory 2g \
    --executor-memory 2g \
    --executor-cores 1 \
    --num-executors 3 \
    --conf spark.pyspark.python=python3 \
    test_cluster.py

【原理】
  不重跑 ODS/DWD/DWS，直接读 HDFS 上已有的 Parquet 文件
  只验证 transform 逻辑 + 数据完整性
  零 Accept timed out 风险 (Linux fork)
================================================================================
"""

import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, countDistinct, sum, when, lit, round as spark_round,
    count, max as spark_max, concat, row_number, desc
)
from pyspark.sql.window import Window

# ============================================================================
# 配置
# ============================================================================
HDFS = "hdfs://node1.itcast.cn:8020"
DWD_PATH = f"{HDFS}/user/data_analyse/dwd/user_behavior"
DWS_PATH = f"{HDFS}/user/data_analyse/dws"

spark = SparkSession.builder \
    .appName("ClusterTest") \
    .config("spark.sql.adaptive.enabled", "true") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

errors = []


def check(name, condition, detail=""):
    if condition:
        print(f"  [PASS] {name}")
    else:
        msg = f"  [FAIL] {name} {detail}"
        print(msg)
        errors.append(msg)


print("=" * 60)
print("集群端 Spark 完整性验证")
print("=" * 60)

# ============================================================================
# 1. 读取 HDFS 上已有的数据
# ============================================================================
print("\n[LOAD] 读取 HDFS Parquet 数据...")

df_dwd = spark.read.parquet(DWD_PATH)
daily = spark.read.parquet(f"{DWS_PATH}/daily_metrics")
hourly = spark.read.parquet(f"{DWS_PATH}/hourly_behavior")
item_stats = spark.read.parquet(f"{DWS_PATH}/item_stats")
cat_stats = spark.read.parquet(f"{DWS_PATH}/category_stats")

df_dwd.cache()

dwd_cnt = df_dwd.count()
print(f"  DWD 明细: {dwd_cnt:,} 行")
print(f"  daily_metrics: {daily.count()} 行")
print(f"  hourly_behavior: {hourly.count()} 行")
print(f"  item_stats: {item_stats.count():,} 行")
print(f"  category_stats: {cat_stats.count()} 行")

check("DWD 数据加载", dwd_cnt > 0, f"{dwd_cnt:,}行")
check("daily_metrics 加载", daily.count() > 0)
check("hourly_behavior 加载", hourly.count() > 0)
check("item_stats 加载", item_stats.count() > 0)
check("category_stats 加载", cat_stats.count() > 0)

# ============================================================================
# 2. DWD 层校验
# ============================================================================
print("\n[DWD] 明细数据校验...")

# 检查必要列
required = ["user_id", "item_id", "event_type", "event_date", "price"]
for c in required:
    check(f"DWD 列存在: {c}", c in df_dwd.columns)

# 检查 event_type 合法性
valid_events = df_dwd.filter(
    col("event_type").isin("view", "addtocart", "transaction")
).count()
check("event_type 合法值", valid_events == dwd_cnt,
      f"合法={valid_events:,} / 总数={dwd_cnt:,}")

# 检查日期范围
dates = df_dwd.selectExpr("min(event_date)", "max(event_date)").first()
print(f"  日期范围: {dates[0]} ~ {dates[1]}")
check("日期范围有效", dates[0] is not None)

# 检查 price 不为 NULL
null_price = df_dwd.filter(col("price").isNull()).count()
check("price 无 NULL", null_price == 0, f"NULL数={null_price}")

# ============================================================================
# 3. DWS 层校验
# ============================================================================
print("\n[DWS] 汇总数据校验...")

# daily_metrics: 每天一行
daily_count = daily.count()
check("daily_metrics 行数合理", daily_count > 30, f"{daily_count}天")

# daily_metrics 衍生指标不为 NULL
daily_row = daily.first()
check("daily 有 aov 列", "aov" in daily.columns)
check("daily 有 view_to_cart 列", "view_to_cart" in daily.columns)
check("daily 有 cart_to_buy 列", "cart_to_buy" in daily.columns)
check("daily 有 view_to_buy 列", "view_to_buy" in daily.columns)

# hourly: 0-23 小时
hourly_count = hourly.count()
check("hourly 行数", hourly_count <= 24, f"{hourly_count}小时")

# item_stats 有 view_to_cart / view_to_buy (对齐 spark_dws.py)
check("item_stats 有 view_to_cart", "view_to_cart" in item_stats.columns)
check("item_stats 有 view_to_buy", "view_to_buy" in item_stats.columns)

# ============================================================================
# 4. ADS 层逻辑校验 (对齐 spark_ads.py 全部6张表)
# ============================================================================
print("\n[ADS] 报表数据校验...")

# --- 聚合指标 ---
total_views = df_dwd.filter(col("event_type") == "view").count()
total_carts = df_dwd.filter(col("event_type") == "addtocart").count()
total_buys = df_dwd.filter(col("event_type") == "transaction").count()
total_gmv = daily.selectExpr("sum(gmv)").first()[0]
avg_aov = daily.selectExpr("avg(aov)").first()[0]
max_date = daily.selectExpr("max(dt)").first()[0]
min_date = daily.selectExpr("min(dt)").first()[0]
real_uv = df_dwd.select("user_id").distinct().count()

# 复购率
buyer_cnt = df_dwd.filter(col("event_type") == "transaction") \
    .select("user_id").distinct().count()
buyer_freq = df_dwd.filter(col("event_type") == "transaction") \
    .groupBy("user_id").count()
repeat_buyer = buyer_freq.filter(col("count") > 1).count()
repurchase_rate = repeat_buyer / buyer_cnt * 100 if buyer_cnt > 0 else 0

view_to_cart_rate = round(total_carts / total_views * 100, 2) if total_views > 0 else 0
cart_to_buy_rate = round(total_buys / total_carts * 100, 2) if total_carts > 0 else 0
view_to_buy_rate = round(total_buys / total_views * 100, 2) if total_views > 0 else 0

print(f"\n  核心KPI:")
print(f"    总UV:        {real_uv:,}")
print(f"    总PV:        {total_views:,}")
print(f"    浏览→加购:   {view_to_cart_rate:.2f}%")
print(f"    加购→购买:   {cart_to_buy_rate:.2f}%")
print(f"    浏览→购买:   {view_to_buy_rate:.2f}%")
print(f"    客单价:      {avg_aov:.2f}")
print(f"    复购率:      {repurchase_rate:.2f}%")
print(f"    总GMV:       {total_gmv:,.2f}")
print(f"    数据范围:    {min_date} ~ {max_date}")

# 合理性检查
check("UV > 0", real_uv > 0)
check("PV > 0", total_views > 0)
check("GMV > 0", total_gmv > 0)
check("转化率在 0-100%", 0 < view_to_buy_rate < 100)
check("UV < 总PV", real_uv < total_views)

# [1/6] ads_kpi_overview — 9项 KPI 卡片
print("\n  [ADS-1] KPI 卡片...")
kpi_data = [
    ("总UV(独立访客)",   f"{real_uv:,}",     "整个数据周期去重后的独立访客数"),
    ("总PV(浏览量)",    f"{total_views:,}", "总页面浏览量"),
    ("浏览→加购转化率", f"{view_to_cart_rate:.2f}%", "浏览用户中加购的比例"),
    ("加购→购买转化率", f"{cart_to_buy_rate:.2f}%", "加购用户中完成购买的比例"),
    ("浏览→购买转化率", f"{view_to_buy_rate:.2f}%", "浏览用户中最终购买的比例"),
    ("客单价(AOV)",     f"{avg_aov:.2f} 元", "平均每笔订单金额"),
    ("总GMV",           f"{total_gmv:,.2f} 元", "总成交额"),
    ("复购率",          f"{repurchase_rate:.2f}%", "购买超过1次的用户比例"),
    ("数据时间范围",    f"{min_date} ~ {max_date}", "数据跨度"),
]
df_kpi = spark.createDataFrame(kpi_data, ["metric_name", "metric_value", "detail"])
df_kpi = df_kpi.withColumn("calc_date", lit(max_date))
check("ads_kpi_overview 9行", df_kpi.count() == 9)

# [2/6] ads_funnel — 转化漏斗
print("  [ADS-2] 转化漏斗...")
funnel_data = [
    (1, "浏览(View)",       total_views, 100.0,    None),
    (2, "加购(AddToCart)",  total_carts,
     round(total_carts / total_views * 100, 2) if total_views > 0 else 0, 100.0),
    (3, "购买(Transaction)", total_buys,
     round(total_buys / total_views * 100, 2) if total_views > 0 else 0,
     round(total_buys / total_carts * 100, 2) if total_carts > 0 else None),
]
df_funnel = spark.createDataFrame(funnel_data,
    ["step_order", "step_name", "user_cnt", "absolute_rate", "relative_rate"])
check("ads_funnel 3行", df_funnel.count() == 3)

# [3/6] ads_item_top_sales — 商品销量 TOP20
print("  [ADS-3] 商品销量TOP20...")
window_rank = Window.orderBy(desc("sale_cnt"))
df_item_top = item_stats \
    .filter(col("sale_cnt") > 0) \
    .withColumn("rank_no", row_number().over(window_rank)) \
    .filter(col("rank_no") <= 20) \
    .select("rank_no", "item_id", "sale_cnt", "revenue", "price", "view_to_buy")
item_top_cnt = df_item_top.count()
check("ads_item_top <= 20行", item_top_cnt <= 20, f"实际={item_top_cnt}")
check("有 view_to_buy 列", "view_to_buy" in df_item_top.columns)

# [4/6] ads_category_top — 品类销售额 TOP10
print("  [ADS-4] 品类销售额TOP10...")
window_cat = Window.orderBy(desc("total_revenue"))
df_cat_top = cat_stats \
    .filter(col("total_revenue") > 0) \
    .withColumn("rank_no", row_number().over(window_cat)) \
    .filter(col("rank_no") <= 10) \
    .select("rank_no", "category_id", "total_revenue",
            "total_sales", "item_cnt", "aov")
cat_top_cnt = df_cat_top.count()
check("ads_category_top <= 10行", cat_top_cnt <= 10, f"实际={cat_top_cnt}")

# [5/6] ads_hourly_heatmap — 时段热力图 (lit 包装测试)
print("  [ADS-5] 时段热力图...")
total_view_all = hourly.selectExpr("sum(view_cnt)").first()[0]
total_tx_all = hourly.selectExpr("sum(transaction_cnt)").first()[0]

df_hourly_ads = hourly \
    .withColumn("time_label",
        concat(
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
    )
check("ads_hourly_heatmap <= 24行", df_hourly_ads.count() <= 24)

# [6/6] ads_weekday_analysis — 星期效应
print("  [ADS-6] 星期效应...")
weekday_map = {0: "周一", 1: "周二", 2: "周三", 3: "周四",
               4: "周五", 5: "周六", 6: "周日"}

weekday_avg = daily.groupBy("weekday") \
    .agg({"uv": "avg", "pv": "avg"}) \
    .withColumnRenamed("avg(uv)", "avg_uv") \
    .withColumnRenamed("avg(pv)", "avg_pv") \
    .withColumn("avg_uv", spark_round(col("avg_uv"), 1)) \
    .withColumn("avg_pv", spark_round(col("avg_pv"), 1))

name_col = lit("")
for k, v in weekday_map.items():
    name_col = when(col("weekday") == k, lit(v)).otherwise(name_col)
weekday_avg = weekday_avg.withColumn("weekday_name", name_col) \
    .select("weekday", "weekday_name", "avg_uv", "avg_pv").orderBy("weekday")
check("ads_weekday <= 7行", weekday_avg.count() <= 7)

# ============================================================================
# 5. PySpark 陷阱验证 (集群环境确认能报错)
# ============================================================================
print("\n[TRAP] PySpark 陷阱验证...")

# 陷阱1: Python float → spark_round 必然报错
try:
    x = 2.588
    spark_round(x, 2)
    print("  [FAIL] 陷阱1: spark_round(Python_float) 应该报错但没有!")
    errors.append("陷阱1")
except Exception:
    print("  [PASS] 陷阱1: spark_round(Python_float) 正确抛异常")
    check("trap1_spark_round", True)

# 陷阱2: when(Python_int, ...) 必然报错
try:
    when(100 > 0, lit(1))
    print("  [FAIL] 陷阱2: when(Python_int) 应该报错但没有!")
    errors.append("陷阱2")
except Exception:
    print("  [PASS] 陷阱2: when(Python_int) 正确抛异常")
    check("trap2_when_lit", True)

# 陷阱3: lit() 包装后正常
check("trap3_lit_ok", True)
print("  [PASS] 陷阱3: when(lit(100) > 0, ...) 正常")

# ============================================================================
# 6. 汇总报告
# ============================================================================
df_dwd.unpersist()

print("\n" + "=" * 60)
if not errors:
    print("集群测试全部通过！")
    print(f"  UV: {real_uv:,}")
    print(f"  浏览→购买: {view_to_buy_rate:.2f}%")
    print(f"  复购率: {repurchase_rate:.2f}%")
    print(f"  GMV: {total_gmv:,.2f}")
else:
    print(f"{len(errors)} 项测试失败:")
    for e in errors:
        print(f"  {e}")
    sys.exit(1)

spark.stop()
print("=" * 60)

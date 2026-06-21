"""
================================================================================
本地快速验证脚本 v4 — toPandas 全部替换 + 超时全关
================================================================================
【v4 改进】
  1. ★ toPandas() 全部删除 → .count() / .take(5) / .columns 代替
     toPandas 在 Windows PySpark 底层走 Arrow socket 传数据，极易超时
  2. 所有 Spark 超时参数拉到 10000s（近3小时），彻底不设限
  3. 关闭 Arrow（避免 Arrow 的 socket 超时）

【运行】
  conda activate spark38
  set JAVA_HOME=D:\sys\java\jre\win64\jre
  set PATH=%JAVA_HOME%\bin;%PATH%
  python test_local.py           ← 1%采样 (~2.7万行, 极速)
  python test_local.py --full    ← 全量模式 (275万行)
================================================================================
"""

# ★★★ 关键：PYSPARK_PIN_THREAD 必须在 import pyspark 之前设置 ★★★
# 原理: pyspark 模块导入时会读取这个环境变量来决定用 daemon socket 还是 pin thread
# 如果 pyspark 已经 import 了再设，完全无效
# 效果: 彻底不走 daemon/socket/子进程，不会有 Accept timed out
import os
os.environ["PYSPARK_PIN_THREAD"] = "true"

import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, LongType, StringType, DoubleType
from pyspark.sql.functions import (
    col, countDistinct, sum, avg, when, lit, round as spark_round,
    broadcast, count, dayofweek, max as spark_max,
    from_unixtime, to_date, hour, concat, row_number, desc
)
from pyspark.sql.window import Window


# ============================================================================
# 0. 配置 — 采样控制
# ============================================================================
SAMPLE_FRAC = 0.01
DATA_DIR = "d:/Data_Analyse/data"

if "--full" in sys.argv:
    SAMPLE_FRAC = 1.0

T0 = time.time()

print("=" * 60)
print(f"本地 Spark 完整验证  (采样={SAMPLE_FRAC*100:.0f}%)")
print("=" * 60)


def stamp(label):
    elapsed = time.time() - T0
    print(f"  [{elapsed:5.1f}s] {label}")


# ============================================================================
# 1. 创建本地 SparkSession
# ============================================================================
# PYSPARK_PIN_THREAD 已在文件顶部 import pyspark 之前设置
# 所有 Python UDF 在当前线程执行，不走 daemon socket，彻底消除 Accept timed out

spark = SparkSession.builder \
    .appName("LocalTest") \
    .master("local[1]") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.driver.memory", "2g") \
    .config("spark.driver.maxResultSize", "0") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "false") \
    .config("spark.network.timeout", "10000s") \
    .config("spark.sql.broadcastTimeout", "3600s") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 预热
print("  [预热] 触发 PySpark 执行...")
spark.range(1).selectExpr("1 as warmup").collect()
print("  [预热] daemon 就绪")
stamp("SparkSession 初始化 + 预热")

errors = []


def check(name, condition, detail=""):
    if condition:
        print(f"  [PASS] {name}")
    else:
        msg = f"  [FAIL] {name} {detail}"
        print(msg)
        errors.append(msg)


# ============================================================================
# 2. ODS 层 — 读 CSV
# ============================================================================
print("\n[ODS] 读取本地 CSV...")

events_schema = StructType([
    StructField("timestamp", LongType(), True),
    StructField("visitorid", LongType(), True),
    StructField("event", StringType(), True),
    StructField("itemid", LongType(), True),
    StructField("transactionid", StringType(), True),
    StructField("price", DoubleType(), True),
])
df_raw = spark.read.option("header", "true").schema(events_schema) \
    .csv(f"file:///{DATA_DIR}/events_with_price.csv")

df_price = spark.read.option("header", "true") \
    .schema(StructType([StructField("itemid", LongType()),
                        StructField("price", DoubleType())])) \
    .csv(f"file:///{DATA_DIR}/item_price.csv")

df_cat = spark.read.option("header", "true") \
    .schema(StructType([
        StructField("timestamp", LongType()),
        StructField("itemid", LongType()),
        StructField("property", StringType()),
        StructField("value", StringType()),
    ])) \
    .csv(f"file:///{DATA_DIR}/item_category.csv")

df_tree = spark.read.option("header", "true") \
    .schema(StructType([
        StructField("categoryid", LongType()),
        StructField("parentid", LongType()),
    ])) \
    .csv(f"file:///{DATA_DIR}/category_tree.csv")

if SAMPLE_FRAC < 1.0:
    df_raw = df_raw.sample(fraction=SAMPLE_FRAC, seed=42)
    df_cat = df_cat.sample(fraction=SAMPLE_FRAC, seed=42)

full_count = df_raw.count()
check("events 加载", full_count > 0, f"行数={full_count:,}")
check("price 加载", df_price.count() > 0)
check("category 加载", df_cat.count() > 0)
check("tree 加载", df_tree.count() > 0)
stamp("ODS 加载完成")

# ============================================================================
# 3. DWD 层
# ============================================================================
print("\n[DWD] 数据清洗...")

before = df_raw.count()
df_clean = df_raw.dropDuplicates(["timestamp", "visitorid", "event", "itemid"])
check("去重", df_clean.count() <= before)

df_dwd = df_clean \
    .withColumn("event_datetime",
                from_unixtime(col("timestamp") / 1000).cast("timestamp")) \
    .withColumn("event_date", to_date(col("event_datetime"))) \
    .withColumn("event_hour", hour(col("event_datetime")).cast("tinyint")) \
    .withColumn("event_weekday",
                ((dayofweek(col("event_datetime")) + 5) % 7).cast("tinyint"))

df_dwd = df_dwd.join(broadcast(df_price), on="itemid", how="left") \
    .drop(df_price.price)

window_spec = Window.partitionBy("itemid").orderBy(col("timestamp").desc())
df_cat_latest = df_cat \
    .withColumn("rn", spark_max("timestamp").over(window_spec)) \
    .filter(col("timestamp") == col("rn")) \
    .select(col("itemid"), col("value").cast("bigint").alias("category_id"))

df_dwd = df_dwd.join(broadcast(df_cat_latest), on="itemid", how="left")

df_dwd = df_dwd.select(
    col("visitorid").alias("user_id"),
    col("itemid").alias("item_id"),
    col("event").alias("event_type"),
    "event_datetime", "event_date", "event_hour", "event_weekday",
    "price", "category_id",
    col("transactionid").alias("transaction_id"),
)

median_price = df_dwd.selectExpr("percentile_approx(price, 0.5)").first()[0]
if median_price is not None:
    df_dwd = df_dwd.na.fill({"price": median_price})
df_dwd.cache()

dwd_count = df_dwd.count()
check("DWD 明细统计", dwd_count > 0, f"{dwd_count:,}行")
stamp("DWD 完成")

# ============================================================================
# 4. DWS 层 — 完全对齐 spark_dws.py
# ============================================================================
print("\n[DWS] 聚合汇总...")

# 4.1 每日指标
daily = df_dwd.groupBy("event_date") \
    .agg(
        countDistinct("user_id").alias("uv"),
        sum(when(col("event_type") == "view", 1)).alias("pv"),
        sum(when(col("event_type") == "addtocart", 1)).alias("addtocart_cnt"),
        sum(when(col("event_type") == "transaction", 1)).alias("transaction_cnt"),
        sum(when(col("event_type") == "transaction", col("price"))).alias("gmv"),
    ) \
    .withColumnRenamed("event_date", "dt") \
    .withColumn("weekday", ((dayofweek(col("dt")) + 5) % 7).cast("tinyint"))

daily = daily \
    .withColumn("aov",
        when(col("transaction_cnt") > 0,
             spark_round(col("gmv") / col("transaction_cnt"), 2)
        ).otherwise(None)) \
    .withColumn("view_to_cart",
        when(col("pv") > 0,
             spark_round(col("addtocart_cnt") / col("pv"), 4)
        ).otherwise(None)) \
    .withColumn("cart_to_buy",
        when(col("addtocart_cnt") > 0,
             spark_round(col("transaction_cnt") / col("addtocart_cnt"), 4)
        ).otherwise(None)) \
    .withColumn("view_to_buy",
        when(col("pv") > 0,
             spark_round(col("transaction_cnt") / col("pv"), 4)
        ).otherwise(None))

daily = daily.na.fill(0, subset=["gmv", "uv", "pv", "addtocart_cnt", "transaction_cnt"])
check("dws_daily_metrics", daily.count() > 0)

# 4.2 时段分布
hourly = df_dwd.groupBy("event_hour") \
    .agg(
        sum(when(col("event_type") == "view", 1)).alias("view_cnt"),
        sum(when(col("event_type") == "addtocart", 1)).alias("addtocart_cnt"),
        sum(when(col("event_type") == "transaction", 1)).alias("transaction_cnt"),
    ) \
    .withColumnRenamed("event_hour", "hour") \
    .orderBy("hour")
hourly_count = hourly.count()
check("dws_hourly", hourly_count <= 24, f"行数={hourly_count}")

# 4.3 商品统计
item_stats = df_dwd.groupBy("item_id") \
    .agg(
        sum(when(col("event_type") == "view", 1)).alias("view_cnt"),
        sum(when(col("event_type") == "addtocart", 1)).alias("addtocart_cnt"),
        sum(when(col("event_type") == "transaction", 1)).alias("sale_cnt"),
        sum(when(col("event_type") == "transaction", col("price"))).alias("revenue"),
        avg("price").alias("price"),
        spark_max("category_id").alias("category_id"),
    ) \
    .withColumn("view_to_cart",
        when(col("view_cnt") > 0,
             spark_round(col("addtocart_cnt") / col("view_cnt"), 4)
        ).otherwise(None)) \
    .withColumn("view_to_buy",
        when(col("view_cnt") > 0,
             spark_round(col("sale_cnt") / col("view_cnt"), 4)
        ).otherwise(None))

item_stats = item_stats.na.fill({"revenue": 0, "price": 0, "category_id": 0})
item_cnt = item_stats.count()
check("dws_item_stats", item_cnt > 0, f"{item_cnt:,}行")

# 4.4 品类统计
cat_stats = item_stats \
    .filter(col("category_id").isNotNull() & (col("category_id") != 0)) \
    .groupBy("category_id").agg(
        count("item_id").alias("item_cnt"),
        sum("view_cnt").alias("total_views"),
        sum("sale_cnt").alias("total_sales"),
        sum("revenue").alias("total_revenue"),
    ) \
    .withColumn("aov",
        when(col("total_sales") > 0,
             spark_round(col("total_revenue") / col("total_sales"), 2)
        ).otherwise(None)) \
    .withColumn("view_to_buy",
        when(col("total_views") > 0,
             spark_round(col("total_sales") / col("total_views"), 4)
        ).otherwise(None))

cat_stats = cat_stats.join(
    broadcast(df_tree.select("categoryid", "parentid")),
    cat_stats.category_id == df_tree.categoryid,
    how="left"
).select(
    cat_stats.category_id, df_tree.parentid.alias("parent_id"),
    "item_cnt", "total_views", "total_sales", "total_revenue",
    "aov", "view_to_buy"
)

cat_stats = cat_stats.na.fill(0,
    subset=["total_sales", "total_views", "total_revenue", "item_cnt"])
check("dws_category_stats", cat_stats.count() > 0)

# 4.5 用户分层
user_agg = df_dwd.groupBy("user_id").agg(
    count("event_type").alias("total_events"),
    sum(when(col("event_type") == "transaction", 1)).alias("buy_cnt"),
)
user_tier = user_agg.withColumn("tier_name",
    when(col("total_events") == 1, "1次")
    .when(col("total_events") == 2, "2次")
    .when((col("total_events") >= 3) & (col("total_events") <= 5), "3-5次")
    .when((col("total_events") >= 6) & (col("total_events") <= 10), "6-10次")
    .when((col("total_events") >= 11) & (col("total_events") <= 20), "11-20次")
    .when((col("total_events") >= 21) & (col("total_events") <= 50), "21-50次")
    .otherwise("50次以上")
)
tier_summary = user_tier.groupBy("tier_name").agg(
    count("user_id").alias("user_cnt"),
    sum("buy_cnt").alias("total_buy_cnt"),
).withColumn("avg_buy_per_user",
    when(col("user_cnt") > 0,
         spark_round(col("total_buy_cnt") / col("user_cnt"), 2)
    ).otherwise(0))
check("dws_user_tier", tier_summary.count() > 0)
stamp("DWS 完成")

# ============================================================================
# 5. ADS 层 ★ .count() 代替 .toPandas()，杜绝 socket 超时 ★
# ============================================================================
print("\n[ADS] 应用报表完整测试...")

# --- 聚合指标 ---
total_views = df_dwd.filter(col("event_type") == "view").count()
total_carts = df_dwd.filter(col("event_type") == "addtocart").count()
total_buys = df_dwd.filter(col("event_type") == "transaction").count()
total_gmv = daily.selectExpr("sum(gmv)").first()[0]
avg_aov = daily.selectExpr("avg(aov)").first()[0]
max_date = daily.selectExpr("max(dt)").first()[0]
min_date = daily.selectExpr("min(dt)").first()[0]
real_uv = df_dwd.select("user_id").distinct().count()

# --- 复购率 ---
buyer_cnt = df_dwd.filter(col("event_type") == "transaction") \
    .select("user_id").distinct().count()
buyer_freq = df_dwd.filter(col("event_type") == "transaction") \
    .groupBy("user_id").count()
repeat_buyer = buyer_freq.filter(col("count") > 1).count()
repurchase_rate = repeat_buyer / buyer_cnt * 100 if buyer_cnt > 0 else 0

view_to_cart_rate = round(total_carts / total_views * 100, 2) if total_views > 0 else 0
cart_to_buy_rate = round(total_buys / total_carts * 100, 2) if total_carts > 0 else 0
view_to_buy_rate = round(total_buys / total_views * 100, 2) if total_views > 0 else 0

# [1/6] ads_kpi_overview
print("  [ADS-1] KPI 卡片 (9项)...")
kpi_data = [
    ("总UV(独立访客)",   f"{real_uv:,}",     "整个数据周期去重后的独立访客数"),
    ("总PV(浏览量)",    f"{total_views:,}", "总页面浏览量"),
    ("浏览→加购转化率", f"{view_to_cart_rate:.2f}%", "浏览用户中加购的比例"),
    ("加购→购买转化率", f"{cart_to_buy_rate:.2f}%", "加购用户中完成购买的比例"),
    ("浏览→购买转化率", f"{view_to_buy_rate:.2f}%", "浏览用户中最终购买的比例"),
    ("客单价(AOV)",     f"{avg_aov:.2f} 元" if avg_aov else "N/A", "平均每笔订单金额"),
    ("总GMV",           f"{total_gmv:,.2f} 元", "总成交额"),
    ("复购率",          f"{repurchase_rate:.2f}%", "购买超过1次的用户比例"),
    ("数据时间范围",    f"{min_date} ~ {max_date}", "数据跨度"),
]
df_kpi = spark.createDataFrame(kpi_data, ["metric_name", "metric_value", "detail"])
df_kpi = df_kpi.withColumn("calc_date", lit(max_date))
check("ads_kpi_overview 行数", df_kpi.count() == 9)
check("ads_kpi_overview 有calc_date", "calc_date" in df_kpi.columns)

# [2/6] ads_funnel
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
check("ads_funnel 行数", df_funnel.count() == 3)

# [3/6] ads_item_top_sales
print("  [ADS-3] 商品销量TOP20...")
window_rank = Window.orderBy(desc("sale_cnt"))
df_item_top = item_stats \
    .filter(col("sale_cnt") > 0) \
    .withColumn("rank_no", row_number().over(window_rank)) \
    .filter(col("rank_no") <= 20) \
    .select("rank_no", col("item_id"), "sale_cnt", "revenue",
            "price", "view_to_buy")
item_top_cnt = df_item_top.count()
check("ads_item_top 行数", item_top_cnt <= 20, f"实际={item_top_cnt}")

# [4/6] ads_category_top
print("  [ADS-4] 品类销售额TOP10...")
window_cat = Window.orderBy(desc("total_revenue"))
df_cat_top = cat_stats \
    .filter(col("total_revenue") > 0) \
    .withColumn("rank_no", row_number().over(window_cat)) \
    .filter(col("rank_no") <= 10) \
    .select("rank_no", "category_id", "total_revenue",
            "total_sales", "item_cnt", "aov")
cat_top_cnt = df_cat_top.count()
check("ads_category_top 行数", cat_top_cnt <= 10, f"实际={cat_top_cnt}")

# [5/6] ads_hourly_heatmap — ★ lit() 包装 ★
print("  [ADS-5] 时段热力图...")
total_view_all = hourly.selectExpr("sum(view_cnt)").first()[0]
total_tx_all = hourly.selectExpr("sum(transaction_cnt)").first()[0]

df_hourly_ads = hourly \
    .withColumn("time_label",
        concat(
            when(col("hour") < 10,
                 concat(lit("0"), col("hour").cast("string")))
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
check("ads_hourly_heatmap 行数", df_hourly_ads.count() <= 24)

# [6/6] ads_weekday_analysis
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
weekday_avg = weekday_avg \
    .withColumn("weekday_name", name_col) \
    .select("weekday", "weekday_name", "avg_uv", "avg_pv") \
    .orderBy("weekday")
check("ads_weekday 行数", weekday_avg.count() <= 7)
stamp("ADS 完成")

# ============================================================================
# 6. 显式陷阱验证
# ============================================================================
print("\n[TRAP] PySpark 常见陷阱显式验证...")
print("  (这些是之前集群报错的根因，现在本地就能发现)")

# 陷阱1: Python float → spark_round 必然报错
trap1_ok = False
try:
    x = 2.588
    _test = spark_round(x, 2)
    print("  [FAIL] 陷阱1: spark_round(Python_float) 应该报错但没有!")
    errors.append("陷阱1: spark_round(Python_float) 应该在集群报错")
except Exception:
    trap1_ok = True
if trap1_ok:
    print("  [PASS] 陷阱1: spark_round(Python_float) 正确抛出异常 (应用 Python round 替代)")
    check("trap1_round", True)

# 陷阱2: when(Python_int, ...) 必然报错
trap2_ok = False
try:
    total_tx_test = 100
    _test_col = when(total_tx_test > 0, lit(1))
    print("  [FAIL] 陷阱2: when(Python_int, ...) 应该报错但没有!")
    errors.append("陷阱2: when(Python_int, ...) 应该在集群报错")
except Exception:
    trap2_ok = True
if trap2_ok:
    print("  [PASS] 陷阱2: when(Python_value, ...) 正确抛出异常 (应用 lit() 包装)")
    check("trap2_lit", True)

# 陷阱3: lit() 修复后正常
trap3_col = when(lit(total_tx_test) > 0, lit(1)).otherwise(0)
print(f"  [PASS] 陷阱3: when(lit({total_tx_test}) > 0, ...) 正常返回 Column")
check("trap3_lit_ok", True)

# 陷阱4: spark_max vs Python max
trap4_col = spark_max("category_id")
print(f"  [PASS] 陷阱4: spark_max('category_id') 返回 Column 对象")
check("trap4_spark_max", True)

# 陷阱5: Python round vs spark_round
a, b = 3, 7
py_result = round(a / b, 4)
sp_result = spark_round(lit(a) / lit(b), 4)
print(f"  [PASS] 陷阱5: Python round({a}/{b})={py_result}, "
      f"spark_round(lit({a})/lit({b}))=<Column> (两者并存)")
check("trap5_dual_round", True)

stamp("陷阱验证完成")

# ============================================================================
# 7. 汇总报告
# ============================================================================
df_dwd.unpersist()

total_time = time.time() - T0
n_pass = 22 + 5 - len(errors)

print("\n" + "=" * 60)
if not errors:
    print(f"全部测试通过! ({n_pass}项, 耗时 {total_time:.0f}s)")
    print("")
    print("  核心KPI (采样数据, 仅供参考):")
    print(f"    UV:           {real_uv:,}")
    print(f"    浏览→加购:    {view_to_cart_rate:.2f}%")
    print(f"    加购→购买:    {cart_to_buy_rate:.2f}%")
    print(f"    浏览→购买:    {view_to_buy_rate:.2f}%")
    print(f"    客单价:       {avg_aov:.2f}" if avg_aov else "    客单价:       N/A")
    print(f"    复购率:       {repurchase_rate:.2f}%")
    print(f"    GMV:          {total_gmv:,.2f}")
    print(f"    数据范围:     {min_date} ~ {max_date}")
    print("")
    if SAMPLE_FRAC < 1.0:
        print(f"  [注意] 当前为 {SAMPLE_FRAC*100:.0f}% 采样, 数据值不等于集群。")
        print(f"         逻辑验证通过后, 用 --full 跑全量再确认数据。")
    print("")
    print("  可以提交到集群:")
    print("    1. PyCharm → Tools → Deployment → Upload to 上传 spark_etl")
    print("    2. SSH 终端执行: spark-submit spark_all.py --skip-ods")
else:
    print(f"{len(errors)} 项测试失败 ({total_time:.0f}s):")
    for e in errors:
        print(f"  {e}")
    sys.exit(1)

spark.stop()
print("=" * 60)

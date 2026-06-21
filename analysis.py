"""
================================================================================
RetailRocket 电商用户行为数据分析 - 完整分析脚本
================================================================================
数据源: events_with_price.csv (由 generate_price.py 生成)
用途:   数据清洗 → 指标计算 → 多维分析 → 输出Excel（给Power BI做看板）

【这个脚本教你在实习中怎么做一份完整的电商数据分析】
每个步骤都标注了"实习技巧"，解释为什么这么做、面试怎么讲、工作中怎么用。

运行方式:
    python analysis.py

输出文件:
    data/output/ 目录下多个 Excel 文件，可直接导入 Power BI 做仪表盘
================================================================================
"""

import pandas as pd
import numpy as np
import os
from datetime import datetime, timedelta

# ==============================================================================
# 0. 全局配置
# ==============================================================================
DATA_DIR = "d:/Data_Analyse/data"
OUTPUT_DIR = os.path.join(DATA_DIR, "output")
os.makedirs(OUTPUT_DIR, exist_ok=True)  # exist_ok=True 目录存在不报错

print("=" * 70)
print("电商用户行为数据分析")
print("=" * 70)

# ==============================================================================
# 第一部分：数据清洗 (Data Cleaning)
# ==============================================================================
# 【面试会问】"你做数据清洗一般做哪些事情？"
# 标准答案结构:
#   1. 去重 — 保证数据唯一性
#   2. 缺失值 — 分析缺失原因，选择填充或删除策略
#   3. 类型转换 — 确保字段类型正确（时间→datetime，ID→str）
#   4. 异常值 — 识别并处理不合理的数据
#   5. 派生字段 — 从原始字段计算新字段（如从时间戳拆出日期、小时）
# ==============================================================================
print("\n" + "=" * 70)
print("第一部分：数据清洗")
print("=" * 70)

# ---- 1.1 读取数据 ----
print("\n1.1 读取数据...")
df = pd.read_csv(
    os.path.join(DATA_DIR, "events_with_price.csv"),
    dtype={"transactionid": str}  # 订单ID保持字符串
)
print(f"  原始行数: {len(df):,}")
print(f"  列名: {list(df.columns)}")

# ---- 1.2 查看基本信息 ----
# 【实习技巧】拿到一张表，先跑这四剑客：
#   df.info()     → 每列数据类型、非空数量、内存占用
#   df.describe() → 数值列的统计量（mean/std/min/max/四分位）
#   df.head()     → 前几行，感受数据长什么样
#   df.isnull().sum() → 每列缺失值数量
print("\n1.2 基本信息:")
print(f"  内存占用: {df.memory_usage(deep=True).sum() / 1024**2:.1f} MB")
print(f"  数据类型:")
for col in df.columns:
    print(f"    {col}: {df[col].dtype}")

# ---- 1.3 去重 ----
# 【实习技巧】去重是最基础的操作，但面试官会追问：
#  "你怎么判断一条记录是重复的？" — 看业务含义
#  这里用 timestamp+visitorid+event+itemid 组合，同一用户同一秒对同一商品
#  的同一行为不应该出现两次
print("\n1.3 去重...")
before = len(df)

# duplicated() 返回 bool Series，True 表示该行与前面某行完全重复
# subset 指定按哪些列判断重复
# keep='first' 保留第一次出现，删除后面的
dup_mask = df.duplicated(subset=["timestamp", "visitorid", "event", "itemid"])
dup_count = dup_mask.sum()
df = df[~dup_mask]  # ~ 表示取反，保留非重复行

print(f"  重复行数: {dup_count:,}")
print(f"  去重后行数: {len(df):,}")

# ---- 1.4 缺失值处理 ----
print("\n1.4 缺失值处理...")
# transactionid 列：只有 event='transaction' 时才有值，其他行为是 NaN，这是正常的
null_stats = df.isnull().sum()
for col in df.columns:
    cnt = null_stats[col]
    if cnt > 0:
        pct = cnt / len(df) * 100
        print(f"  {col}: {cnt:,} 缺失 ({pct:.2f}%)")
print("  → transactionid 的缺失是正常的（只有购买行为才有订单ID），不需要处理")

# ---- 1.5 时间格式转换 ----
print("\n1.5 时间戳转换...")
# 原始 timestamp 是 Unix 毫秒时间戳，需要转换为可读的 datetime
# 单位换算: 1秒 = 1000毫秒，所以 unit='ms'

# pd.to_datetime(..., unit='ms') 把毫秒时间戳转成 datetime
df["event_time"] = pd.to_datetime(df["timestamp"], unit="ms")
# 【面试常见问题】"timestamp 是秒还是毫秒？怎么判断？"
# 秒级时间戳 ≈ 10位数字（如 1433221332 → 2015年）
# 毫秒级时间戳 ≈ 13位数字（如 1433221332117）
# 我们的是13位，所以 unit='ms'

# 拆出日期维度（给后续分析用）
df["date"] = df["event_time"].dt.date           # 日期，如 2015-06-02
df["hour"] = df["event_time"].dt.hour           # 小时(0-23)，用于时段分析
df["weekday"] = df["event_time"].dt.dayofweek   # 星期几(0=周一, 6=周日)
# dt 访问器是 pandas 的强大功能，专门用于 datetime 列
# dt.year, dt.month, dt.day, dt.hour, dt.weekday 等都是常用属性

print(f"  时间范围: {df['event_time'].min()} ~ {df['event_time'].max()}")
delta = df['event_time'].max() - df['event_time'].min()
print(f"  数据跨度: {delta.days} 天")

# ---- 1.6 价格异常值检查 ----
print("\n1.6 价格分布检查...")
print(f"  价格: min={df['price'].min():.2f}, "
      f"25%={df['price'].quantile(0.25):.2f}, "
      f"中位={df['price'].median():.2f}, "
      f"75%={df['price'].quantile(0.75):.2f}, "
      f"max={df['price'].max():.2f}")
# quantile 是分位数，quantile(0.25) = 25分位 = Q1
# 等同于 SQL 中的 PERCENTILE_CONT(0.25)

# 用 IQR 方法检测异常值（仅供参考，不删除，因为高价商品可能是合理的）
Q1 = df["price"].quantile(0.25)
Q3 = df["price"].quantile(0.75)
IQR = Q3 - Q1
upper_bound = Q3 + 3 * IQR  # 用3倍IQR（宽松标准）
outliers = df[df["price"] > upper_bound]
print(f"  潜在高价异常 (>Q3+3*IQR={upper_bound:.2f}): {len(outliers):,} 行，保留不删")

print("\n数据清洗完成！")

# ==============================================================================
# 第二部分：核心指标计算
# ==============================================================================
# 【面试会问】"你分析的电商核心指标有哪些？"
# 电商通用指标体系（按AARRR漏斗可以分）：
#   Acquisition(获客):   UV、PV、新老访客比
#   Activation(激活):    加购率、收藏率
#   Revenue(变现):       转化率、客单价AOV、GMV、ARPU
#   Retention(留存):     复购率、用户粘性
# 我们按这个结构来逐个计算。
# ==============================================================================
print("\n" + "=" * 70)
print("第二部分：核心指标计算")
print("=" * 70)

# ---- 2.1 整体概览指标 ----
print("\n2.1 整体概览")
total_events = len(df)
total_views = (df["event"] == "view").sum()          # 总浏览量 PV
total_addtocart = (df["event"] == "addtocart").sum()  # 总加购量
total_transactions = (df["event"] == "transaction").sum()  # 总交易数
unique_visitors = df["visitorid"].nunique()            # 独立访客 UV
unique_items = df["itemid"].nunique()                  # 涉及商品数

# nunique() = number of unique = SQL 中的 COUNT(DISTINCT col)
# 【面试常考】为什么 PV>UV？PV 是页面浏览总次数，UV 是不重复用户数

print(f"  总行为事件:     {total_events:>12,}")
print(f"  总浏览量(PV):   {total_views:>12,}")
print(f"  总加购量:       {total_addtocart:>12,}")
print(f"  总交易量:       {total_transactions:>12,}")
print(f"  独立访客(UV):   {unique_visitors:>12,}")
print(f"  涉及商品数:     {unique_items:>12,}")
print(f"  PV/UV (人均浏览): {total_views/unique_visitors:.1f} 次/人")

# ---- 2.2 漏斗转化率 ----
print("\n2.2 漏斗转化率分析")
# 【这是面试中最常被问的分析】
# 电商经典三级漏斗：浏览 → 加购 → 购买
# 绝对转化率：以第一步(浏览)为100%
# 相对转化率：以上一步为100%

conversion_rate = {
    "浏览→加购(绝对)": f"{total_addtocart / total_views * 100:.2f}%",
    "加购→购买(绝对)": f"{total_transactions / total_views * 100:.2f}%",
    "浏览→购买(绝对)": f"{total_transactions / total_views * 100:.2f}%",
    "加购→购买(相对)": f"{total_transactions / total_addtocart * 100:.2f}%"
}

print("  漏斗层级        | 数量         | 绝对转化率 | 相对转化率")
print("  " + "-" * 60)
print(f"  ① 浏览(view)    | {total_views:>12,} | 100.00%    | -")
print(f"  ② 加购(addtocart)| {total_addtocart:>12,} | {total_addtocart/total_views*100:>7.2f}%    | 100.00%")
print(f"  ③ 购买(transaction)| {total_transactions:>10,} | {total_transactions/total_views*100:>7.2f}%    | {total_transactions/total_addtocart*100:>7.2f}%")

# 【面试时可以这样说】
# "整体浏览→加购转化率约2.6%，加购→购买转化率约32%，浏览→购买约0.84%。
#  这说明大部分用户只是浏览，但有加购意愿的用户约1/3会完成购买。
#  优化重点应该在提升浏览→加购转化率上。"

# ---- 2.3 每日指标 (DAU, 日PV, 日转化率, 日客单价) ----
print("\n2.3 每日指标计算...")
# groupby + agg 是数据分析的核心操作
# 相当于 SQL 的 GROUP BY + 聚合函数

daily = df.groupby("date").agg(
    UV=("visitorid", "nunique"),                     # 日独立访客
    PV=("event", lambda x: (x == "view").sum()),      # 日浏览量
    加购量=("event", lambda x: (x == "addtocart").sum()),
    购买量=("event", lambda x: (x == "transaction").sum()),
    交易总额=("price", lambda x: x[df.loc[x.index, "event"] == "transaction"].sum()),
).reset_index()

# 计算衍生指标
daily["加购率"] = daily["加购量"] / daily["PV"]
daily["购买转化率"] = daily["购买量"] / daily["PV"]
daily["客单价(AOV)"] = daily["交易总额"] / daily["购买量"].replace(0, np.nan)
# replace(0, np.nan): 避免除以0产生 inf

# 添加星期列（帮助分析周末效应）
daily["星期"] = pd.to_datetime(daily["date"]).dt.dayofweek  # 0=周一
daily["星期名"] = pd.to_datetime(daily["date"]).dt.day_name()

print(f"  计算了 {len(daily)} 天的每日指标")
print(f"  日均UV: {daily['UV'].mean():.0f}, 日均PV: {daily['PV'].mean():.0f}")
print(f"  日均购买量: {daily['购买量'].mean():.0f}")
print(f"  日均客单价: {daily['客单价(AOV)'].mean():.2f}")

# ---- 2.4 时段分布分析 ----
print("\n2.4 时段分布分析（按小时聚合）")
# 分析一天中各个小时的用户活跃规律
# 对运营很重要：什么时段推优惠券？什么时段做直播？

hourly = df.groupby("hour").agg(
    浏览=("event", lambda x: (x == "view").sum()),
    加购=("event", lambda x: (x == "addtocart").sum()),
    购买=("event", lambda x: (x == "transaction").sum()),
).reset_index()

# 找出高峰时段
peak_hour_view = hourly.loc[hourly["浏览"].idxmax()]
peak_hour_buy = hourly.loc[hourly["购买"].idxmax()]
print(f"  浏览高峰: 第 {int(peak_hour_view['hour'])} 点 ({int(peak_hour_view['浏览']):,} 次)")
print(f"  购买高峰: 第 {int(peak_hour_buy['hour'])} 点 ({int(peak_hour_buy['购买']):,} 次)")

# ---- 2.5 复购率 ----
print("\n2.5 复购率计算")
# 复购率 = 购买超过1次的用户数 / 购买过的总用户数

# 先筛选出所有购买行为
buyers = df[df["event"] == "transaction"]

# 按用户统计购买次数
buyer_freq = buyers.groupby("visitorid").size()
# groupby + size() = 统计每组有多少行
# 等同于 SQL: SELECT visitorid, COUNT(*) FROM events WHERE event='transaction' GROUP BY visitorid

repeat_buyers = (buyer_freq > 1).sum()  # 购买超过1次的用户
total_buyers = len(buyer_freq)          # 所有购买过的用户

print(f"  购买过的总用户数: {total_buyers:,}")
print(f"  重复购买用户数:   {repeat_buyers:,}")
print(f"  复购率:           {repeat_buyers/total_buyers*100:.2f}%")

# 购买频次分布
freq_dist = buyer_freq.value_counts().sort_index()
print(f"  购买频次分布 (购买N次的用户数):")
for n, cnt in freq_dist.head(10).items():
    print(f"    {n}次: {cnt:,} 人")

# ---- 2.6 客单价细分 ----
print("\n2.6 客单价细分")
# 客单价 AOV (Average Order Value) = 每个订单的平均金额
# transactionid 相同的行属于同一个订单

# 只有 transaction 事件有 transactionid，按订单聚合
order_prices = buyers.groupby("transactionid")["price"].agg(["sum", "count"])
order_prices.columns = ["订单金额", "商品数"]

print(f"  订单总数:    {len(order_prices):,}")
print(f"  AOV (均值):  {order_prices['订单金额'].mean():.2f}")
print(f"  AOV (中位数):{order_prices['订单金额'].median():.2f}")
print(f"  平均每单件数:{order_prices['商品数'].mean():.2f}")
print(f"  总GMV:       {order_prices['订单金额'].sum():,.2f}")

# ==============================================================================
# 第三部分：多维度分析
# ==============================================================================
print("\n" + "=" * 70)
print("第三部分：多维度分析")
print("=" * 70)

# ---- 3.1 商品销量 TOP 排行 ----
print("\n3.1 商品销量 TOP 20")
# 按商品统计各行为次数 + 总销售额

item_stats = df.groupby("itemid").agg(
    浏览量=("event", lambda x: (x == "view").sum()),
    加购量=("event", lambda x: (x == "addtocart").sum()),
    销量=("event", lambda x: (x == "transaction").sum()),
    销售额=("price", lambda x: x[df.loc[x.index, "event"] == "transaction"].sum()),
    单价=("price", "first"),  # 每商品价格固定，取第一个即可
).reset_index()

# 计算转化率
item_stats["浏览→加购率"] = item_stats["加购量"] / item_stats["浏览量"].replace(0, np.nan)
item_stats["浏览→购买率"] = item_stats["销量"] / item_stats["浏览量"].replace(0, np.nan)

# 按销量排序取TOP20
top20_sales = item_stats.nlargest(20, "销量")
print("  Top 5 热销商品:")
print(top20_sales[["itemid", "销量", "销售额", "单价", "浏览→购买率"]].head().to_string())

# ---- 3.2 商品浏览量 TOP 排行 ----
print("\n3.2 商品浏览量 TOP 20")
top20_views = item_stats.nlargest(20, "浏览量")
print("  Top 5 热门浏览商品:")
print(top20_views[["itemid", "浏览量", "销量", "浏览→购买率"]].head().to_string())

# ---- 3.3 关联 category_tree 做品类分析 ----
print("\n3.3 品类分析（关联 category_tree）")

# 读取类目树
# category_tree.csv 结构: categoryid, parentid
# 这是一个父子关系表，通过递归可以找到根类目
category_tree = pd.read_csv(os.path.join(DATA_DIR, "category_tree.csv"))
print(f"  类目关系数: {len(category_tree):,}")

# 读取商品属性，提取每个商品的 categoryid
# 需要从 item_properties 中找 property='categoryid' 的记录
print("  正在从 item_properties 中提取商品-类目关系...")

# 【优化技巧】原 item_properties 共 20M+ 行（~850MB），全部读取太慢
# 已预先用 grep 提取 categoryid 行到 item_category.csv（仅 78万行，~20MB）
# 在实习中遇到大文件也要学会"先过滤再读取"
item_category = pd.read_csv(os.path.join(DATA_DIR, "item_category.csv"))

# 一个商品可能有多条 categoryid 记录（历史变化），取最新的
item_category = item_category.sort_values("timestamp", ascending=False)
item_category = item_category.drop_duplicates(subset="itemid", keep="first")
item_category = item_category[["itemid", "value"]]
item_category.columns = ["itemid", "categoryid"]
item_category["categoryid"] = item_category["categoryid"].astype(int)

print(f"  有类目信息的商品数: {len(item_category):,}")

# 将品类信息关联到商品统计表
item_stats_w_cat = item_stats.merge(item_category, on="itemid", how="left")

# 按品类汇总销售数据
category_stats = item_stats_w_cat.groupby("categoryid").agg(
    商品数=("itemid", "nunique"),
    总浏览量=("浏览量", "sum"),
    总销量=("销量", "sum"),
    总销售额=("销售额", "sum"),
).reset_index()

category_stats["客单价"] = category_stats["总销售额"] / category_stats["总销量"].replace(0, np.nan)
category_stats["浏览→购买率"] = category_stats["总销量"] / category_stats["总浏览量"].replace(0, np.nan)

# 挂接父类目
category_stats = category_stats.merge(
    category_tree[["categoryid", "parentid"]],
    on="categoryid", how="left"
)

# Top 品类
top_cat = category_stats.nlargest(15, "总销售额")
print("\n  Top 10 品类（按销售额）:")
print(top_cat[["categoryid", "商品数", "总销售额", "总销量", "客单价"]].head(10).to_string())

# ---- 3.4 用户行为频次分层 ----
print("\n3.4 用户行为分层")
# 按用户总行为次数分层，观察不同活跃度用户的购买意愿

user_behavior = df.groupby("visitorid").agg(
    总行为次数=("event", "count"),
    浏览次数=("event", lambda x: (x == "view").sum()),
    加购次数=("event", lambda x: (x == "addtocart").sum()),
    购买次数=("event", lambda x: (x == "transaction").sum()),
).reset_index()

# 按总行为次数分桶
bins = [0, 1, 2, 5, 10, 20, 50, float("inf")]
labels = ["1次", "2次", "3-5次", "6-10次", "11-20次", "21-50次", "50次以上"]
user_behavior["行为层级"] = pd.cut(user_behavior["总行为次数"], bins=bins, labels=labels)

# pd.cut 将连续数值分桶，类似于 Excel 的 VLOOKUP 模糊匹配
# bins 定义分界点，labels 定义每个桶的名称
tier_stats = user_behavior.groupby("行为层级", observed=False).agg(
    用户数=("visitorid", "count"),
    总购买次数=("购买次数", "sum"),
).reset_index()
tier_stats["人均购买"] = tier_stats["总购买次数"] / tier_stats["用户数"]
print(tier_stats.to_string())

# ---- 3.5 星期效应分析 ----
print("\n3.5 星期效应分析")
weekday_stats = df.groupby(["weekday", "date"]).agg(
    UV=("visitorid", "nunique"),
    PV=("event", lambda x: (x == "view").sum()),
).reset_index()

weekday_avg = weekday_stats.groupby("weekday").agg(
    日均UV=("UV", "mean"),
    日均PV=("PV", "mean"),
).reset_index()
weekday_avg["星期"] = weekday_avg["weekday"].map({
    0: "周一", 1: "周二", 2: "周三", 3: "周四",
    4: "周五", 5: "周六", 6: "周日"
})
print(weekday_avg[["星期", "日均UV", "日均PV"]].to_string())

# ==============================================================================
# 第四部分：输出结果到 Excel（给 Power BI 做仪表盘）
# ==============================================================================
print("\n" + "=" * 70)
print("第四部分：输出 Excel 文件")
print("=" * 70)

# 【实习技巧】输出数据的最佳实践：
#   1. Excel 单 sheet 最多 1,048,576 行，超出的只能用 CSV
#   2. Power BI 导入 CSV 没有行数限制，速度比 Excel 快得多
#   3. 实际工作中，分析结果通常输出 CSV，交付时再按需转 Excel
#   4. 如果业务方坚持要 Excel，可以用 xlsxwriter 引擎（比 openpyxl 快10倍）

print("\n正在输出 CSV 文件...")

# ---- 汇总类数据（行数少，优先CSV，实际工作中可按需转Excel） ----

# 每日指标（139行）
daily_csv = os.path.join(OUTPUT_DIR, "每日指标.csv")
daily.to_csv(daily_csv, index=False)
print(f"  [OK] 每日指标 ({len(daily)}行)")

# 时段分布（24行）
hourly_csv = os.path.join(OUTPUT_DIR, "时段分布.csv")
hourly.to_csv(hourly_csv, index=False)
print(f"  [OK] 时段分布 ({len(hourly)}行)")

# 商品排行（仅输出TOP 5000，避免23万行全量写入慢）
item_csv = os.path.join(OUTPUT_DIR, "商品排行_TOP5000.csv")
item_stats_sorted = item_stats.sort_values("销量", ascending=False)
item_stats_sorted.head(5000).to_csv(item_csv, index=False)
print(f"  [OK] 商品排行TOP5000 (全量{len(item_stats_sorted):,}行)")

# 品类分析
cat_csv = os.path.join(OUTPUT_DIR, "品类分析.csv")
category_stats.to_csv(cat_csv, index=False)
print(f"  [OK] 品类分析 ({len(category_stats)}行)")

# 用户行为分层（140万行 -> 太大，输出前10万行样本）
user_csv = os.path.join(OUTPUT_DIR, "用户行为分层_样本.csv")
user_behavior_sample = user_behavior.head(100000)
user_behavior_sample.to_csv(user_csv, index=False)
print(f"  [OK] 用户行为分层样本 ({len(user_behavior_sample):,}/{len(user_behavior):,}行)")
print(f"    (全量 {len(user_behavior):,} 行过大，仅输出前10万行作为Power BI样本)")

# 订单价格明细（1.7万行）
order_csv = os.path.join(OUTPUT_DIR, "订单价格明细.csv")
order_prices.to_csv(order_csv, index=True)
print(f"  [OK] 订单价格明细 ({len(order_prices):,}行)")

# 汇总
print(f"\n所有 CSV 文件已保存到: {OUTPUT_DIR}")
total_size = sum(os.path.getsize(os.path.join(OUTPUT_DIR, f)) 
                 for f in os.listdir(OUTPUT_DIR) if f.endswith('.csv'))
print(f"总大小: {total_size/1024/1024:.1f} MB")

# ==============================================================================
# 第五部分：分析结论汇总
# ==============================================================================
print("\n" + "=" * 70)
print("第五部分：分析结论汇总")
print("=" * 70)
print("""
【一、整体概况】
  - 数据时间: 2015-05-03 至 2015-09-18，共 138 天
  - 总行为事件: {total_events:,} 条
  - 独立访客(UV): {unique_visitors:,} 人
  - 涉及商品: {unique_items:,} 个

【二、漏斗转化】
  - 浏览 → 加购: {cv1:.2f}%
  - 加购 → 购买: {cv2:.2f}%
  - 浏览 → 购买: {cv3:.2f}%
  → 核心瓶颈在"浏览→加购"环节，可优化商品详情页和推荐策略

【三、客单价与GMV】
  - 客单价(AOV 均值): {aov:.2f} 元
  - 客单价(中位数): {aov_median:.2f} 元
  - 总GMV: {gmv:,.2f} 元

【四、复购率】
  - 复购率: {repurchase_rate:.2f}%
  - 有 {total_buyers:,} 位用户至少购买一次

【五、时段特征】
  - 浏览高峰: {peak_hour_view}:00
  - 购买高峰: {peak_hour_buy}:00

""".format(
    total_events=len(df),
    unique_visitors=unique_visitors,
    unique_items=unique_items,
    cv1=total_addtocart/total_views*100,
    cv2=total_transactions/total_addtocart*100,
    cv3=total_transactions/total_views*100,
    aov=order_prices['订单金额'].mean(),
    aov_median=order_prices['订单金额'].median(),
    gmv=order_prices['订单金额'].sum(),
    repurchase_rate=repeat_buyers/total_buyers*100,
    total_buyers=total_buyers,
    peak_hour_view=int(peak_hour_view['hour']),
    peak_hour_buy=int(peak_hour_buy['hour']),
))

print("=" * 70)
print("全部分析完成！")
print(f"结果目录: {OUTPUT_DIR}")
print("明细数据: data/events_with_price.csv → 导入 Power BI 做主表")
print("汇总数据: data/output/*.csv → 导入 Power BI 做各看板")
print("=" * 70)

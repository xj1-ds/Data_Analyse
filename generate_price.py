"""
================================================================================
RetailRocket 电商数据集 - 价格生成脚本
================================================================================
【为什么需要这个脚本】
原始 RetailRocket 数据集的 item_properties 中，价格被哈希或编码（如 n277.200），
且属性编号本身也是哈希的，无法确定哪个属性是"价格"。因此我们为每个商品模拟
一个固定价格，保证同一个 itemid 在任何行为记录中价格一致。

【脚本做了什么】
1. 从 events.csv 中提取所有出现过的独立商品ID（235,061个）
2. 用对数正态分布为每个商品随机生成一个固定价格（中位数~74元，范围2~2835元）
3. 将价格 left join 到 events.csv 的每一行，输出 events_with_price.csv

【对数正态分布为什么适合模拟电商价格】
- 现实中商品价格分布严重右偏：大部分商品几十到几百元，少数商品上千元
- 正态分布会产生负数价格，不合理
- 对数正态分布天然非负、右偏，更像真实电商价格分布

================================================================================
"""

import pandas as pd
import numpy as np
import os

# ==============================================================================
# 1. 路径配置
# ==============================================================================
# 使用 os.path.join 拼接路径，兼容不同操作系统
# 【实习技巧】永远不要硬编码路径，用相对路径或配置文件
DATA_DIR = "d:/Data_Analyse/data"
PRICE_FILE = os.path.join(DATA_DIR, "item_price.csv")  # 商品-价格映射表
OUTPUT_FILE = os.path.join(DATA_DIR, "events_with_price.csv")  # 最终输出

# ==============================================================================
# 2. 读取 events.csv，提取所有独立商品ID
# ==============================================================================
print("=" * 60)
print("Step 1: 从 events.csv 提取所有独立 itemid")

# dtype={"transactionid": str} 很关键！
# transactionid 列中，只有 event='transaction' 的行才有值，其余为 NaN
# 如果不指定 str，pandas 可能把这列读成 float，导致 ID 变成科学记数法
events = pd.read_csv(
    os.path.join(DATA_DIR, "events.csv"),
    dtype={"transactionid": str}  # 保持订单ID为字符串，防止精度丢失
)

# unique() 返回去重后的 numpy array，比 set() 更快且保持顺序
unique_items = events["itemid"].unique()
n_items = len(unique_items)
print(f"  events 总行数: {len(events):,}")
print(f"  独立商品数: {n_items:,}")

# ==============================================================================
# 3. 为每个商品生成固定价格
# ==============================================================================
print("\nStep 2: 为每个商品生成固定价格 (对数正态分布)")

# 固定随机种子 = 结果可复现
# 【实习技巧】数据分析中涉及随机性的地方，务必设置 seed，否则每次结果不同
np.random.seed(42)

# ---- 对数正态分布参数解释 ----
# np.random.lognormal(mean, sigma, size) 生成的是 exp(N(mean, sigma²)) 分布
# mean=4.3  →  exp(4.3) ≈ 73.7 元（几何均值/中位数）
# sigma=0.8 →  标准差适中，价格在 10~500 之间波动为主
# 你可以调整 mean 和 sigma 改变价格分布：
#   mean 越大 → 整体价格越高
#   sigma 越大 → 价格越分散，极端值越多
prices = np.random.lognormal(mean=4.3, sigma=0.8, size=n_items)

# np.clip 将价格裁剪到合理范围
# 低于 2 元的强制为 2 元，高于 5000 的强制为 5000
# 防止出现 0.01 元或 10万元这种不合常理的价格
prices = np.clip(prices, 2.0, 5000.0)

# 价格保留两位小数（币种假定为人民币，你也可以理解为任意货币单位）
prices = np.round(prices, 2)

# ---- 构建商品-价格映射表 ----
# DataFrame 创建方式：传入字典，key=列名，value=列数据
df_price = pd.DataFrame({
    "itemid": unique_items,
    "price": prices
})
df_price.to_csv(PRICE_FILE, index=False)  # index=False 不保存行号

print(f"  价格表已保存: {PRICE_FILE}")
print(f"  价格统计:")
print(f"    最小值:  {prices.min():.2f}")
print(f"    25分位: {np.percentile(prices, 25):.2f}")
print(f"    中位数:  {np.median(prices):.2f}")
print(f"    75分位: {np.percentile(prices, 75):.2f}")
print(f"    最大值:  {prices.max():.2f}")
print(f"    均值:    {prices.mean():.2f}")

# ==============================================================================
# 4. 将价格挂接到 events 表
# ==============================================================================
print("\nStep 3: Left Join 将价格挂接到 events 每一行")

# merge 类似 SQL 的 LEFT JOIN
# how="left": 保留 events 所有行，匹配不到价格的行 price 为 NaN
# on="itemid": 按商品ID关联
# 【实习技巧】merge 前先确认：
#   1) 关联键在两张表中是否类型一致（都是 int 或都是 str）
#   2) 关联键是否有重复值
#   3) 是否有不该被匹配上的行
events_with_price = events.merge(df_price, on="itemid", how="left")

# 检查是否有匹配不上的（理论上不会，因为我们从 events 提取的 itemid）
missing = events_with_price["price"].isna().sum()
if missing > 0:
    print(f"  警告: {missing} 行未匹配到价格，用中位数填充")
    events_with_price["price"].fillna(prices[prices > 0].mean(), inplace=True)
    # fillna 用法：用指定值填充 NaN
    # inplace=True：在原 DataFrame 上修改，不创建新对象

print(f"  挂接后总行数: {len(events_with_price):,}")
print(f"  列名: {list(events_with_price.columns)}")

# ==============================================================================
# 5. 保存结果
# ==============================================================================
print("\nStep 4: 保存 events_with_price.csv")

events_with_price.to_csv(OUTPUT_FILE, index=False)

# os.path.getsize 获取文件大小（字节）
file_size_mb = os.path.getsize(OUTPUT_FILE) / (1024 * 1024)
print(f"  文件: {OUTPUT_FILE}")
print(f"  大小: {file_size_mb:.1f} MB")

# ==============================================================================
# 6. 数据质量检查 & 快速统计
# ==============================================================================
print("\n" + "=" * 60)
print("数据质量检查")
print("=" * 60)

# value_counts()：统计每类值出现次数，降序排列
# 【实习必会】这是数据探索最常用的方法之一
print("\n--- 事件类型分布 ---")
event_dist = events_with_price["event"].value_counts()
print(event_dist.to_string())
print(f"\n  浏览(点击)占比: {event_dist['view']/len(events_with_price)*100:.1f}%")
print(f"  加购占比:       {event_dist['addtocart']/len(events_with_price)*100:.1f}%")
print(f"  购买占比:       {event_dist['transaction']/len(events_with_price)*100:.1f}%")

# 筛选 transaction 事件，看价格分布
tx = events_with_price[events_with_price["event"] == "transaction"]
print(f"\n--- 交易事件价格分析 ---")
print(f"  总交易数:       {len(tx):,}")
print(f"  客单价 AVG:     {tx['price'].mean():.2f}")
print(f"  客单价 Median:  {tx['price'].median():.2f}")
print(f"  GMV (总成交额): {tx['price'].sum():,.2f}")

# 前10行预览
print(f"\n--- 数据预览 (前10行) ---")
print(events_with_price.head(10).to_string())

print("\n" + "=" * 60)
print("价格生成完成！下一步运行 analysis.py 进行数据分析")
print("=" * 60)

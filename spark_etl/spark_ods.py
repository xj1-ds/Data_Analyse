"""
================================================================================
Spark ODS 层 - 贴源数据入库
================================================================================
【功能】将本地CSV文件加载为Spark DataFrame → 存入HDFS(Parquet) → 写入MySQL ODS表

【数仓分层知识 - ODS层做什么】
  ODS (Operational Data Store) 贴源层：
  - 保持与源数据完全一致，不做任何清洗转换
  - 目的：当后续清洗出错时，可以回退到原始数据重跑
  - 一般存储：按天分区(partition)的 Parquet/ORC 列式存储

【你学到的 Spark 算子】
  本脚本主要用到：spark.read (DataFrame Source) → df.write (DataFrame Sink)
  这是 Spark 最基础的 I/O 操作，不涉及 transform 算子
  真正的 transform 在 DWD/DWS 层

【spark-submit 提交命令（在虚拟机上执行）】
  spark-submit \
    --master yarn \
    --deploy-mode client \
    --driver-memory 2g \
    --executor-memory 4g \
    --executor-cores 2 \
    --num-executors 3 \
    --jars /export/server/spark/jars/mysql-connector-java-5.1.32.jar \
    spark_ods.py \
    --hdfs-namenode hdfs://node1.itcast.cn:8020 \
    --mysql-host 192.168.88.161 \
    --mysql-password root123

【mysql-connector-java 获取方式】
  wget https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.0.33/mysql-connector-j-8.0.33.jar
  放到 Spark 的 jars 目录，或 spark-submit 时用 --jars 指定

【前置条件】
  1. CSV 文件已上传到 HDFS: hdfs dfs -put *.csv /user/data_analyse/raw/
  2. MySQL 中已执行 mysql_ddl.sql 创建好 ODS 表
  3. spark-submit 命令中 --jars 包含了 MySQL 驱动
================================================================================
"""

import argparse
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, LongType, StringType, DoubleType
)


def parse_args():
    """
    命令行参数解析
    【实习技巧】生产环境脚本一定要支持命令行参数，不能硬编码配置
    这样同一份代码可以在开发/测试/生产环境复用，只改变启动参数
    """
    parser = argparse.ArgumentParser(description="ODS层数据入库")
    parser.add_argument("--hdfs-namenode", default="hdfs://node1.itcast.cn:8020",
                        help="HDFS NameNode 地址")
    parser.add_argument("--mysql-host", default="192.168.88.161",
                        help="MySQL 服务器地址")
    parser.add_argument("--mysql-port", default="3306", help="MySQL 端口")
    parser.add_argument("--mysql-user", default="root", help="MySQL 用户名")
    parser.add_argument("--mysql-password", default="123456", help="MySQL 密码")
    parser.add_argument("--mysql-database", default="ecommerce_dw",
                        help="MySQL 数据库名")
    return parser.parse_args()


def build_jdbc_url(args):
    """组装 MySQL JDBC URL"""
    return (
        f"jdbc:mysql://{args.mysql_host}:{args.mysql_port}/{args.mysql_database}"
        "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai"
        "&characterEncoding=UTF-8"
    )


def build_jdbc_props(args):
    """组装 JDBC 连接属性"""
    return {
        "user": args.mysql_user,
        "password": args.mysql_password,
        "driver": "com.mysql.jdbc.Driver",
        "batchsize": "5000",
        "truncate": "true",  # ODS层每次重跑先清空（幂等性）
    }


def main():
    args = parse_args()
    hdfs_raw = f"{args.hdfs_namenode}/user/data_analyse/raw"
    hdfs_ods = f"{args.hdfs_namenode}/user/data_analyse/ods"
    jdbc_url = build_jdbc_url(args)
    jdbc_props = build_jdbc_props(args)

    # ==========================================================================
    # 1. 创建 SparkSession
    # ==========================================================================
    # 【Spark 基础】
    # SparkSession 是 Spark 2.0+ 的统一入口，取代了原来的 SQLContext + HiveContext
    # .appName() 指定的名字会显示在 YARN Web UI (http://resourcemanager:8088) 上
    # .getOrCreate() 如果已有 session 就复用，没有就新建
    spark = SparkSession.builder \
        .appName("EcommerceDW_ODS") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()

    # 设置日志级别，减少无关输出
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("ODS 层 - 贴源数据入库")
    print(f"HDFS Raw:  {hdfs_raw}")
    print(f"HDFS ODS:  {hdfs_ods}")
    print(f"MySQL URL: {jdbc_url.split('?')[0]}")  # 不打印密码
    print("=" * 60)

    # ==========================================================================
    # 2. 加载 events_with_price.csv 到 ODS
    # ==========================================================================
    print("\n[1/4] 加载 events_with_price.csv ...")
    
    # 定义 Schema —— 强制指定数据类型，避免 Spark 自动推断出错
    # 【为什么手动定义 Schema？】
    #   - Spark 自动推断会多扫描一次文件，对大文件很慢
    #   - 明确指定类型可以防止 "字段被推断为错误类型" 的问题
    events_schema = StructType([
        StructField("timestamp", LongType(), True),
        StructField("visitorid", LongType(), True),
        StructField("event", StringType(), True),
        StructField("itemid", LongType(), True),
        StructField("transactionid", StringType(), True),
        StructField("price", DoubleType(), True),
    ])

    # 从 HDFS 读取 CSV
    #   header=True   第一行是列名
    #   schema=...    使用自定义 Schema
    #   如果用 inferSchema=True，Spark 会自动推断类型（但要额外扫描）
    df_events = spark.read \
        .option("header", "true") \
        .schema(events_schema) \
        .csv(f"{hdfs_raw}/events_with_price.csv")

    # cache() 将 DataFrame 缓存到内存，后续多次使用不用重新读 HDFS
    df_events.cache()
    row_count = df_events.count()  # count() 是 Action 算子，触发实际计算
    print(f"  读取行数: {row_count:,}")

    # 写入 HDFS Parquet
    # 【Parquet vs CSV】
    #   Parquet 是列式存储，压缩率高(通常 5-10x)，读取时可以只读需要的列
    #   CSV 是行式文本，无压缩，每次读全表
    #   生产环境几乎都用 Parquet/ORC
    # mode("overwrite") 覆盖写，每次重跑不会重复
    parquet_path = f"{hdfs_ods}/events"
    df_events.write.mode("overwrite").parquet(parquet_path)
    print(f"  Parquet 已保存: {parquet_path}")

    # 写入 MySQL ODS 表 (已跳过: 275万行太大, HDFS Parquet 已足够)
    # 【面试话术】"ODS作为贴源层，明细数据量巨大，不适合直接存MySQL。
    #   我选择以Parquet列式存储在HDFS上，后续通过Spark SQL直接读取分析。"
    print(f"  [跳过MySQL] ods_events (275万行, 仅存HDFS Parquet)")

    # ==========================================================================
    # 3. 加载 item_price.csv
    # ==========================================================================
    print("\n[2/4] 加载 item_price.csv ...")
    price_schema = StructType([
        StructField("itemid", LongType(), True),
        StructField("price", DoubleType(), True),
    ])
    df_price = spark.read \
        .option("header", "true") \
        .schema(price_schema) \
        .csv(f"{hdfs_raw}/item_price.csv")
    print(f"  读取行数: {df_price.count():,}")

    df_price.write.mode("overwrite").parquet(f"{hdfs_ods}/item_price")
    print(f"  [跳过MySQL] ods_item_price (仅存HDFS Parquet)")

    # ==========================================================================
    # 4. 加载 item_category.csv
    # ==========================================================================
    print("\n[3/4] 加载 item_category.csv ...")
    cat_schema = StructType([
        StructField("timestamp", LongType(), True),
        StructField("itemid", LongType(), True),
        StructField("property", StringType(), True),
        StructField("value", StringType(), True),  # CSV中列名是value, 内容是categoryid
    ])
    df_category = spark.read \
        .option("header", "true") \
        .schema(cat_schema) \
        .csv(f"{hdfs_raw}/item_category.csv")
    print(f"  读取行数: {df_category.count():,}")

    df_category.write.mode("overwrite").parquet(f"{hdfs_ods}/item_category")
    print(f"  [跳过MySQL] ods_item_category (仅存HDFS Parquet)")

    # ==========================================================================
    # 5. 加载 category_tree.csv
    # ==========================================================================
    print("\n[4/4] 加载 category_tree.csv ...")
    tree_schema = StructType([
        StructField("categoryid", LongType(), True),
        StructField("parentid", LongType(), True),
    ])
    df_tree = spark.read \
        .option("header", "true") \
        .schema(tree_schema) \
        .csv(f"{hdfs_raw}/category_tree.csv")
    print(f"  读取行数: {df_tree.count():,}")

    df_tree.write.mode("overwrite").parquet(f"{hdfs_ods}/category_tree")
    print(f"  [跳过MySQL] ods_category_tree (仅存HDFS Parquet)")

    # ==========================================================================
    # 6. 清理与验证
    # ==========================================================================
    df_events.unpersist()  # 释放缓存

    print("\n" + "=" * 60)
    print("ODS 层入库完成！")
    print(f"HDFS ODS: {hdfs_ods}")
    print(f"MySQL: {args.mysql_host}:{args.mysql_port}/{args.mysql_database}")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()

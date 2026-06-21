"""
================================================================================
Spark 数仓 ETL 主流程 - 一键执行所有层
================================================================================
【功能】按照 ODS → DWD → DWS → ADS 的顺序依次执行四层ETL

【使用方式】
  spark-submit \
    --master yarn \
    --deploy-mode client \
    --driver-memory 2g \
    --executor-memory 4g \
    --executor-cores 2 \
    --num-executors 3 \
    --jars /export/server/spark/jars/mysql-connector-java-5.1.32.jar \
    spark_all.py \
    --hdfs-namenode hdfs://node1.itcast.cn:8020 \
    --mysql-host 192.168.88.161 \
    --mysql-password root123 \
    --skip-ods   (可选: 跳过ODS层，当HDFS上已有数据时)

【注意事项】
  1. 先执行 mysql_ddl.sql 在 MySQL 中建好所有表
  2. 先把 CSV 文件上传到 HDFS
  3. 确保 spark-submit 的 --jars 包含了 MySQL 驱动
  4. 每层独立可跑，如果某层失败，可以只重跑那一层
================================================================================
"""

import argparse
import subprocess
import sys
import os
import time


def run_spark_job(script_name, args_list):
    """
    用 subprocess 调用 spark-submit 执行一个子脚本
    
    【subprocess.run 的用法 (Python标准库)】
      相当于是用 Python 代码执行终端命令

      capture_output=True 捕获 stdout/stderr
      text=True 输出转为字符串而不是 bytes
    """
    cmd = [
        "spark-submit",
        "--master", "yarn",
        "--deploy-mode", "client",
        "--driver-memory", "1g",
        "--executor-memory", "2g",
        "--executor-cores", "1",
        "--num-executors", "3",
        "--jars", "/export/server/spark/jars/mysql-connector-java-5.1.32.jar",
        "--conf", "spark.pyspark.python=python3",
        script_name,
    ] + args_list

    print("\n" + "=" * 70)
    print(f"执行: {' '.join(cmd)}")
    print("=" * 70)

    start = time.time()
    result = subprocess.run(cmd, capture_output=True, text=True)

    # 打印输出
    if result.stdout:
        print(result.stdout[-3000:])  # 只打印最后3000字符
    if result.stderr:
        print("[STDERR]", result.stderr[-1000:])

    elapsed = time.time() - start
    if result.returncode == 0:
        print(f"✓ {script_name} 成功完成 ({elapsed:.0f}s)")
    else:
        print(f"✗ {script_name} 失败 (exit code: {result.returncode})")
        print(f"  请滚动向上查看错误日志")
        sys.exit(1)


def main():
    parser = argparse.ArgumentParser(description="数仓ETL全流程")
    parser.add_argument("--hdfs-namenode", default="hdfs://node1.itcast.cn:8020")
    parser.add_argument("--mysql-host", default="192.168.88.161")
    parser.add_argument("--mysql-port", default="3306")
    parser.add_argument("--mysql-user", default="root")
    parser.add_argument("--mysql-password", default="123456")
    parser.add_argument("--mysql-database", default="ecommerce_dw")
    parser.add_argument("--skip-ods", action="store_true",
                        help="跳过ODS层(当HDFS已有Parquet数据时)")
    parser.add_argument("--only-layer", choices=["ods","dwd","dws","ads"],
                        help="只执行指定层(用于重跑失败层)")
    args = parser.parse_args()

    # 组装共同的命令行参数
    common_args = [
        "--hdfs-namenode", args.hdfs_namenode,
        "--mysql-host", args.mysql_host,
        "--mysql-port", args.mysql_port,
        "--mysql-user", args.mysql_user,
        "--mysql-password", args.mysql_password,
        "--mysql-database", args.mysql_database,
    ]

    # 脚本所在目录
    script_dir = os.path.dirname(os.path.abspath(__file__))

    print("=" * 70)
    print("电商数仓 ETL 全流程")
    print(f"HDFS:  {args.hdfs_namenode}")
    print(f"MySQL: {args.mysql_host}:{args.mysql_port}/{args.mysql_database}")
    print("=" * 70)

    total_start = time.time()

    # ---- 第一层: ODS ----
    if args.only_layer == "ods" or (not args.only_layer and not args.skip_ods):
        run_spark_job(
            os.path.join(script_dir, "spark_ods.py"),
            common_args
        )
    else:
        print("\n[跳过] ODS 层")

    # ---- 第二层: DWD ----
    if args.only_layer in (None, "dwd"):
        run_spark_job(
            os.path.join(script_dir, "spark_dwd.py"),
            common_args
        )

    # ---- 第三层: DWS ----
    if args.only_layer in (None, "dws"):
        run_spark_job(
            os.path.join(script_dir, "spark_dws.py"),
            common_args
        )

    # ---- 第四层: ADS ----
    if args.only_layer in (None, "ads"):
        run_spark_job(
            os.path.join(script_dir, "spark_ads.py"),
            common_args
        )

    total_elapsed = time.time() - total_start

    print("\n" + "=" * 70)
    print(f"全流程完成！总耗时 {total_elapsed:.0f}s ({total_elapsed/60:.1f}min)")
    print("=" * 70)
    print("")
    print("数仓各层表已就绪，可以在 Power BI 中连接 MySQL:")
    print(f"  Server:   {args.mysql_host}:{args.mysql_port}")
    print(f"  Database: {args.mysql_database}")
    print("")
    print("Power BI 看板对应表:")
    print("  ┌──────────────┬─────────────────────────────────┐")
    print("  │ 流量看板      │ ads_kpi_overview, ads_hourly_heatmap │")
    print("  │ 转化看板      │ ads_funnel, ads_weekday_analysis  │")
    print("  │ 销售看板      │ ads_item_top_sales, ads_category_top │")
    print("  │ 用户看板      │ dws_user_tier_summary            │")
    print("  └──────────────┴─────────────────────────────────┘")


if __name__ == "__main__":
    main()

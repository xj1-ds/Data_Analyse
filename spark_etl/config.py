"""
================================================================================
数仓ETL全局配置文件
================================================================================
【使用说明】
  部署到虚拟机上后，根据你的实际环境修改以下内容：
  - HDFS_NAMENODE: Hadoop NameNode 地址
  - MYSQL_HOST/PORT/USER/PASSWORD: MySQL 连接信息
  - 各个路径按需调整

【Windows PyCharm → 虚拟机同步方式】
  方式1: PyCharm 的 Tools → Deployment → Upload to 直接同步
  方式2: 用 WinSCP / scp 命令上传 spark_etl 整个文件夹
  方式3: Git 推送到私有仓库，虚拟机上 pull
================================================================================
"""

# ==============================================================================
# 1. HDFS 配置
# ==============================================================================
# NameNode 地址，改成你虚拟机 Hadoop 集群的地址
# 默认 namenode 在 9000 端口，查看 core-site.xml 中的 fs.defaultFS
HDFS_NAMENODE = "hdfs://node1.itcast.cn:8020"  # NameNode 地址

# HDFS 上的数据根目录
HDFS_BASE = HDFS_NAMENODE + "/user/data_analyse"

# 各层数据在 HDFS 上的路径
HDFS_RAW = HDFS_BASE + "/raw"          # 原始CSV文件上传到此
HDFS_ODS = HDFS_BASE + "/ods"          # ODS层数据（Parquet格式）
HDFS_DWD = HDFS_BASE + "/dwd"          # DWD层明细
HDFS_DWS = HDFS_BASE + "/dws"          # DWS层汇总

# ==============================================================================
# 2. MySQL 数据仓库配置
# ==============================================================================
MYSQL_HOST = "192.168.88.161"    # MySQL 服务器地址 (node1)
MYSQL_PORT = 3306
MYSQL_USER = "root"
MYSQL_PASSWORD = "123456"       # MySQL root 密码
MYSQL_DATABASE = "ecommerce_dw"   # 数仓数据库名

# JDBC 连接 URL
# 【注意】需要 mysql-connector-java-8.x.jar 放在 Spark 的 jars 目录
# 或者 spark-submit 时用 --jars 参数指定
MYSQL_URL = (
    f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}"
    "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai"
    "&characterEncoding=UTF-8"
)

# JDBC 写 MySQL 时的属性
# numPartitions: Spark 并行写入的并发数，根据 MySQL 服务器能力调整
# batchsize: 每批写入的行数，太小则慢，太大则内存压力大
JDBC_WRITE_PROPS = {
    "user": MYSQL_USER,
    "password": MYSQL_PASSWORD,
    "driver": "com.mysql.jdbc.Driver",
    "batchsize": "5000",
    "numPartitions": "8",
    "truncate": "true",  # 每次重跑先清空表（ODS层）
}

# ==============================================================================
# 3. Spark 配置
# ==============================================================================
# 【提交命令示例】
# spark-submit \
#   --master yarn \
#   --deploy-mode client \
#   --driver-memory 2g \
#   --executor-memory 4g \
#   --executor-cores 2 \
#   --num-executors 3 \
#   --jars /path/to/mysql-connector-java-8.0.33.jar \
#   spark_dwd.py

# Spark 应用名
APP_NAME_ODS = "EcommerceDW_ODS"
APP_NAME_DWD = "EcommerceDW_DWD"
APP_NAME_DWS = "EcommerceDW_DWS"
APP_NAME_ADS = "EcommerceDW_ADS"

# ==============================================================================
# 4. 本地数据文件路径（Windows上文件的路径）
#   这些文件需要先上传到 HDFS HDFS_RAW 目录
# ==============================================================================
LOCAL_DATA_DIR = "d:/Data_Analyse/data"   # Windows 本地CSV目录
# 虚拟机上的CSV路径: /root/spark_etl/data/
LOCAL_FILES = {
    "events": "events_with_price.csv",
    "item_price": "item_price.csv",
    "item_category": "item_category.csv",
    "category_tree": "category_tree.csv",
}

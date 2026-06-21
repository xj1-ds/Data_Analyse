-- ============================================================================
-- 电商数仓 MySQL DDL - 完整建表语句
-- ============================================================================
-- 【使用方式】
--   1. 在 MySQL 中先创建数据库: CREATE DATABASE ecommerce_dw CHARACTER SET utf8mb4;
--   2. 然后执行本文件: mysql -h你的IP -uroot -p ecommerce_dw < mysql_ddl.sql
--   3. 或者在 Navicat/DataGrip 中直接执行
--
-- 【数仓分层说明（面试常考！）】
--   ODS (Operational Data Store)    贴源层  - 原始数据，不做任何处理
--   DWD (Data Warehouse Detail)     明细层  - 清洗去重，统一字段，退化维度
--   DWS (Data Warehouse Service)    汇总层  - 按主题聚合，轻度汇总
--   ADS (Application Data Service)  应用层  - 面向报表/看板，直接取用
--
-- 【命名规范】
--   表名: {层级}_{业务含义}
--   字段: 下划线命名，避免关键字冲突
--   主键: id 自增 或 业务主键
--   分区: 日期字段统一用 date 类型
-- ============================================================================

CREATE DATABASE IF NOT EXISTS ecommerce_dw
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE ecommerce_dw;

-- ============================================================================
-- 一、ODS 贴源层 - 原始数据原样入库
-- ============================================================================
-- 设计原则：
--   1. 字段名与原CSV列名保持一致
--   2. 所有字段用宽松类型（VARCHAR兜底），防止格式变动导致入库失败
--   3. 统一加 load_time 记录入库时间
--   4. 主键用自增ID，方便回溯

-- 1.1 用户行为事件表 (2,755,641行)
DROP TABLE IF EXISTS ods_events;
CREATE TABLE ods_events (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY  COMMENT '自增主键',
    timestamp       BIGINT       NOT NULL              COMMENT 'Unix毫秒时间戳',
    visitorid       BIGINT       NOT NULL              COMMENT '访客ID',
    event           VARCHAR(20)  NOT NULL              COMMENT '事件类型: view/addtocart/transaction',
    itemid          BIGINT       NOT NULL              COMMENT '商品ID',
    transactionid   VARCHAR(50)  DEFAULT NULL          COMMENT '订单ID(仅transaction有值)',
    price           DECIMAL(10,2) DEFAULT NULL         COMMENT '商品单价',
    load_time       TIMESTAMP    DEFAULT CURRENT_TIMESTAMP COMMENT '入库时间'
) COMMENT 'ODS-用户行为事件贴源表';

-- 加速常用查询
CREATE INDEX idx_ods_events_visitor ON ods_events(visitorid);
CREATE INDEX idx_ods_events_item ON ods_events(itemid);
CREATE INDEX idx_ods_events_time ON ods_events(timestamp);
CREATE INDEX idx_ods_events_event ON ods_events(event);

-- 1.2 商品价格映射表 (235,061行)
DROP TABLE IF EXISTS ods_item_price;
CREATE TABLE ods_item_price (
    id        BIGINT AUTO_INCREMENT PRIMARY KEY  COMMENT '自增主键',
    itemid    BIGINT         NOT NULL UNIQUE     COMMENT '商品ID',
    price     DECIMAL(10,2)  NOT NULL            COMMENT '商品单价',
    load_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '入库时间'
) COMMENT 'ODS-商品价格映射表';

-- 1.3 商品品类关系表 (417,053行, 已预提取categoryid)
DROP TABLE IF EXISTS ods_item_category;
CREATE TABLE ods_item_category (
    id          BIGINT AUTO_INCREMENT PRIMARY KEY  COMMENT '自增主键',
    timestamp   BIGINT       NOT NULL              COMMENT '属性生效时间戳',
    itemid      BIGINT       NOT NULL              COMMENT '商品ID',
    property    VARCHAR(20)  NOT NULL              COMMENT '属性名(categoryid)',
    categoryid  BIGINT       NOT NULL              COMMENT '品类ID',
    load_time   TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '入库时间'
) COMMENT 'ODS-商品品类关系表';

CREATE INDEX idx_ods_item_cat ON ods_item_category(itemid);
CREATE INDEX idx_ods_cat_cat ON ods_item_category(categoryid);

-- 1.4 品类树结构表 (1,669行)
DROP TABLE IF EXISTS ods_category_tree;
CREATE TABLE ods_category_tree (
    id          BIGINT AUTO_INCREMENT PRIMARY KEY  COMMENT '自增主键',
    categoryid  BIGINT NOT NULL                    COMMENT '品类ID',
    parentid    BIGINT DEFAULT NULL                COMMENT '父品类ID(根节点为NULL)',
    load_time   TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '入库时间'
) COMMENT 'ODS-品类树结构表';


-- ============================================================================
-- 二、DWD 明细层 - 清洗后的用户行为明细
-- ============================================================================
-- 设计原则：
--   1. 去掉自增ID，用业务主键
--   2. 时间戳转为 DATETIME 和 DATE
--   3. 拆出 date/hour/weekday 等维度字段（维度退化到事实表）
--   4. 关联商品价格和品类ID
--   5. 去重（同一用户同一秒对同一商品的同一行为）

DROP TABLE IF EXISTS dwd_user_behavior;
CREATE TABLE dwd_user_behavior (
    user_id         BIGINT        NOT NULL            COMMENT '用户ID',
    item_id         BIGINT        NOT NULL            COMMENT '商品ID',
    event_type      VARCHAR(20)   NOT NULL            COMMENT '事件类型',
    event_timestamp BIGINT        NOT NULL            COMMENT '原始时间戳(毫秒)',
    event_datetime  DATETIME      NOT NULL            COMMENT '事件时间',
    event_date      DATE          NOT NULL            COMMENT '事件日期',
    event_hour      TINYINT       NOT NULL            COMMENT '事件小时(0-23)',
    event_weekday   TINYINT       NOT NULL            COMMENT '星期(0=周一)',
    price           DECIMAL(10,2) DEFAULT NULL        COMMENT '商品单价',
    category_id     BIGINT        DEFAULT NULL        COMMENT '品类ID',
    transaction_id  VARCHAR(50)   DEFAULT NULL        COMMENT '订单ID',
    etl_time        TIMESTAMP     DEFAULT CURRENT_TIMESTAMP COMMENT 'ETL处理时间',
    
    -- 联合主键：业务唯一键
    PRIMARY KEY (user_id, item_id, event_type, event_timestamp)
) COMMENT 'DWD-用户行为明细事实表';

-- 按日期分区查询最频繁，建索引
CREATE INDEX idx_dwd_date ON dwd_user_behavior(event_date);
CREATE INDEX idx_dwd_user ON dwd_user_behavior(user_id);
CREATE INDEX idx_dwd_item ON dwd_user_behavior(item_id);
CREATE INDEX idx_dwd_type ON dwd_user_behavior(event_type);
CREATE INDEX idx_dwd_cat ON dwd_user_behavior(category_id);


-- ============================================================================
-- 三、DWS 汇总层 - 按主题聚合的轻度汇总表
-- ============================================================================
-- 设计原则：
--   1. 每个表对应一个分析主题
--   2. 粒度：一张表一个粒度（如按天/按小时/按商品/按品类）
--   3. 预计算常用指标，减少ADS层的计算量

-- 3.1 每日指标汇总表 (粒度: 天, ~139行)
DROP TABLE IF EXISTS dws_daily_metrics;
CREATE TABLE dws_daily_metrics (
    dt               DATE          NOT NULL PRIMARY KEY COMMENT '日期',
    uv               INT           NOT NULL DEFAULT 0 COMMENT '独立访客数',
    pv               INT           NOT NULL DEFAULT 0 COMMENT '页面浏览量',
    addtocart_cnt    INT           NOT NULL DEFAULT 0 COMMENT '加购次数',
    transaction_cnt  INT           NOT NULL DEFAULT 0 COMMENT '交易次数',
    gmv              DECIMAL(14,2) NOT NULL DEFAULT 0 COMMENT '总成交额(GMV)',
    aov              DECIMAL(10,2) DEFAULT NULL COMMENT '客单价(当日有交易时)',
    view_to_cart     DECIMAL(6,4)  DEFAULT NULL COMMENT '浏览→加购转化率',
    cart_to_buy      DECIMAL(6,4)  DEFAULT NULL COMMENT '加购→购买转化率',
    view_to_buy      DECIMAL(6,4)  DEFAULT NULL COMMENT '浏览→购买转化率',
    weekday          TINYINT       DEFAULT NULL COMMENT '星期(0=周一)',
    etl_time         TIMESTAMP     DEFAULT CURRENT_TIMESTAMP COMMENT 'ETL时间'
) COMMENT 'DWS-每日指标汇总表(天粒度)';

-- 3.2 时段行为分布表 (粒度: 小时, 24行)
DROP TABLE IF EXISTS dws_hourly_behavior;
CREATE TABLE dws_hourly_behavior (
    hour             TINYINT NOT NULL PRIMARY KEY COMMENT '小时(0-23)',
    view_cnt         INT     NOT NULL DEFAULT 0 COMMENT '浏览次数',
    addtocart_cnt    INT     NOT NULL DEFAULT 0 COMMENT '加购次数',
    transaction_cnt  INT     NOT NULL DEFAULT 0 COMMENT '交易次数',
    etl_time         TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT 'ETL时间'
) COMMENT 'DWS-时段行为分布表(小时粒度)';

-- 3.3 商品统计表 (粒度: 商品, ~235K行)
DROP TABLE IF EXISTS dws_item_stats;
CREATE TABLE dws_item_stats (
    item_id          BIGINT        NOT NULL PRIMARY KEY COMMENT '商品ID',
    view_cnt         INT           NOT NULL DEFAULT 0 COMMENT '浏览次数',
    addtocart_cnt    INT           NOT NULL DEFAULT 0 COMMENT '加购次数',
    sale_cnt         INT           NOT NULL DEFAULT 0 COMMENT '销量',
    revenue          DECIMAL(12,2) NOT NULL DEFAULT 0 COMMENT '销售额',
    price            DECIMAL(10,2) DEFAULT NULL COMMENT '单价',
    view_to_cart     DECIMAL(6,4)  DEFAULT NULL COMMENT '浏览→加购率',
    view_to_buy      DECIMAL(6,4)  DEFAULT NULL COMMENT '浏览→购买率',
    category_id      BIGINT        DEFAULT NULL COMMENT '品类ID',
    etl_time         TIMESTAMP     DEFAULT CURRENT_TIMESTAMP COMMENT 'ETL时间'
) COMMENT 'DWS-商品统计表(商品粒度)';

CREATE INDEX idx_dws_item_sale ON dws_item_stats(sale_cnt DESC);
CREATE INDEX idx_dws_item_rev ON dws_item_stats(revenue DESC);

-- 3.4 品类统计表 (粒度: 品类, ~1K行)
DROP TABLE IF EXISTS dws_category_stats;
CREATE TABLE dws_category_stats (
    category_id      BIGINT        NOT NULL PRIMARY KEY COMMENT '品类ID',
    parent_id        BIGINT        DEFAULT NULL COMMENT '父品类ID',
    item_cnt         INT           NOT NULL DEFAULT 0 COMMENT '商品数',
    total_views      INT           NOT NULL DEFAULT 0 COMMENT '总浏览量',
    total_sales      INT           NOT NULL DEFAULT 0 COMMENT '总销量',
    total_revenue    DECIMAL(14,2) NOT NULL DEFAULT 0 COMMENT '总销售额',
    aov              DECIMAL(10,2) DEFAULT NULL COMMENT '客单价',
    view_to_buy      DECIMAL(6,4)  DEFAULT NULL COMMENT '浏览→购买率',
    etl_time         TIMESTAMP     DEFAULT CURRENT_TIMESTAMP COMMENT 'ETL时间'
) COMMENT 'DWS-品类统计表(品类粒度)';

-- 3.5 用户行为分层表 (粒度: 用户, ~140万行 - 存MySQL可能较大)
-- 这里只存汇总后的分层统计
DROP TABLE IF EXISTS dws_user_tier_summary;
CREATE TABLE dws_user_tier_summary (
    tier_name        VARCHAR(20)   NOT NULL PRIMARY KEY COMMENT '分层名称',
    tier_min         INT           NOT NULL COMMENT '分层下限(行为次数)',
    tier_max         INT           DEFAULT NULL COMMENT '分层上限',
    user_cnt         INT           NOT NULL DEFAULT 0 COMMENT '用户数',
    total_buy_cnt    INT           NOT NULL DEFAULT 0 COMMENT '总购买次数',
    avg_buy_per_user DECIMAL(6,2)  DEFAULT NULL COMMENT '人均购买次数',
    etl_time         TIMESTAMP     DEFAULT CURRENT_TIMESTAMP COMMENT 'ETL时间'
) COMMENT 'DWS-用户行为分层汇总表';


-- ============================================================================
-- 四、ADS 应用层 - 直接供报表/看板使用的最终结果
-- ============================================================================
-- 设计原则：
--   1. 一张表对应一个报表/KPI卡片
--   2. 字段命名面向业务人员，清晰易懂
--   3. 可以直接被 Power BI / Tableau 取用，无需再加工

-- 4.1 KPI 汇总卡 (1行 - 适合做 Power BI 的 KPI 卡片)
DROP TABLE IF EXISTS ads_kpi_overview;
CREATE TABLE ads_kpi_overview (
    id               INT AUTO_INCREMENT PRIMARY KEY COMMENT '序号',
    metric_name      VARCHAR(30)  NOT NULL COMMENT '指标名称',
    metric_value     VARCHAR(50)  NOT NULL COMMENT '指标值',
    detail           VARCHAR(100) DEFAULT NULL COMMENT '补充说明',
    calc_date        DATE         NOT NULL COMMENT '计算截止日期',
    etl_time         TIMESTAMP    DEFAULT CURRENT_TIMESTAMP COMMENT 'ETL时间'
) COMMENT 'ADS-KPI概览卡片';

-- 4.2 转化漏斗表 (3行 - 对应三级漏斗)
DROP TABLE IF EXISTS ads_funnel;
CREATE TABLE ads_funnel (
    step_order       TINYINT      NOT NULL PRIMARY KEY COMMENT '步骤序号',
    step_name        VARCHAR(20)  NOT NULL COMMENT '步骤名称',
    user_cnt         INT          NOT NULL COMMENT '用户数/次数',
    absolute_rate    DECIMAL(5,2) DEFAULT NULL COMMENT '绝对转化率(相对第一步)',
    relative_rate    DECIMAL(5,2) DEFAULT NULL COMMENT '相对转化率(相对上一步)',
    etl_time         TIMESTAMP    DEFAULT CURRENT_TIMESTAMP COMMENT 'ETL时间'
) COMMENT 'ADS-转化漏斗数据';

-- 4.3 商品销量TOP排行表
DROP TABLE IF EXISTS ads_item_top_sales;
CREATE TABLE ads_item_top_sales (
    rank_no          INT           NOT NULL PRIMARY KEY COMMENT '排名',
    item_id          BIGINT        NOT NULL COMMENT '商品ID',
    sale_cnt         INT           NOT NULL COMMENT '销量',
    revenue          DECIMAL(12,2) NOT NULL COMMENT '销售额',
    price            DECIMAL(10,2) DEFAULT NULL COMMENT '单价',
    view_to_buy      DECIMAL(6,4)  DEFAULT NULL COMMENT '浏览购买转化率',
    etl_time         TIMESTAMP     DEFAULT CURRENT_TIMESTAMP COMMENT 'ETL时间'
) COMMENT 'ADS-商品销量TOP20';

-- 4.4 品类销售额TOP排行表
DROP TABLE IF EXISTS ads_category_top;
CREATE TABLE ads_category_top (
    rank_no          INT           NOT NULL PRIMARY KEY COMMENT '排名',
    category_id      BIGINT        NOT NULL COMMENT '品类ID',
    total_revenue    DECIMAL(14,2) NOT NULL COMMENT '总销售额',
    total_sales      INT           NOT NULL COMMENT '总销量',
    item_cnt         INT           DEFAULT NULL COMMENT '商品数',
    aov              DECIMAL(10,2) DEFAULT NULL COMMENT '客单价',
    etl_time         TIMESTAMP     DEFAULT CURRENT_TIMESTAMP COMMENT 'ETL时间'
) COMMENT 'ADS-品类销售额TOP10';

-- 4.5 时段热力表 (24行, 直接画热力图)
DROP TABLE IF EXISTS ads_hourly_heatmap;
CREATE TABLE ads_hourly_heatmap (
    hour             TINYINT      NOT NULL PRIMARY KEY COMMENT '小时(0-23)',
    time_label       VARCHAR(10)  NOT NULL COMMENT '时段标签(如"20:00")',
    view_cnt         INT          NOT NULL DEFAULT 0 COMMENT '浏览数',
    transaction_cnt  INT          NOT NULL DEFAULT 0 COMMENT '购买数',
    view_ratio       DECIMAL(4,2) DEFAULT NULL COMMENT '浏览占比(%)',
    buy_ratio        DECIMAL(4,2) DEFAULT NULL COMMENT '购买占比(%)',
    etl_time         TIMESTAMP    DEFAULT CURRENT_TIMESTAMP COMMENT 'ETL时间'
) COMMENT 'ADS-时段热力图数据';

-- 4.6 星期效应表 (7行)
DROP TABLE IF EXISTS ads_weekday_analysis;
CREATE TABLE ads_weekday_analysis (
    weekday          TINYINT      NOT NULL PRIMARY KEY COMMENT '星期(0=周一)',
    weekday_name     VARCHAR(10)  NOT NULL COMMENT '星期名称',
    avg_uv           DECIMAL(10,1) DEFAULT NULL COMMENT '日均UV',
    avg_pv           DECIMAL(10,1) DEFAULT NULL COMMENT '日均PV',
    etl_time         TIMESTAMP     DEFAULT CURRENT_TIMESTAMP COMMENT 'ETL时间'
) COMMENT 'ADS-星期效应分析表';


-- ============================================================================
-- 验证建表结果
-- ============================================================================
SELECT '=== 所有表已创建 ===' AS status;
SHOW TABLES;

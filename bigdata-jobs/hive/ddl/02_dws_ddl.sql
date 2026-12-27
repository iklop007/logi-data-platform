-- ============================================================================
-- DWS 汇总层建表（主题域轻度汇总，日粒度，服务 ADS 与多维分析）
-- 建模方法：维度建模（星型），度量原子化；统一出口，禁止跨层引用 ODS
-- ============================================================================

-- ------------------------------ 订单主题·日汇总 ------------------------------
-- 粒度：dt + region_id；来源 dwd_order_info
CREATE EXTERNAL TABLE IF NOT EXISTS dws.dws_order_daily (
    region_id        INT          COMMENT '园区ID',
    order_cnt        BIGINT       COMMENT '订单量',
    amount_sum       DECIMAL(16,2) COMMENT '货值总额',
    fulfilled_cnt    BIGINT       COMMENT '履约订单数(已送达)',
    ontime_cnt       BIGINT       COMMENT '准时订单数(履约<=120分钟)',
    avg_dispatch_min DECIMAL(8,2) COMMENT '平均接单时长(分钟)'
)
COMMENT '订单主题日汇总'
PARTITIONED BY (dt)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- ------------------------------ 车辆主题·日汇总 ------------------------------
-- 粒度：dt + vehicle_id；来源 dwd_vehicle_gps(里程/超速) + dwd_order_info(单量)
CREATE EXTERNAL TABLE IF NOT EXISTS dws.dws_vehicle_daily (
    vehicle_id     INT          COMMENT '车辆ID',
    mileage_km     DECIMAL(12,2) COMMENT '当日行驶里程(Haversine逐点累加)',
    online_min     DECIMAL(8,2) COMMENT '在线时长(分钟)',
    order_cnt      BIGINT       COMMENT '承运订单数',
    avg_speed_kmh  DECIMAL(8,2) COMMENT '平均速度',
    overspeed_cnt  BIGINT       COMMENT '超速次数(speed>100)'
)
COMMENT '车辆主题日汇总'
PARTITIONED BY (dt)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- ------------------------------ 司机主题·日汇总 ------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS dws.dws_driver_daily (
    driver_id     INT          COMMENT '司机ID',
    order_cnt     BIGINT       COMMENT '承运订单数',
    ontime_rate   DECIMAL(6,4) COMMENT '准点率',
    rating_avg    DECIMAL(4,2) COMMENT '平均货主评分',
    active_min    INT          COMMENT '在线活跃时长(分钟)',
    mileage_km    DECIMAL(12,2) COMMENT '承运里程',
    overspeed_cnt BIGINT       COMMENT '超速次数(安全风险)'
)
COMMENT '司机主题日汇总'
PARTITIONED BY (dt)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- ------------------------------ 货源主题·日汇总 ------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS dws.dws_cargo_daily (
    region_id  INT          COMMENT '园区ID',
    cargo_type STRING       COMMENT '货型',
    cargo_cnt  BIGINT       COMMENT '货源量',
    weight_sum DECIMAL(14,2) COMMENT '货量(吨)'
)
COMMENT '货源主题日汇总'
PARTITIONED BY (dt)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

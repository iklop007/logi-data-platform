-- ============================================================================
-- ADS 应用层建表（面向大屏/画像/调度/算法的应用指标，日粒度快照）
-- ============================================================================

-- 履约率看板（调度大屏）
CREATE EXTERNAL TABLE IF NOT EXISTS ads.ads_fulfillment_rate (
    region_id        INT          COMMENT '园区ID',
    order_cnt        BIGINT       COMMENT '订单量',
    fulfill_rate     DECIMAL(6,4) COMMENT '履约率 = 履约单/订单量',
    ontime_rate      DECIMAL(6,4) COMMENT '准时率 = 准时单/履约单',
    avg_dispatch_min DECIMAL(8,2) COMMENT '平均接单时长(分钟)'
)
COMMENT '履约率应用指标'
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- 司机画像宽表（司机画像页 / 调度打分 / 算法训练标签）
CREATE EXTERNAL TABLE IF NOT EXISTS ads.ads_driver_profile (
    driver_id        INT          COMMENT '司机ID',
    driver_name      STRING       COMMENT '司机姓名',
    level_id         INT          COMMENT '等级ID',
    score            DECIMAL(6,2) COMMENT '综合评分(0~100)',
    ontime_score     DECIMAL(6,2) COMMENT '准点分',
    safety_score     DECIMAL(6,2) COMMENT '安全分(超速折算)',
    service_score    DECIMAL(6,2) COMMENT '服务分(货主评分)',
    efficiency_score DECIMAL(6,2) COMMENT '效率分(单量折算)',
    active_score     DECIMAL(6,2) COMMENT '活跃分(在线时长)',
    fatigue_score    DECIMAL(6,2) COMMENT '疲劳度(连续在线折算,预警用)',
    tags             STRING       COMMENT '标签集合(逗号分隔)'
)
COMMENT '司机画像宽表'
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- 车辆利用率（运力分析）
CREATE EXTERNAL TABLE IF NOT EXISTS ads.ads_vehicle_utilization (
    vehicle_id  INT          COMMENT '车辆ID',
    utilization DECIMAL(6,4) COMMENT '利用率 = 在线分钟/1440',
    order_cnt   BIGINT       COMMENT '承运单量',
    mileage_km  DECIMAL(12,2) COMMENT '行驶里程'
)
COMMENT '车辆利用率应用指标'
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- 货源热度（货源分析/运力规划）
CREATE EXTERNAL TABLE IF NOT EXISTS ads.ads_cargo_hot (
    region_id  INT          COMMENT '园区ID',
    hot_score  DECIMAL(12,2) COMMENT '热度分 = 货量×频次加权',
    cargo_cnt  BIGINT       COMMENT '货源量',
    weight_sum DECIMAL(14,2) COMMENT '货量(吨)'
)
COMMENT '区域货源热度'
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- 调度效率（算法效果复盘）
CREATE EXTERNAL TABLE IF NOT EXISTS ads.ads_dispatch_efficiency (
    match_cnt    BIGINT       COMMENT '派单次数',
    avg_match_ms BIGINT       COMMENT '平均匹配耗时(毫秒)',
    avg_eta_min  DECIMAL(8,2) COMMENT '平均ETA(分钟)',
    avg_score    DECIMAL(6,4) COMMENT '平均派单打分'
)
COMMENT '调度效率应用指标'
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- ============================================================================
-- DWD 明细层建表（清洗/标准化/维度退化后的明细宽表）
-- 原则：ODS 原始数据在此完成 去重/空值/异常过滤/维度关联，是数仓唯一事实口径
-- ============================================================================

-- ------------------------------ 轨迹明细（清洗后） ------------------------------
-- 清洗规则（Flink GpsCleanJob 实时链路 + Spark 离线修复双重保障）：
--   1. 速度合法性：0 <= speed <= 150 km/h，越界打标剔除
--   2. 漂移检测：相邻点球面位移 > 0.6km 判定漂移（正常行驶每秒位移 < 0.25km），
--      漂移点保留并打标 is_drift=1（供轨迹修复算法回填，不物理删除）
--   3. 乱序容忍：事件时间乱序由 Flink Watermark(5s) 容忍，落库按事件时间排序
--   4. 连续点去重：同位置同速度重复上报仅保留首条
CREATE EXTERNAL TABLE IF NOT EXISTS dwd.dwd_vehicle_gps (
    gps_id     STRING  COMMENT '轨迹点ID',
    vehicle_id INT     COMMENT '车辆ID',
    lng        DOUBLE  COMMENT '经度(清洗后)',
    lat        DOUBLE  COMMENT '纬度(清洗后)',
    speed_kmh  DOUBLE  COMMENT '速度(清洗后)',
    direction  DOUBLE  COMMENT '航向角',
    geohash    STRING  COMMENT 'GeoHash(7位)',
    gps_time   STRING  COMMENT '事件时间',
    is_drift   TINYINT COMMENT '是否漂移点:1=漂移(已剔除,保留打标)',
    is_valid   TINYINT COMMENT '清洗后是否有效:1=有效(进入下游统计)'
)
COMMENT '车辆GPS轨迹明细层(清洗后)'
PARTITIONED BY (dt STRING COMMENT '事件日期')
CLUSTERED BY (vehicle_id) SORTED BY (gps_time) INTO 16 BUCKETS
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- ------------------------------ 订单明细宽表 ------------------------------
-- 维度退化：冗余 region_name/plate_no/driver_name，避免下游高频 join
-- 指标口径：fulfill_min = TIMESTAMPDIFF(MINUTE, create_ts, deliver_ts)
CREATE EXTERNAL TABLE IF NOT EXISTS dwd.dwd_order_info (
    order_id       BIGINT       COMMENT '订单ID',
    cargo_id       INT          COMMENT '货源ID',
    region_id      INT          COMMENT '提货园区ID',
    region_name    STRING       COMMENT '园区名称(退化维度)',
    cargo_type     STRING       COMMENT '货型',
    weight_t       DECIMAL(8,2) COMMENT '货重(吨)',
    amount         DECIMAL(10,2) COMMENT '货值(元)',
    status         STRING       COMMENT '订单状态',
    create_ts      STRING       COMMENT '创建时间',
    accept_ts      STRING       COMMENT '接单时间',
    deliver_ts     STRING       COMMENT '送达时间',
    vehicle_id     INT          COMMENT '承运车辆',
    plate_no       STRING       COMMENT '车牌(退化维度)',
    driver_id      INT          COMMENT '承运司机',
    driver_name    STRING       COMMENT '司机姓名(退化维度)',
    dispatch_score DECIMAL(6,4) COMMENT '派单打分',
    eta_min        INT          COMMENT '预估到达分钟',
    fulfill_min    INT          COMMENT '履约时长(分钟, 核心时效指标)'
)
COMMENT '调度订单明细宽表'
PARTITIONED BY (dt STRING)
CLUSTERED BY (order_id) INTO 8 BUCKETS
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- ------------------------------ 货源明细 ------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS dwd.dwd_cargo_info (
    cargo_id     INT          COMMENT '货源ID',
    cargo_type   STRING       COMMENT '货型',
    weight_t     DECIMAL(8,2) COMMENT '货重(吨)',
    region_id    INT          COMMENT '提货园区',
    region_name  STRING       COMMENT '园区名称(退化维度)',
    origin       STRING       COMMENT '起运地',
    destination  STRING       COMMENT '目的地',
    amount       DECIMAL(10,2) COMMENT '货值(元)',
    status       STRING       COMMENT '货源状态',
    create_ts    STRING       COMMENT '创建时间',
    deadline_ts  STRING       COMMENT '装货截止时间'
)
COMMENT '货源明细宽表'
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- ------------------------------ 司机明细 ------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS dwd.dwd_driver_info (
    driver_id   INT          COMMENT '司机ID',
    driver_name STRING       COMMENT '司机姓名',
    phone       STRING       COMMENT '手机号(脱敏)',
    level_id    INT          COMMENT '等级ID',
    level_name  STRING       COMMENT '等级名称(退化维度)',
    work_years  INT          COMMENT '驾龄',
    specialty   STRING       COMMENT '专长',
    rating      DECIMAL(4,2) COMMENT '货主评分',
    status      STRING       COMMENT '在线状态'
)
COMMENT '司机明细表(标准化)'
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

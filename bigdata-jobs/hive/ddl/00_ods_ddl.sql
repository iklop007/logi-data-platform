-- ============================================================================
-- 智运物流数仓 · ODS 贴源层建表（生产环境 Hive 3.x，HDFS + ORC）
-- 采集链路：车联网网关/调度系统 CDC → Kafka → Flink 落 HDFS → 分区映射
-- 通用规范：
--   * 外部表 + 天分区（轨迹/订单流水表按天分区，避免全表扫描）
--   * ORC + ZLIB 压缩（兼顾压缩比与查询性能，轨迹点写入密度高选 ZLIB）
--   * 落库保留原始字段与采集时间，ODS 层不做业务加工
-- ============================================================================
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;

-- ------------------------------ 车辆 GPS 轨迹 ------------------------------
-- 来源：车联网终端 3 秒级上报 → Kafka(ods.vehicle.gps) → Flink OdsSinkJob 落盘
CREATE EXTERNAL TABLE IF NOT EXISTS ods.ods_vehicle_gps (
    gps_id      STRING COMMENT '轨迹点ID(终端设备号+时间戳哈希)',
    vehicle_id  INT    COMMENT '车辆ID',
    lng         DOUBLE COMMENT '经度(WGS84)',
    lat         DOUBLE COMMENT '纬度(WGS84)',
    speed_kmh   DOUBLE COMMENT '瞬时速度 km/h',
    direction   DOUBLE COMMENT '航向角 0~360(正北为0)',
    geohash     STRING COMMENT 'GeoHash空间索引(7位,约150m粒度)',
    gps_time    STRING COMMENT 'GPS时间(事件时间,终端时钟)',
    src_topic   STRING COMMENT '来源Topic',
    raw_flag    STRING COMMENT '原始标记:NORMAL/DRIFT/SPEED_ABNORMAL'
)
COMMENT '车辆GPS轨迹贴源表'
PARTITIONED BY (dt STRING COMMENT '事件日期')
STORED AS ORC
TBLPROPERTIES ('orc.compress'='ZLIB', 'transactional'='false');

-- ------------------------------ 订单 ------------------------------
-- 来源：调度系统 binlog → Canal → Kafka(ods.order.event) → Flink 落盘
CREATE EXTERNAL TABLE IF NOT EXISTS ods.ods_order_info (
    order_id       BIGINT       COMMENT '订单ID',
    cargo_id       INT          COMMENT '货源ID',
    region_id      INT          COMMENT '提货园区ID',
    cargo_type     STRING       COMMENT '货型:普货/冷链/大件/整车',
    weight_t       DECIMAL(8,2) COMMENT '货重(吨)',
    amount         DECIMAL(10,2) COMMENT '货值(元)',
    status         STRING       COMMENT '订单状态:待接单/已接单/装货中/运输中/已送达/调度失败',
    create_ts      STRING       COMMENT '创建时间',
    accept_ts      STRING       COMMENT '接单时间',
    deliver_ts     STRING       COMMENT '送达时间',
    vehicle_id     INT          COMMENT '承运车辆',
    driver_id      INT          COMMENT '承运司机',
    dispatch_score DECIMAL(6,4) COMMENT '派单匹配打分',
    eta_min        INT          COMMENT '预估到达分钟数'
)
COMMENT '调度订单贴源表'
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='ZLIB');

-- ------------------------------ 货源 ------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS ods.ods_cargo_info (
    cargo_id     INT          COMMENT '货源ID',
    cargo_type   STRING       COMMENT '货型',
    weight_t     DECIMAL(8,2) COMMENT '货重(吨)',
    region_id    INT          COMMENT '提货园区',
    origin       STRING       COMMENT '起运地',
    destination  STRING       COMMENT '目的地',
    amount       DECIMAL(10,2) COMMENT '货值(元)',
    status       STRING       COMMENT '待调度/已调度/已完成/已取消',
    create_ts    STRING       COMMENT '创建时间',
    deadline_ts  STRING       COMMENT '装货截止时间(时效管控)'
)
COMMENT '货源贴源表'
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='ZLIB');

-- ------------------------------ 司机 ------------------------------
-- 来源：司机端 APP MySQL 业务库 → DataX 每日全量
CREATE EXTERNAL TABLE IF NOT EXISTS ods.ods_driver_info (
    driver_id   INT          COMMENT '司机ID',
    driver_name STRING       COMMENT '司机姓名',
    phone       STRING       COMMENT '手机号(脱敏)',
    level_id    INT          COMMENT '等级ID',
    work_years  INT          COMMENT '驾龄(年)',
    specialty   STRING       COMMENT '专长:普货运输/冷链专线/大件运输/长途干线',
    rating      DECIMAL(4,2) COMMENT '货主评分(4~5分)',
    status      STRING       COMMENT '在线/出车中/休息'
)
COMMENT '司机主数据贴源表'
PARTITIONED BY (dt STRING)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='ZLIB');

-- ============================================================================
-- 智运物流数据平台 · 数仓分层表结构
-- 分层设计: ODS 贴源层 -> DWD 明细层 -> DWS 汇总层 -> ADS 应用层, DIM 维度层
-- 演示环境落库 H2(MODE=MySQL)；生产环境 DDL 见 bigdata-jobs/hive/ddl/*.sql
-- 主题域: 车辆(vehicle) / 司机(driver) / 货源(cargo) / 订单(order) / 轨迹(gps)
-- ============================================================================

-- ------------------------------ DIM 维度层 ------------------------------
CREATE TABLE IF NOT EXISTS dim_region (
    region_id   INT PRIMARY KEY COMMENT '区域ID',
    region_name VARCHAR(64) COMMENT '园区名称',
    center_lng  DOUBLE COMMENT '电子围栏中心经度',
    center_lat  DOUBLE COMMENT '电子围栏中心纬度',
    radius_km   DOUBLE COMMENT '电子围栏半径(km)'
);

CREATE TABLE IF NOT EXISTS dim_vehicle_type (
    type_id         INT PRIMARY KEY,
    type_name       VARCHAR(64),
    load_capacity_t DECIMAL(8,2)
);

CREATE TABLE IF NOT EXISTS dim_driver_level (
    level_id   INT PRIMARY KEY,
    level_name VARCHAR(32),
    min_score  DECIMAL(6,2)
);

CREATE TABLE IF NOT EXISTS dim_vehicle (
    vehicle_id       INT PRIMARY KEY,
    plate_no         VARCHAR(16),
    type_id          INT,
    load_capacity_t  DECIMAL(8,2),
    status           VARCHAR(16) COMMENT '空闲/装货中/运输中/休息/离线',
    driver_id        INT,
    region_id        INT,
    total_mileage_km DECIMAL(12,2)
);

-- ------------------------------ ODS 贴源层 ------------------------------
-- 车辆 GPS 轨迹（Kafka Topic: ods.vehicle.gps 落盘）
CREATE TABLE IF NOT EXISTS ods_vehicle_gps (
    gps_id     BIGINT AUTO_INCREMENT PRIMARY KEY,
    vehicle_id INT,
    lng        DOUBLE,
    lat        DOUBLE,
    speed_kmh  DOUBLE,
    direction  DOUBLE,
    geohash    VARCHAR(12),
    gps_time   TIMESTAMP,
    src_topic  VARCHAR(32),
    raw_flag   VARCHAR(16) COMMENT 'NORMAL/DRIFT/SPEED_ABNORMAL'
);

-- 订单（Kafka Topic: ods.order.event 落盘）
CREATE TABLE IF NOT EXISTS ods_order_info (
    order_id       BIGINT PRIMARY KEY,
    cargo_id       INT,
    region_id      INT,
    cargo_type     VARCHAR(32),
    weight_t       DECIMAL(8,2),
    amount         DECIMAL(10,2),
    status         VARCHAR(16) COMMENT '待接单/已接单/装货中/运输中/已送达/调度失败',
    create_ts      TIMESTAMP,
    accept_ts      TIMESTAMP,
    deliver_ts     TIMESTAMP,
    vehicle_id     INT,
    driver_id      INT,
    dispatch_score DECIMAL(6,4),
    eta_min        INT
);

CREATE TABLE IF NOT EXISTS ods_cargo_info (
    cargo_id     INT PRIMARY KEY,
    cargo_type   VARCHAR(32),
    weight_t     DECIMAL(8,2),
    region_id    INT,
    origin       VARCHAR(64),
    destination  VARCHAR(64),
    amount       DECIMAL(10,2),
    status       VARCHAR(16) COMMENT '待调度/已调度/已完成/已取消',
    create_ts    TIMESTAMP,
    deadline_ts  TIMESTAMP
);

CREATE TABLE IF NOT EXISTS ods_driver_info (
    driver_id   INT PRIMARY KEY,
    driver_name VARCHAR(32),
    phone       VARCHAR(16),
    level_id    INT,
    work_years  INT,
    specialty   VARCHAR(32),
    rating      DECIMAL(4,2),
    status      VARCHAR(16) COMMENT '在线/出车中/休息'
);

-- ------------------------------ DWD 明细层 ------------------------------
-- 清洗后的轨迹明细（漂移点剔除、速度校验、连续点去重、GeoHash 补全）
CREATE TABLE IF NOT EXISTS dwd_vehicle_gps (
    gps_id     BIGINT PRIMARY KEY,
    vehicle_id INT,
    lng        DOUBLE,
    lat        DOUBLE,
    speed_kmh  DOUBLE,
    direction  DOUBLE,
    geohash    VARCHAR(12),
    gps_time   TIMESTAMP,
    is_drift   TINYINT COMMENT '是否漂移点(保留并打标,供轨迹修复)',
    is_valid   TINYINT COMMENT '清洗后是否有效'
);

-- 订单明细宽表（关联车辆/司机/区域维度, 冗余核心属性）
CREATE TABLE IF NOT EXISTS dwd_order_info (
    order_id       BIGINT PRIMARY KEY,
    cargo_id       INT,
    region_id      INT,
    region_name    VARCHAR(64),
    cargo_type     VARCHAR(32),
    weight_t       DECIMAL(8,2),
    amount         DECIMAL(10,2),
    status         VARCHAR(16),
    create_ts      TIMESTAMP,
    accept_ts      TIMESTAMP,
    deliver_ts     TIMESTAMP,
    vehicle_id     INT,
    plate_no       VARCHAR(16),
    driver_id      INT,
    driver_name    VARCHAR(32),
    dispatch_score DECIMAL(6,4),
    eta_min        INT,
    fulfill_min    INT COMMENT '履约时长(分钟)'
);

CREATE TABLE IF NOT EXISTS dwd_cargo_info (
    cargo_id     INT PRIMARY KEY,
    cargo_type   VARCHAR(32),
    weight_t     DECIMAL(8,2),
    region_id    INT,
    region_name  VARCHAR(64),
    origin       VARCHAR(64),
    destination  VARCHAR(64),
    amount       DECIMAL(10,2),
    status       VARCHAR(16),
    create_ts    TIMESTAMP,
    deadline_ts  TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dwd_driver_info (
    driver_id   INT PRIMARY KEY,
    driver_name VARCHAR(32),
    phone       VARCHAR(16),
    level_id    INT,
    level_name  VARCHAR(32),
    work_years  INT,
    specialty   VARCHAR(32),
    rating      DECIMAL(4,2),
    status      VARCHAR(16)
);

-- ------------------------------ DWS 汇总层 ------------------------------
CREATE TABLE IF NOT EXISTS dws_order_daily (
    dt               VARCHAR(10),
    region_id        INT,
    order_cnt        INT,
    amount_sum       DECIMAL(14,2),
    fulfilled_cnt    INT,
    ontime_cnt       INT,
    avg_dispatch_min DECIMAL(8,2),
    PRIMARY KEY (dt, region_id)
);

CREATE TABLE IF NOT EXISTS dws_vehicle_daily (
    dt             VARCHAR(10),
    vehicle_id     INT,
    mileage_km     DECIMAL(10,2),
    online_min     INT,
    order_cnt      INT,
    avg_speed_kmh  DECIMAL(8,2),
    overspeed_cnt  INT,
    PRIMARY KEY (dt, vehicle_id)
);

CREATE TABLE IF NOT EXISTS dws_driver_daily (
    dt            VARCHAR(10),
    driver_id     INT,
    order_cnt     INT,
    ontime_rate   DECIMAL(6,4),
    rating_avg    DECIMAL(4,2),
    active_min    INT,
    mileage_km    DECIMAL(10,2),
    overspeed_cnt INT,
    PRIMARY KEY (dt, driver_id)
);

CREATE TABLE IF NOT EXISTS dws_cargo_daily (
    dt         VARCHAR(10),
    region_id  INT,
    cargo_type VARCHAR(32),
    cargo_cnt  INT,
    weight_sum DECIMAL(12,2),
    PRIMARY KEY (dt, region_id, cargo_type)
);

-- ------------------------------ ADS 应用层 ------------------------------
CREATE TABLE IF NOT EXISTS ads_fulfillment_rate (
    dt               VARCHAR(10),
    region_id        INT,
    order_cnt        INT,
    fulfill_rate     DECIMAL(6,4),
    ontime_rate      DECIMAL(6,4),
    avg_dispatch_min DECIMAL(8,2),
    PRIMARY KEY (dt, region_id)
);

CREATE TABLE IF NOT EXISTS ads_driver_profile (
    driver_id        INT PRIMARY KEY,
    driver_name      VARCHAR(32),
    level_id         INT,
    score            DECIMAL(6,2),
    ontime_score     DECIMAL(6,2),
    safety_score     DECIMAL(6,2),
    service_score    DECIMAL(6,2),
    efficiency_score DECIMAL(6,2),
    active_score     DECIMAL(6,2),
    fatigue_score    DECIMAL(6,2),
    tags             VARCHAR(512),
    update_ts        TIMESTAMP
);

CREATE TABLE IF NOT EXISTS ads_vehicle_utilization (
    dt          VARCHAR(10),
    vehicle_id  INT,
    utilization DECIMAL(6,4),
    order_cnt   INT,
    mileage_km  DECIMAL(10,2),
    PRIMARY KEY (dt, vehicle_id)
);

CREATE TABLE IF NOT EXISTS ads_cargo_hot (
    dt         VARCHAR(10),
    region_id  INT,
    hot_score  DECIMAL(10,2),
    cargo_cnt  INT,
    weight_sum DECIMAL(12,2),
    PRIMARY KEY (dt, region_id)
);

CREATE TABLE IF NOT EXISTS ads_dispatch_efficiency (
    dt            VARCHAR(10),
    match_cnt     INT,
    avg_match_ms  INT,
    avg_eta_min   DECIMAL(8,2),
    avg_score     DECIMAL(6,4),
    PRIMARY KEY (dt)
);

-- ---------------------------- 元数据 / 监控表 ----------------------------
-- ETL 任务注册表（生产由 Airflow/DolphinScheduler 调度）
CREATE TABLE IF NOT EXISTS etl_task (
    task_id          INT PRIMARY KEY,
    task_name        VARCHAR(128),
    layer            VARCHAR(16),
    engine           VARCHAR(32),
    schedule_cron    VARCHAR(32),
    status           VARCHAR(16) COMMENT 'RUNNING/SUCCESS/FAILED/RETRY',
    last_start_ts    TIMESTAMP,
    last_end_ts      TIMESTAMP,
    last_duration_ms BIGINT,
    avg_duration_ms  BIGINT,
    rows_affected    BIGINT,
    retry_cnt        INT,
    last_msg         VARCHAR(256)
);

CREATE TABLE IF NOT EXISTS dqc_rule (
    rule_id     INT PRIMARY KEY,
    rule_name   VARCHAR(128),
    target_table VARCHAR(64),
    rule_type   VARCHAR(32) COMMENT '唯一性/完整性/准确性/一致性/时效性',
    expr        VARCHAR(256),
    threshold   DECIMAL(12,4),
    severity    VARCHAR(16) COMMENT 'HIGH/MEDIUM/LOW',
    enabled     TINYINT,
    description VARCHAR(256)
);

CREATE TABLE IF NOT EXISTS dqc_result (
    check_id    BIGINT AUTO_INCREMENT PRIMARY KEY,
    rule_id     INT,
    rule_name   VARCHAR(128),
    target_table VARCHAR(64),
    status      VARCHAR(16) COMMENT 'PASS/FAIL',
    metric_value DECIMAL(14,4),
    threshold   DECIMAL(12,4),
    alert_msg   VARCHAR(256),
    check_ts    TIMESTAMP
);

CREATE TABLE IF NOT EXISTS alert_event (
    alert_id   BIGINT AUTO_INCREMENT PRIMARY KEY,
    source     VARCHAR(32) COMMENT 'flink/warehouse/dqc',
    alert_type VARCHAR(32),
    level      VARCHAR(16) COMMENT 'HIGH/MEDIUM/LOW/INFO',
    ref_id     VARCHAR(32),
    message    VARCHAR(256),
    ts         TIMESTAMP,
    status     VARCHAR(16) COMMENT 'ACTIVE/HANDLED'
);

CREATE TABLE IF NOT EXISTS driver_tag (
    driver_id INT,
    tag_name  VARCHAR(32),
    tag_value VARCHAR(64),
    tag_type  VARCHAR(32) COMMENT '基础属性/行为统计/模型预测/时空特征',
    weight    DECIMAL(6,4),
    PRIMARY KEY (driver_id, tag_name)
);

CREATE TABLE IF NOT EXISTS feature_meta (
    feature_id    INT PRIMARY KEY,
    feature_name  VARCHAR(64),
    category      VARCHAR(32) COMMENT '司机/车辆/货源/时空/交叉',
    source_tables VARCHAR(128),
    compute_job   VARCHAR(64),
    update_freq   VARCHAR(16),
    coverage      DECIMAL(6,4),
    data_type     VARCHAR(16),
    description   VARCHAR(256)
);

CREATE TABLE IF NOT EXISTS dispatch_log (
    match_id     BIGINT AUTO_INCREMENT PRIMARY KEY,
    cargo_id     INT,
    order_id     BIGINT,
    vehicle_id   INT,
    driver_id    INT,
    score        DECIMAL(6,4),
    dist_km      DECIMAL(8,2),
    eta_min      INT,
    dist_score   DECIMAL(6,4),
    load_score   DECIMAL(6,4),
    driver_score DECIMAL(6,4),
    eta_score    DECIMAL(6,4),
    ts           TIMESTAMP
);

CREATE TABLE IF NOT EXISTS governance_item (
    item_id   INT PRIMARY KEY,
    item_name VARCHAR(128),
    category  VARCHAR(32),
    status    VARCHAR(16) COMMENT '待治理/治理中/已完成',
    progress  INT,
    owner     VARCHAR(32),
    detail    VARCHAR(256)
);

CREATE INDEX IF NOT EXISTS idx_ods_gps_vehicle_time ON ods_vehicle_gps (vehicle_id, gps_time);
CREATE INDEX IF NOT EXISTS idx_dwd_gps_vehicle_time ON dwd_vehicle_gps (vehicle_id, gps_time);
CREATE INDEX IF NOT EXISTS idx_dwd_gps_geohash ON dwd_vehicle_gps (geohash);
CREATE INDEX IF NOT EXISTS idx_dwd_order_status ON dwd_order_info (status);
CREATE INDEX IF NOT EXISTS idx_alert_ts ON alert_event (ts);

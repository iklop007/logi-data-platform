-- ============================================================================
-- 维度层建表（缓慢变化维 SCD1，DataX 每日全量覆盖）
-- ============================================================================

CREATE EXTERNAL TABLE IF NOT EXISTS dim.dim_region (
    region_id   INT    COMMENT '园区ID',
    region_name STRING COMMENT '园区名称',
    center_lng  DOUBLE COMMENT '电子围栏中心经度',
    center_lat  DOUBLE COMMENT '电子围栏中心纬度',
    radius_km   DOUBLE COMMENT '电子围栏半径(km)'
)
COMMENT '区域/园区维度(含电子围栏定义)'
STORED AS ORC;

CREATE EXTERNAL TABLE IF NOT EXISTS dim.dim_vehicle_type (
    type_id         INT          COMMENT '车型ID',
    type_name       STRING       COMMENT '车型名称',
    load_capacity_t DECIMAL(8,2) COMMENT '核定载重(吨)'
)
COMMENT '车型维度'
STORED AS ORC;

CREATE EXTERNAL TABLE IF NOT EXISTS dim.dim_driver_level (
    level_id   INT          COMMENT '等级ID',
    level_name STRING       COMMENT '等级名称',
    min_score  DECIMAL(6,2) COMMENT '入级最低综合分'
)
COMMENT '司机等级维度'
STORED AS ORC;

CREATE EXTERNAL TABLE IF NOT EXISTS dim.dim_vehicle (
    vehicle_id       INT          COMMENT '车辆ID',
    plate_no         STRING       COMMENT '车牌号',
    type_id          INT          COMMENT '车型ID',
    load_capacity_t  DECIMAL(8,2) COMMENT '核定载重(吨)',
    status           STRING       COMMENT '空闲/装货中/运输中/休息/离线',
    driver_id        INT          COMMENT '绑定司机',
    region_id        INT          COMMENT '常驻园区',
    total_mileage_km DECIMAL(14,2) COMMENT '累计里程'
)
COMMENT '车辆维度'
STORED AS ORC;

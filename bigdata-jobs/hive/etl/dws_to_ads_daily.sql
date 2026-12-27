-- ============================================================================
-- DWS → ADS 日级加工（Airflow 调度，每日 04:00，依赖 DWS 层 03:00 产出）
-- 性能要点：
--   * 仅扫描目标分区（分区裁剪），禁止全表扫描
--   * 动态分区写入 + 小文件合并（任务末尾 CONCATENATE / 小分区 coalesce）
--   * 调度依赖：ods_success >> dwd_success >> dws_success >> 本任务
-- ============================================================================
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=2000;
SET mapreduce.input.fileinputformat.split.maxsize=268435456; -- 256MB split, 控制小文件
SET hive.merge.mapfiles=true;
SET hive.merge.mapredfiles=true;

-- 1. 履约率看板
INSERT OVERWRITE TABLE ads.ads_fulfillment_rate PARTITION (dt='${bizdate}')
SELECT
    region_id,
    order_cnt,
    ROUND(fulfilled_cnt * 1.0 / NULLIF(order_cnt, 0), 4) AS fulfill_rate,
    ROUND(ontime_cnt * 1.0 / NULLIF(fulfilled_cnt, 0), 4) AS ontime_rate,
    avg_dispatch_min
FROM dws.dws_order_daily
WHERE dt = '${bizdate}';

-- 2. 车辆利用率
INSERT OVERWRITE TABLE ads.ads_vehicle_utilization PARTITION (dt='${bizdate}')
SELECT
    vehicle_id,
    ROUND(online_min / 1440.0, 4) AS utilization,
    order_cnt,
    mileage_km
FROM dws.dws_vehicle_daily
WHERE dt = '${bizdate}';

-- 3. 区域货源热度（货量 × 频次加权，衡量区域货源景气度）
INSERT OVERWRITE TABLE ads.ads_cargo_hot PARTITION (dt='${bizdate}')
SELECT
    region_id,
    ROUND(SUM(cargo_cnt * (weight_sum / NULLIF(cargo_cnt, 0))), 2) AS hot_score,
    SUM(cargo_cnt)  AS cargo_cnt,
    SUM(weight_sum) AS weight_sum
FROM dws.dws_cargo_daily
WHERE dt = '${bizdate}'
GROUP BY region_id;

-- 4. 调度效率（来自派单日志主题，Spark 任务已产出 dws.dws_dispatch_daily）
INSERT OVERWRITE TABLE ads.ads_dispatch_efficiency PARTITION (dt='${bizdate}')
SELECT
    match_cnt,
    avg_match_ms,
    avg_eta_min,
    avg_score
FROM dws.dws_dispatch_daily
WHERE dt = '${bizdate}';

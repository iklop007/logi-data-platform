-- ============================================================================
-- ODS → DWD 订单明细清洗（Spark SQL 作业调用，Airflow 每小时调度）
-- 清洗逻辑：
--   1. 过滤取消单与脏数据（负货值/无时间戳）
--   2. 关联维度做退化（园区名/车牌/司机名）
--   3. 计算核心时效指标 fulfill_min（分钟）
-- ============================================================================

INSERT OVERWRITE TABLE dwd.dwd_order_info PARTITION (dt='${bizdate}')
SELECT
    o.order_id,
    o.cargo_id,
    o.region_id,
    r.region_name,
    o.cargo_type,
    o.weight_t,
    o.amount,
    o.status,
    o.create_ts,
    o.accept_ts,
    o.deliver_ts,
    o.vehicle_id,
    v.plate_no,
    o.driver_id,
    d.driver_name,
    o.dispatch_score,
    o.eta_min,
    CASE WHEN o.status = '已送达'
         THEN CAST((UNIX_TIMESTAMP(o.deliver_ts, 'yyyy-MM-dd HH:mm:ss')
                  - UNIX_TIMESTAMP(o.create_ts, 'yyyy-MM-dd HH:mm:ss')) / 60 AS INT)
         ELSE NULL END AS fulfill_min
FROM ods.ods_order_info o
LEFT JOIN dim.dim_region r   ON o.region_id = r.region_id
LEFT JOIN dim.dim_vehicle v  ON o.vehicle_id = v.vehicle_id
LEFT JOIN dim.dim_driver d   ON o.driver_id = d.driver_id
WHERE o.dt = '${bizdate}'
  AND o.amount > 0
  AND o.create_ts IS NOT NULL;

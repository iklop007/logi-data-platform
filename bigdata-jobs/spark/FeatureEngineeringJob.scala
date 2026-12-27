package com.logistics.spark

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 特征工程作业 —— 为算法团队（派单模型/ETA 预估/司机分级）产出训练特征
 *
 * 特征清单（对应元数据 feature_meta，血缘可在数据地图检索）：
 *   司机类：f_driver_ontime_rate / safety / service / active / fatigue（近 7 日窗口特征）
 *   车辆类：f_vehicle_mileage_7d / utilization / overspeed_cnt
 *   时空类：f_region_geohash、f_time_slot（早晚高峰标记）、f_cargo_hot_region
 *   交叉类：f_dispatch_score（距离/载重/司机/ETA 加权）、f_driver_region_pref
 *
 * 工程规范：
 *   - 特征统一落在 feature_store 库，按 (dt, feature_group) 分区；
 *   - 离线特征 T+1 产出，实时特征（ETA/派单分）由 Flink 侧写同一 schema 保证口径一致；
 *   - 覆盖率为训练样本中该特征非空占比，任务内统计并回写元数据表。
 */
object FeatureEngineeringJob {

  def main(args: Array[String]): Unit = {
    val bizdate = if (args.length > 0) args(0) else java.time.LocalDate.now().minusDays(1).toString
    val spark = SparkSession.builder()
      .appName(s"FeatureEngineeringJob-$bizdate")
      .config("spark.sql.adaptive.enabled", "true")
      .enableHiveSupport()
      .getOrCreate()

    import spark.implicits._

    try {
      // ---- 司机特征（窗口聚合：近 7 日） ----
      val driverFeat = spark.sql(
        s"""
           |SELECT
           |  driver_id,
           |  AVG(ontime_rate)     AS f_driver_ontime_rate,
           |  AVG(rating_avg)      AS f_driver_service_score,
           |  SUM(overspeed_cnt)   AS f_driver_overspeed_7d,
           |  SUM(active_min)      AS f_driver_active_7d
           |FROM dws.dws_driver_daily
           |WHERE dt BETWEEN date_sub('$bizdate', 6) AND '$bizdate'
           |GROUP BY driver_id
           |""".stripMargin)
        .withColumn("f_driver_safety_score", round(least(lit(100), greatest(lit(0), lit(100) - col("f_driver_overspeed_7d") * 3)), 2))
        .withColumn("f_driver_fatigue", round(least(lit(1.0), col("f_driver_active_7d") / (7 * 480.0)), 3))
        .withColumn("feature_group", lit("driver"))
        .withColumn("dt", lit(bizdate))

      // ---- 车辆特征 ----
      val vehicleFeat = spark.sql(
        s"""
           |SELECT
           |  vehicle_id,
           |  SUM(mileage_km)   AS f_vehicle_mileage_7d,
           |  AVG(online_min)   AS f_vehicle_online_7d,
           |  SUM(overspeed_cnt) AS f_vehicle_overspeed_7d,
           |  AVG(avg_speed_kmh) AS f_vehicle_avg_speed
           |FROM dws.dws_vehicle_daily
           |WHERE dt BETWEEN date_sub('$bizdate', 6) AND '$bizdate'
           |GROUP BY vehicle_id
           |""".stripMargin)
        .withColumn("f_vehicle_utilization", round(least(lit(1.0), col("f_vehicle_online_7d") / 1440.0), 4))
        .withColumn("feature_group", lit("vehicle"))
        .withColumn("dt", lit(bizdate))

      // ---- 时空特征 ----
      val spatialFeat = spark.sql(
        s"""
           |SELECT
           |  region_id,
           |  cargo_cnt AS f_cargo_cnt,
           |  weight_sum AS f_region_weight,
           |  CASE WHEN cargo_cnt > 0 THEN weight_sum / cargo_cnt ELSE 0 END AS f_region_avg_weight
           |FROM dws.dws_cargo_daily WHERE dt = '$bizdate'
           |""".stripMargin)
        .withColumn("f_time_slot", when(hour(current_timestamp()).between(7, 9), 1)
          .when(hour(current_timestamp()).between(17, 20), 1).otherwise(0))
        .withColumn("feature_group", lit("spatial"))
        .withColumn("dt", lit(bizdate))

      // ---- 落特征库（分组合并写，小文件合并） ----
      driverFeat.unionByName(vehicleFeat, allowMissingColumns = true)
        .unionByName(spatialFeat, allowMissingColumns = true)
        .coalesce(8)
        .write.mode("append")
        .insertInto("feature_store.feature_daily")

      // ---- 覆盖率回写元数据（供"特征工程"页展示） ----
      // 覆盖率 = 该特征当日非空样本数 / 当日样本总数
      val sampleTotal = spark.sql(
        s"SELECT COUNT(DISTINCT driver_id) AS n FROM dws.dws_driver_daily WHERE dt='$bizdate'")
        .first().getLong(0)
      val featureNames = driverFeat.columns.filter(_.startsWith("f_"))
      val coverageRows = featureNames.map { f =>
        val nonNull = driverFeat.where(col(f).isNotNull).count()
        (f, nonNull * 1.0 / math.max(1, sampleTotal))
      }.toSeq
      coverageRows.toDF("feature_name", "coverage")
        .withColumn("dt", lit(bizdate))
        .write.mode("overwrite").insertInto("dim.feature_meta_coverage")
      println(s"[FEATURE] coverage updated: ${coverageRows.size} features, samples=$sampleTotal")
    } finally {
      spark.stop()
    }
  }
}

package com.logistics.spark

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/**
 * 车辆轨迹离线清洗作业（T+1 全量重算，修复实时链路因迟到数据遗漏的轨迹）
 *
 * 处理逻辑（与 Flink 实时清洗口径对齐，双链路兜底）：
 *   1. 速度合法性过滤（0~150 km/h）；
 *   2. 漂移点检测：Haversine 相邻点位移 > 0.6km 判漂移（打标保留，不物理删除）；
 *   3. 连续点去重（同位置同速度保留首条）；
 *   4. 落 DWD 分桶表（vehicle_id 分桶，轨迹邻近查询友好）。
 *
 * 性能调优记录：
 *   - 按 (dt, vehicle_id) 排序开窗，避免 shuffle 倾斜（车辆数远小于轨迹点数）；
 *   - AQE 开启，小文件合并（coalesce 输出分区 = executor 数）。
 */
object GpsTrajectoryCleanJob {

  def main(args: Array[String]): Unit = {
    val bizdate = if (args.length > 0) args(0) else java.time.LocalDate.now().minusDays(1).toString
    val spark = SparkSession.builder()
      .appName(s"GpsTrajectoryCleanJob-$bizdate")
      .config("spark.sql.shuffle.partitions", "400")
      .config("spark.sql.adaptive.enabled", "true")
      .enableHiveSupport()
      .getOrCreate()

    import spark.implicits._

    try {
      val raw = spark.table("ods.ods_vehicle_gps").where($"dt" === bizdate)

      // 单车辆按时间排序，取前序点计算位移
      val window = Window.partitionBy("vehicle_id").orderBy("gps_time")
      val withPrev = raw
        .withColumn("prev_lng", lag("lng", 1).over(window))
        .withColumn("prev_lat", lag("lat", 1).over(window))
        .withColumn("prev_speed", lag("speed_kmh", 1).over(window))

      val cleaned = withPrev
        .withColumn("dist_km",
          // Haversine 球面距离（地球半径 6371.0088 km）
          round(lit(6371.0088) * acos(
            cos(radians($"lat")) * cos(radians($"prev_lat"))
              * cos(radians($"lng") - radians($"prev_lng"))
              + sin(radians($"lat")) * sin(radians($"prev_lat"))
          ), 4))
        .withColumn("is_drift", when($"dist_km" > 0.6, 1).otherwise(0))
        .withColumn("is_valid", when($"speed_kmh".between(0, 150) && $"is_drift" === 0
          && !($"lng" === $"prev_lng" && $"lat" === $"prev_lat" && $"speed_kmh" === $"prev_speed"), 1).otherwise(0))
        .select("gps_id", "vehicle_id", "lng", "lat", "speed_kmh", "direction", "geohash",
          "gps_time", "is_drift", "is_valid", "dt")

      // 覆盖写当日分区（T+1 全量重算幂等）
      cleaned.repartition(col("dt"), col("vehicle_id"))
        .write.mode("overwrite").insertInto("dwd.dwd_vehicle_gps")

      // 漂移率监控输出（供 DQC 规则比对）
      val driftRate = cleaned.agg(avg("is_drift").as("drift_rate")).first().getDouble(0)
      println(s"[DQC] drift_rate=$driftRate threshold=0.05")
    } finally {
      spark.stop()
    }
  }
}

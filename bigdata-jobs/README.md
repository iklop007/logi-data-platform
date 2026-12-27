# 大数据作业工程（生产集群部署）

> 本工程为生产环境作业代码，与演示应用 `../server/` 中的模拟实现**同构对齐**：
> 演示环境跑的是模拟器与内存数仓，本工程是真正跑在 Hive/Spark/Flink/Kafka 集群上的作业。

## 目录

```
hive/
├── ddl/           ODS/DWD/DWS/ADS/DIM 全套建表（外部表 + 分区 + 分桶 + ORC 压缩）
└── etl/           分层加工 SQL（ods→dwd 清洗、dws→ads 应用指标）
spark/             Scala 2.12 + Spark 3.5
├── DriverProfileJob.scala        司机画像（五维评分 + 规则打标）→ ads_driver_profile
├── GpsTrajectoryCleanJob.scala   轨迹 T+1 修复清洗（Haversine 漂移检测）→ dwd_vehicle_gps
└── FeatureEngineeringJob.scala   特征工程 → feature_store（含覆盖率回写）
flink/             Java 17 + Flink 1.18
├── GpsTrajectoryStreamJob.java   轨迹实时清洗（水位线/KeyedState/超速旁路告警）
├── GeofenceStreamJob.java        电子围栏检测（Broadcast State + GeoHash 粗筛）
└── OrderStateStreamJob.java      订单状态机（非法跳转拦截 + 60s 窗口聚合）
python/
├── dqc_check.py                  数据质量巡检（五类规则，Airflow 每 5 分钟）
├── feature_analysis.py           特征分析（覆盖率/分布/PSI 漂移检测）
└── requirements.txt
```

## 构建与提交

```bash
# 构建（Spark/Flink 集群依赖 provided，产出瘦 jar）
mvn -Pspark,flink package

# Spark 提交（司机画像，示例）
spark-submit --class com.logistics.spark.DriverProfileJob \
  --master yarn --deploy-mode cluster \
  --driver-memory 2g --executor-memory 6g --executor-cores 2 --num-executors 8 \
  target/logi-data-jobs-1.0.0.jar 2026-12-27

# Flink 提交（GPS 轨迹清洗，示例）
flink run -c com.logistics.flink.GpsTrajectoryStreamJob target/logi-data-jobs-1.0.0.jar \
  --kafka.bootstrap kafka-1:9092 --topic.in ods.vehicle.gps
```

## 与演示环境的对照

| 生产 | 演示（server/） |
|---|---|
| Kafka Topic | EventBus 订阅 |
| GpsTrajectoryStreamJob | StreamJobs.GpsCleanJob |
| GeofenceStreamJob | RealtimeSimulator.checkGeofence |
| OrderStateStreamJob | StreamJobs.OrderStateJob |
| DriverProfileJob | service/ProfileService |
| FeatureEngineeringJob | service/FeatureService |
| dqc_check.py | service/DqcService |
| dws_to_ads_daily.sql | service/WarehouseService（真实聚合） |

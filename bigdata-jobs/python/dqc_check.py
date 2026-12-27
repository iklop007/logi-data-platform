#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据质量巡检（DQC）脚本 —— Airflow 每 5 分钟调度
与 server 演示环境 DqcService 规则同构，生产落地版。

规则维度：唯一性 / 完整性 / 准确性 / 一致性 / 时效性
告警通道：企业微信机器人（生产）/ stdout（演示）
"""

import sys
from datetime import datetime, timedelta

# 生产环境使用 PyHive 连接 Hive；演示环境可替换为任意 DB-API 连接
try:
    from pyhive import hive
    conn = hive.Connection(host="hive-server", port=10000, database="ods")
except ImportError:
    print("[WARN] pyhive 未安装，运行 SQLite 演示模式")
    import sqlite3
    conn = sqlite3.connect(":memory:")

RULES = [
    # (rule_id, 规则名, 目标表, 维度, SQL(返回度量值), 阈值, 比较符, 级别, 说明)
    (1, "订单主键唯一性", "ods.ods_order_info", "唯一性",
     "SELECT COUNT(*) - COUNT(DISTINCT order_id) FROM ods.ods_order_info WHERE dt='{dt}'",
     0, ">", "HIGH", "主键重复数"),
    (2, "订单宽表空值率", "dwd.dwd_order_info", "完整性",
     "SELECT SUM(CASE WHEN plate_no IS NULL OR driver_name IS NULL THEN 1 ELSE 0 END) * 1.0 / COUNT(*) "
     "FROM dwd.dwd_order_info WHERE dt='{dt}' AND status IN ('已接单','装货中','运输中','已送达')",
     0.02, ">", "MEDIUM", "已接单订单车牌/司机名空值率"),
    (3, "GPS 速度异常率", "ods.ods_vehicle_gps", "准确性",
     "SELECT SUM(CASE WHEN speed_kmh < 0 OR speed_kmh > 150 THEN 1 ELSE 0 END) * 1.0 / COUNT(*) "
     "FROM ods.ods_vehicle_gps WHERE dt='{dt}'",
     0.01, ">", "HIGH", "速度超出物理合理范围"),
    (4, "轨迹漂移点占比", "dwd.dwd_vehicle_gps", "准确性",
     "SELECT SUM(is_drift) * 1.0 / COUNT(*) FROM dwd.dwd_vehicle_gps WHERE dt='{dt}'",
     0.05, ">", "MEDIUM", "GPS 定位漂移点比例"),
    (5, "订单金额合理性", "dwd.dwd_order_info", "准确性",
     "SELECT COUNT(*) FROM dwd.dwd_order_info WHERE dt='{dt}' AND amount NOT BETWEEN 0 AND 50000",
     0, ">", "HIGH", "金额越界记录数"),
    (6, "订单状态合法性", "dwd.dwd_order_info", "一致性",
     "SELECT COUNT(*) FROM dwd.dwd_order_info WHERE dt='{dt}' AND status NOT IN "
     "('待接单','已接单','装货中','运输中','已送达','调度失败')",
     0, ">", "MEDIUM", "非法状态记录数"),
    (7, "调度时效 SLA", "dwd.dwd_order_info", "时效性",
     "SELECT COUNT(*) FROM dwd.dwd_order_info WHERE dt='{dt}' AND status='待接单' "
     "AND unix_timestamp() - unix_timestamp(create_ts) > 60",
     0, ">", "HIGH", "待接单超 60 秒订单数（运力紧张预警）"),
    (8, "冷链履约时效", "dwd.dwd_order_info", "时效性",
     "SELECT COUNT(*) FROM dwd.dwd_order_info WHERE dt='{dt}' AND cargo_type='冷链' "
     "AND status='已送达' AND fulfill_min > 240",
     0, ">", "MEDIUM", "冷链订单超时履约数"),
]


def send_alert(rule, metric, dt):
    """生产环境对接企业微信机器人：webhook 推送"""
    msg = f"[DQC·{rule[4]}] 规则【{rule[1]}】不通过：{rule[8]}，度量值={metric}，阈值={rule[5]}（{dt}）"
    print(msg, file=sys.stderr)


def run_dqc(dt: str = None):
    dt = dt or (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
    passed, failed = 0, 0
    for r in RULES:
        sql = r[4].format(dt=dt)
        try:
            cur = conn.cursor()
            cur.execute(sql)
            metric = float(cur.fetchone()[0] or 0)
        except Exception as e:
            print(f"[ERROR] 规则{r[0]} 执行失败: {e}", file=sys.stderr)
            failed += 1
            continue

        is_fail = (metric > r[5]) if r[6] == ">" else (metric < r[5])
        if is_fail:
            failed += 1
            send_alert(r, metric, dt)
        else:
            passed += 1
        # 结果落库 dqc_result（生产为 Hive 追加分区）
        print(f"[DQC] {r[1]}: metric={metric:.4f} threshold={r[5]} -> {'FAIL' if is_fail else 'PASS'}")
    print(f"[DQC] 巡检完成: {passed} 通过 / {failed} 未通过 ({dt})")
    return passed, failed


if __name__ == "__main__":
    bizdate = sys.argv[1] if len(sys.argv) > 1 else None
    run_dqc(bizdate)

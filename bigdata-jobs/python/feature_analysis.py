#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
特征数据分析脚本 —— 面向算法团队协作
从特征库拉取样本，产出：覆盖率 / 缺失率 / 分布摘要 / 相关性矩阵 / 漂移检测(PSI)

与算法团队协作约定（见 docs/05-调度匹配算法设计.md）：
  1. 特征统一由特征库（feature_store）出口，算法侧不直接查数仓明细；
  2. 每次迭代输出 PSI 报告，特征漂移 > 0.25 触发重新评估；
  3. 模型上线需附带特征覆盖率报告（本脚本产出）。
"""

import argparse
import sqlite3
from collections import defaultdict
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

try:
    from scipy.stats import pearsonr
except ImportError:
    pearsonr = None


def load_features(engine_url: str, feature_group: str, days: int = 7) -> pd.DataFrame:
    """生产环境替换为 Presto/Hive 查询；演示用 SQLite 占位。"""
    conn = sqlite3.connect(engine_url)
    df = pd.read_sql_query(
        "SELECT * FROM feature_daily "
        "WHERE feature_group = ? AND dt >= date('now', ?) ORDER BY dt",
        conn, params=(feature_group, f"-{days} days"))
    conn.close()
    return df


def coverage_report(df: pd.DataFrame) -> pd.DataFrame:
    """特征覆盖率：非空样本 / 总样本（特征库健康度核心指标）"""
    total = len(df)
    report = []
    for col in df.columns:
        if col.startswith("f_"):
            non_null = df[col].notna().sum()
            report.append({
                "feature": col,
                "coverage": round(non_null / total, 4),
                "missing": total - non_null,
                "dtype": str(df[col].dtype),
            })
    return pd.DataFrame(report).sort_values("coverage")


def psi(expected: pd.Series, actual: pd.Series, bins: int = 10) -> float:
    """PSI 特征漂移检测：<0.1 稳定 / 0.1~0.25 关注 / >0.25 需重新评估"""
    eps = 1e-6
    exp_pct = np.histogram(expected.dropna(), bins=bins)[0] / len(expected.dropna()) + eps
    act_pct = np.histogram(actual.dropna(), bins=bins)[0] / len(actual.dropna()) + eps
    return float(np.sum((act_pct - exp_pct) * np.log(act_pct / exp_pct)))


def main():
    parser = argparse.ArgumentParser(description="特征工程分析报告")
    parser.add_argument("--group", default="driver", choices=["driver", "vehicle", "spatial"],
                        help="特征分组")
    parser.add_argument("--engine", default=":memory:", help="特征库连接(生产为 hive/presto)")
    args = parser.parse_args()

    df = load_features(args.engine, args.group)
    if df.empty:
        print("[FEATURE] 无样本数据，请检查特征回填任务（Spark FeatureEngineeringJob）")
        return

    cov = coverage_report(df)
    print(f"\n===== 特征覆盖率报告 [{args.group}] 样本 {len(df)} 条 =====")
    print(cov.to_string(index=False))

    low = cov[cov.coverage < 0.9]
    if len(low):
        print(f"\n[WARN] 低覆盖率特征（<90%，建议排查上游任务）: {low.feature.tolist()}")

    # 数值特征分布摘要
    num_cols = df.select_dtypes(include=[np.number]).columns.tolist()
    if num_cols:
        print(f"\n===== 数值特征分布摘要 =====")
        print(df[num_cols].describe().round(3).to_string())

    # 漂移检测：近 1 日 vs 前 6 日
    if "dt" in df.columns and len(df.dt.unique()) >= 2:
        dates = sorted(df.dt.unique())
        recent, baseline = df[df.dt == dates[-1]], df[df.dt.isin(dates[:-1])]
        print(f"\n===== 特征漂移 PSI（{dates[-1]} vs 前序） =====")
        for col in num_cols:
            if col.startswith("f_") and len(recent) > 20 and len(baseline) > 20:
                v = psi(baseline[col], recent[col])
                flag = "⚠ 需重新评估" if v > 0.25 else ("关注" if v > 0.1 else "稳定")
                print(f"  {col:<32} PSI={v:.4f}  [{flag}]")

    # 相关性（司机特征：五维评分间应有适度区分度）
    if pearsonr is not None and len(num_cols) > 1:
        corr = df[num_cols].corr()
        print(f"\n===== 相关性矩阵（|r|>0.8 高相关，建议合并或降维） =====")
        print(corr.round(2).to_string())


if __name__ == "__main__":
    main()

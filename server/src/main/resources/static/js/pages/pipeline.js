/* 实时链路页：Kafka Topic 速率 / Flink 算子 / 水位线 / 窗口聚合 / 链路架构 */

import { get, poll, stopGroup } from '../api.js';
import { C } from '../theme.js';
import { badge, esc, fmtNum, initChart, kpiCard } from '../ui.js';

const GROUP = 'pipeline';
let rateChart;

const TOPIC_COLORS = { 'ods.vehicle.gps': C.blue, 'ods.order.event': C.yellow, 'ods.geofence.event': C.green, 'alert.event': C.red };

export function mount() {
    if (!rateChart) rateChart = initChart(document.getElementById('pl-rates'));
    buildArch();
    poll(GROUP, 'metrics', loadMetrics, 3000);
    poll(GROUP, 'windows', loadWindows, 10000);
}

export function unmount() {
    stopGroup(GROUP);
}

/* ---------------------------- 架构示意（静态） ---------------------------- */

function buildArch() {
    const cols = [
        { name: '数据源', nodes: [['车联网 GPS', 'blue'], ['调度系统', 'yellow'], ['司机 APP', 'green'], ['货源系统', 'blue']] },
        { name: 'Kafka', nodes: [['车辆GPS流', 'blue'], ['订单状态流', 'yellow'], ['围栏事件流', 'green'], ['告警流', 'red']] },
        { name: 'Flink 实时作业', nodes: [['轨迹清洗', 'blue'], ['漂移/超速/围栏', 'yellow'], ['订单状态机', 'green'], ['窗口聚合 10s/60s', 'blue']] },
        { name: '数仓分层', nodes: [['ODS 贴源层', 'blue'], ['DWD 明细层', 'yellow'], ['DWS 汇总层', 'green'], ['ADS 应用层', 'blue']] },
        { name: '应用', nodes: [['调度大屏', 'blue'], ['车辆监控', 'green'], ['司机画像', 'yellow'], ['智能调度', 'blue']] },
    ];
    const el = document.getElementById('pl-arch');
    el.innerHTML = cols.map((col, i) => `
        ${i > 0 ? '<div class="arch-arrow">➜</div>' : ''}
        <div class="arch-col">
            <div class="arch-col-head">${col.name}</div>
            ${col.nodes.map(([n, cls]) => `<div class="arch-node ${cls === 'red' ? 'yellow' : cls}">${n}</div>`).join('')}
        </div>`).join('');
}

/* ---------------------------- 指标 ---------------------------- */

async function loadMetrics() {
    const m = await get('/api/pipeline/metrics');
    const maxBp = Math.max(...m.operators.map((o) => o.backpressure));
    const avgLat = m.operators.reduce((s, o) => s + o.latencyMs, 0) / Math.max(1, m.operators.length);

    document.getElementById('pl-kpis').innerHTML = [
        kpiCard('⚡', 'blue', '链路总吞吐', fmtNum(m.totalRate) + ' 条/秒', 'blue',
            { text: '4 路 Topic 合计', cls: 'flat' }),
        kpiCard('🌊', 'yellow', '事件时间水位线', m.watermark, 'yellow',
            { text: '允许乱序窗口内聚合', cls: 'flat' }),
        kpiCard('⏱️', 'green', '算子平均延迟', avgLat.toFixed(1) + ' ms', 'green'),
        kpiCard('🔥', maxBp > 15 ? 'red' : 'blue', '最大反压', maxBp.toFixed(1) + '%', maxBp > 15 ? 'red' : 'blue',
            { text: maxBp > 15 ? '建议扩容并行度' : '链路健康', cls: maxBp > 15 ? 'down' : 'up' }),
    ].join('');

    // Topic 速率曲线（滑动 5 分钟）
    const names = m.topics.map((t) => t.name);
    const x = m.topics[0]?.history?.map((_, i) => i) || [];
    rateChart.setOption({
        legend: { top: 0 },
        grid: { left: 8, right: 12, top: 30, bottom: 4, containLabel: true },
        xAxis: { type: 'category', data: x, axisLabel: { show: false } },
        yAxis: { type: 'value', name: '条/秒' },
        series: m.topics.map((t) => ({
            name: t.name,
            type: 'line',
            showSymbol: false,
            data: t.history,
            lineStyle: { width: 1.6 },
            itemStyle: { color: TOPIC_COLORS[t.topic] || C.slate },
        })),
    });

    // Flink 算子表
    document.getElementById('pl-operator-wrap').innerHTML = `
        <table>
            <thead><tr><th>算子</th><th>数据源</th><th>并行度</th><th>输入/s</th><th>输出/s</th><th>延迟</th><th>反压</th><th>状态</th></tr></thead>
            <tbody>${m.operators.map((o) => `
                <tr>
                    <td><b style="color:var(--text)">${esc(o.name)}</b></td>
                    <td class="mono" style="font-size:11px">${esc(o.sourceTopic)}</td>
                    <td class="num">${o.parallelism}</td>
                    <td class="num">${fmtNum(o.recordsInRate)}</td>
                    <td class="num">${fmtNum(o.recordsOutRate)}</td>
                    <td class="num">${o.latencyMs.toFixed(1)} ms</td>
                    <td style="min-width:110px"><div class="progress ${o.backpressure > 15 ? 'red' : o.backpressure > 5 ? 'yellow' : 'green'}" style="display:inline-flex;width:70px;vertical-align:middle"><i style="width:${Math.min(100, o.backpressure)}%"></i></div>
                        <span class="mono" style="font-size:11px;margin-left:6px">${o.backpressure.toFixed(1)}%</span></td>
                    <td>${badge(o.status, 'run')}</td>
                </tr>`).join('')}</tbody>
        </table>`;

    // Topic 消费详情卡
    document.getElementById('pl-topics').innerHTML = m.topics.map((t) => `
        <div class="gov-item" style="margin-bottom:10px">
            <div class="g-head">
                <span class="g-name"><span style="color:${TOPIC_COLORS[t.topic]}">●</span> ${esc(t.name)}</span>
                ${t.lag > 0 ? badge('LAG ' + t.lag, 'yellow') : badge('健康', 'green')}
            </div>
            <div class="g-bar">
                <span style="font-size:12px;color:var(--text-2)">速率</span>
                <b class="mono" style="color:var(--blue)">${fmtNum(t.rate)} 条/s</b>
                <span style="font-size:12px;color:var(--text-2);margin-left:16px">Lag</span>
                <b class="mono" style="color:${t.lag > 0 ? 'var(--red)' : 'var(--green-strong)'}">${t.lag}</b>
            </div>
            <div class="g-detail">${esc(t.topic)} · 近 5 分钟累计 ${fmtNum(t.history.reduce((a, b) => a + b, 0))} 条</div>
        </div>`).join('');
}

/* ---------------------------- 窗口聚合 ---------------------------- */

async function loadWindows() {
    const wins = await get('/api/pipeline/windows');
    const el = document.getElementById('pl-windows');
    if (!wins.length) {
        el.innerHTML = '<div class="empty">窗口聚合输出为空（等待下一个 10s 窗口）</div>';
        return;
    }
    el.innerHTML = wins.slice().reverse().map((w) => `
        <div class="gov-item" style="margin-bottom:10px">
            <div class="g-head">
                <span class="g-name mono">⏱ ${esc(w.windowId)}</span>
                ${badge(w.aggType === 'vehicle' ? '车辆维度' : '区域维度', w.aggType === 'vehicle' ? 'blue' : 'yellow')}
            </div>
            <div style="font-size:12px;color:var(--text-2);line-height:1.9">
                ${Object.entries(w.rows).map(([k, v]) => `<div>${esc(k)} → <span class="mono">${esc(v)}</span></div>`).join('')}
            </div>
        </div>`).join('');
}

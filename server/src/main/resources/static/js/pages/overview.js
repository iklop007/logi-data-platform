/* 数据总览页：KPI 指标卡 + 趋势/分布/热度/分层/告警流 */

import { get, poll, stopGroup } from '../api.js';
import { C } from '../theme.js';
import { badge, fmtNum, fmtMoney, fmt1, initChart, kpiCard, timeOf } from '../ui.js';

const GROUP = 'overview';
let trendChart, statusChart, regionChart, fleetChart, layerChart, typeChart;

export function mount() {
    if (!trendChart) {
        trendChart = initChart(document.getElementById('ov-trend'));
        statusChart = initChart(document.getElementById('ov-status'));
        regionChart = initChart(document.getElementById('ov-region'));
        fleetChart = initChart(document.getElementById('ov-fleet'));
        layerChart = initChart(document.getElementById('ov-layers'));
        typeChart = initChart(document.getElementById('ov-types'));
    }
    poll(GROUP, 'kpi', loadKpi, 5000);
    poll(GROUP, 'alerts', loadAlerts, 8000);
    poll(GROUP, 'fleet', loadFleetRegion, 5000);
    poll(GROUP, 'trend', loadTrend, 15000);
    poll(GROUP, 'static', loadStatic, 30000);
}

export function unmount() {
    stopGroup(GROUP);
}

/* ---------------------------- KPI ---------------------------- */

async function loadKpi() {
    const k = await get('/api/overview/kpi');
    const delta = k.orderDelta;
    const el = document.getElementById('ov-kpis');
    el.innerHTML = [
        kpiCard('📦', 'blue', '今日订单量', fmtNum(k.todayOrders), 'blue',
            { text: `较昨日 ${delta >= 0 ? '+' : ''}${delta}`, cls: delta >= 0 ? 'up' : 'down' }),
        kpiCard('✅', 'green', '今日履约率', (k.fulfillRate * 100).toFixed(1) + '%', 'green',
            { text: `今日货值 ${fmtMoney(k.todayAmount)}`, cls: 'flat' }),
        kpiCard('🚛', 'blue', '在线车辆', `${k.onlineVehicles} / 30`, 'blue',
            { text: `其中作业中 ${k.workingVehicles} 台`, cls: 'flat' }),
        kpiCard('🛣️', 'green', '今日行驶里程', fmt1(k.todayMileage) + ' km', 'green'),
        kpiCard('⚡', 'yellow', '实时消息速率', fmtNum(k.msgRate) + ' 条/秒', 'yellow',
            { text: 'Kafka 四路 Topic 合计', cls: 'flat' }),
        kpiCard('🗄️', 'blue', '数仓任务成功率', (k.taskSuccessRate * 100).toFixed(1) + '%', 'blue'),
        kpiCard('🛡️', 'green', 'DQC 通过率', (k.dqcPassRate * 100).toFixed(1) + '%', 'green'),
        kpiCard('🔔', k.activeAlerts > 0 ? 'red' : 'green', '24h 活跃告警', fmtNum(k.activeAlerts), k.activeAlerts > 0 ? 'red' : 'green'),
    ].join('');
}

/* ---------------------------- 告警流 ---------------------------- */

async function loadAlerts() {
    const list = await get('/api/overview/alerts?limit=10');
    const el = document.getElementById('ov-alerts');
    el.innerHTML = list.map((a) => `
        <div class="alert-item">
            <span class="a-time">${timeOf(a.ts)}</span>
            ${badge(a.level)}
            <span class="a-msg">${a.message}</span>
        </div>`).join('') || '<div class="empty">暂无告警 🎉</div>';
}

/* ---------------------------- 图表 ---------------------------- */

async function loadTrend() {
    const data = await get('/api/overview/order-trend');
    trendChart.setOption({
        legend: { top: 0 },
        grid: { left: 8, right: 12, top: 34, bottom: 4, containLabel: true },
        xAxis: { type: 'category', data: data.map((d) => d.dt.slice(5)) },
        yAxis: { type: 'value' },
        series: [
            { name: '订单量', type: 'line', data: data.map((d) => d.orders), itemStyle: { color: C.blue }, areaStyle: { color: 'rgba(37,99,235,.08)' } },
            { name: '履约量', type: 'line', data: data.map((d) => d.fulfilled), itemStyle: { color: C.green } },
            { name: '准时量', type: 'line', data: data.map((d) => d.ontime), itemStyle: { color: C.yellow } },
        ],
    });
}

async function loadStatic() {
    const [status, layers, types] = await Promise.all([
        get('/api/overview/order-status'),
        get('/api/overview/layer-stats'),
        get('/api/overview/vehicle-types'),
    ]);
    const statusColors = {
        '待接单': C.yellow, '已接单': C.blue, '装货中': '#EAB308',
        '运输中': C.green, '已送达': C.greenStrong, '调度失败': C.red,
    };
    statusChart.setOption({
        legend: { top: 0 },
        tooltip: { trigger: 'item', formatter: '{b}: {c} ({d}%)' },
        series: [{
            type: 'pie',
            radius: ['42%', '68%'],
            center: ['50%', '56%'],
            label: { formatter: '{b}\n{c}' },
            data: status.map((s) => ({ name: s.name, value: s.value, itemStyle: { color: statusColors[s.name] || C.slate } })),
        }],
    });

    const order = ['dim', 'ods', 'dwd', 'dws', 'ads'];
    const names = { dim: '维度层', ods: '贴源层 ODS', dwd: '明细层 DWD', dws: '汇总层 DWS', ads: '应用层 ADS' };
    const sm = layers.summary;
    const smMap = Object.fromEntries(sm.map((s) => [s.layer, s.rows]));
    layerChart.setOption({
        grid: { left: 8, right: 16, top: 10, bottom: 4, containLabel: true },
        xAxis: { type: 'category', data: order.map((o) => names[o]) },
        yAxis: { type: 'value', name: '记录数' },
        series: [{
            type: 'bar',
            data: order.map((o, i) => ({
                value: smMap[o] || 0,
                itemStyle: { color: [C.blueDark, C.blueStrong, C.blue, '#60A5FA', C.green][i] },
            })),
            label: { show: true, position: 'top', fontSize: 10, color: C.slate, formatter: (p) => fmtNum(p.value) },
        }],
    });

    typeChart.setOption({
        legend: { top: 0 },
        tooltip: { trigger: 'item', formatter: '{b}: {c} ({d}%)' },
        series: [{
            type: 'pie',
            radius: ['40%', '66%'],
            center: ['50%', '56%'],
            data: types.map((t, i) => ({ name: t.name, value: t.value, itemStyle: { color: [C.blue, C.yellow, C.green, C.slateLight][i] } })),
        }],
    });
}

async function loadFleetRegion() {
    const [fleet, region] = await Promise.all([
        get('/api/overview/fleet-status'),
        get('/api/overview/region-hot'),
    ]);
    const fleetColors = { '空闲': C.blue, '运输中': C.green, '装货中': C.yellow, '休息': C.slate, '离线': '#CBD5E1' };
    fleetChart.setOption({
        legend: { top: 0 },
        tooltip: { trigger: 'item', formatter: '{b}: {c} 台' },
        series: [{
            type: 'pie',
            radius: ['40%', '66%'],
            center: ['50%', '56%'],
            data: fleet.map((f) => ({ name: f.name, value: f.value, itemStyle: { color: fleetColors[f.name] || C.slate } })),
        }],
    });

    regionChart.setOption({
        grid: { left: 8, right: 40, top: 10, bottom: 4, containLabel: true },
        xAxis: { type: 'value', name: '热度分' },
        yAxis: { type: 'category', data: region.map((r) => r.regionName).reverse() },
        series: [{
            type: 'bar',
            data: region.map((r) => ({
                value: Number(Number(r.hotScore).toFixed(1)),
                itemStyle: { color: C.blue },
            })).reverse(),
            label: { show: true, position: 'right', fontSize: 11, color: C.slate,
                formatter: (p) => `${fmt1(p.value)} 分` },
        }],
        tooltip: {
            trigger: 'item',
            formatter: (p) => {
                const r = region[region.length - 1 - p.dataIndex];
                return `${r.regionName}<br>热度分: ${p.value}<br>今日货源: ${r.todayCargo} 单 / ${fmt1(r.todayWeight)} 吨`;
            },
        },
    });
}

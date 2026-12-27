/* 司机画像页：五维雷达 + 标签体系 + 7 日行为趋势 */

import { get, poll, stopGroup } from '../api.js';
import { C, TAG_CLASS } from '../theme.js';
import { badge, esc, fmt1, initChart, tableHtml } from '../ui.js';

const GROUP = 'drivers';
let radarChart, tagChart, levelChart, trendChart;
let drivers = [];
let selectedId = null;

export function mount() {
    if (!tagChart) {
        tagChart = initChart(document.getElementById('drv-tags'));
        levelChart = initChart(document.getElementById('drv-levels'));
    }
    poll(GROUP, 'list', loadList, 30000);
    poll(GROUP, 'tags', loadTagStats, 60000);
}

export function unmount() {
    stopGroup(GROUP);
}

async function loadList() {
    drivers = await get('/api/drivers');
    const wrap = document.getElementById('drv-table-wrap');
    wrap.innerHTML = tableHtml(
        [
            { k: 'driverName', label: '司机' },
            { k: 'levelName', label: '等级' },
            { k: 'score', label: '综合评分', align: 'right' },
            { k: 'specialty', label: '专长' },
            { k: 'rating', label: '货主评分', align: 'right' },
            { k: 'status', label: '状态' },
            { k: 'todayOrders', label: '今日单量', align: 'right' },
            { k: 'todayMileageKm', label: '今日里程', align: 'right' },
        ],
        drivers,
        (d) => `
            <td><b style="color:var(--text)">${esc(d.driverName)}</b></td>
            <td>${badge(d.levelName)}</td>
            <td class="num" style="font-weight:700;color:${d.score >= 90 ? 'var(--green-strong)' : d.score >= 80 ? 'var(--blue)' : 'var(--text-2)'}">${d.score ?? '-'}</td>
            <td>${esc(d.specialty)}</td>
            <td class="num">${d.rating}</td>
            <td>${badge(d.status)}</td>
            <td class="num">${d.todayOrders}</td>
            <td class="num">${fmt1(d.todayMileageKm)}</td>`,
    );
    wrap.querySelectorAll('tbody tr').forEach((tr) => {
        const d = drivers[Number(tr.dataset.i)];
        if (d.driverId === selectedId) tr.classList.add('selected');
        tr.addEventListener('click', () => selectDriver(d.driverId));
    });
    if (selectedId == null && drivers.length) selectDriver(drivers[0].driverId);
}

async function selectDriver(id) {
    selectedId = id;
    loadList().catch(() => {});
    document.getElementById('drv-empty').style.display = 'none';
    document.getElementById('drv-detail').style.display = '';
    const detail = await get(`/api/drivers/${id}`);
    const p = detail.profile;

    // 头部信息
    const d = drivers.find((x) => x.driverId === id) || {};
    const tagsHtml = detail.tags.map((t) =>
        `<span class="tag ${TAG_CLASS[t.tagType] || 'slate'}" title="${esc(t.tagValue)}">${esc(t.tagName)}</span>`).join('');

    let trendDiv = document.getElementById('drv-trend');
    if (!trendDiv) {
        document.getElementById('drv-detail').innerHTML = `
            <div class="drv-info" id="drv-head"></div>
            <div id="drv-tags-box" style="margin:6px 0 10px"></div>
            <div id="drv-radar" style="height:230px"></div>
            <div style="margin-top:10px;font-weight:700;font-size:13px">近 7 日行为趋势</div>
            <div id="drv-trend" style="height:150px"></div>`;
        radarChart = initChart(document.getElementById('drv-radar'));
        trendChart = initChart(document.getElementById('drv-trend'));
    }
    document.getElementById('drv-head').innerHTML = `
        <div class="drv-avatar">${esc(p.driverName).slice(0, 1)}</div>
        <div style="flex:1">
            <div style="font-size:16px;font-weight:700">${esc(p.driverName)} ${badge(p.levelName ?? d.levelName)}</div>
            <div style="font-size:12px;color:var(--text-3);margin-top:3px">
                综合评分 <b style="color:var(--blue);font-family:var(--mono)">${p.score}</b>
                · 驾龄 ${p.workYears} 年 · 专长 ${esc(p.specialty)} · 货主评分 ${p.rating}
            </div>
        </div>`;
    document.getElementById('drv-tags-box').innerHTML = tagsHtml || '<span class="empty">暂无标签</span>';

    // 五维雷达
    radarChart.setOption({
        radar: {
            indicator: [
                { name: '准点', max: 100 }, { name: '安全', max: 100 }, { name: '服务', max: 100 },
                { name: '效率', max: 100 }, { name: '活跃', max: 100 }, { name: '疲劳度', max: 100 },
            ],
            radius: '62%',
            axisName: { color: C.slate, fontSize: 11 },
            splitArea: { areaStyle: { color: ['#fff', C.bg] } },
            splitLine: { lineStyle: { color: C.border } },
            axisLine: { lineStyle: { color: C.border } },
        },
        series: [{
            type: 'radar',
            data: [{
                value: [p.ontimeScore, p.safetyScore, p.serviceScore, p.efficiencyScore, p.activeScore, p.fatigueScore],
                name: p.driverName,
                areaStyle: { color: 'rgba(37,99,235,.22)' },
                lineStyle: { color: C.blue, width: 2 },
                itemStyle: { color: C.blue },
            }],
        }],
    });

    // 7 日趋势
    const t = detail.trend7d;
    trendChart.setOption({
        legend: { top: 0, data: ['订单量', '准点率%'] },
        grid: { left: 8, right: 44, top: 30, bottom: 4, containLabel: true },
        xAxis: { type: 'category', data: t.map((x) => x.dt.slice(5)) },
        yAxis: [
            { type: 'value', name: '单' },
            { type: 'value', name: '%', max: 100, min: 0, splitLine: { show: false } },
        ],
        series: [
            { name: '订单量', type: 'bar', data: t.map((x) => x.orderCnt), itemStyle: { color: C.blue } },
            { name: '准点率%', type: 'line', yAxisIndex: 1, data: t.map((x) => x.ontimeRate), itemStyle: { color: C.green } },
        ],
    });
}

async function loadTagStats() {
    const [tags, levels] = await Promise.all([
        get('/api/drivers/tags/distribution'),
        get('/api/drivers'),
    ]);
    tagChart.setOption({
        grid: { left: 8, right: 30, top: 10, bottom: 4, containLabel: true },
        xAxis: { type: 'value' },
        yAxis: { type: 'category', data: tags.map((t) => t.name).reverse() },
        series: [{
            type: 'bar',
            data: tags.map((t) => ({
                value: t.value,
                itemStyle: { color: TAG_CLASS[t.tagType] === 'yellow' ? C.yellow : TAG_CLASS[t.tagType] === 'green' ? C.green : C.blue },
            })).reverse(),
            label: { show: true, position: 'right', fontSize: 11, color: C.slate },
        }],
    });

    const cnt = { '初级': 0, '熟练': 0, '资深': 0, '金牌': 0 };
    levels.forEach((d) => { if (d.levelName) cnt[d.levelName] = (cnt[d.levelName] || 0) + 1; });
    levelChart.setOption({
        legend: { top: 0 },
        tooltip: { trigger: 'item', formatter: '{b}: {c} 人 ({d}%)' },
        series: [{
            type: 'pie',
            radius: ['40%', '66%'],
            center: ['50%', '56%'],
            data: Object.entries(cnt).map(([k, v], i) => ({
                name: k, value: v,
                itemStyle: { color: [C.slateLight, C.blue, C.yellow, C.green][i] },
            })),
        }],
    });
}

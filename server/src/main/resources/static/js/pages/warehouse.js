/* 数仓与数据质量页：血缘 / ETL 调度 / DQC / 特征工程 / 数据治理 */

import { get, poll, stopGroup } from '../api.js';
import { C } from '../theme.js';
import { badge, esc, fmtNum, initChart, kpiCard, tableHtml } from '../ui.js';

const GROUP = 'warehouse';
let lineageChart, durationChart, layerChart;
let featCategory = 'driver';

const LAYER_COLORS = { src: C.slateLight, ods: '#93C5FD', dwd: C.blue, dws: C.blueStrong, ads: C.green, app: C.yellow };

export function mount() {
    if (!lineageChart) {
        lineageChart = initChart(document.getElementById('wh-lineage'));
        durationChart = initChart(document.getElementById('wh-duration'));
        layerChart = initChart(document.getElementById('wh-layers'));
    }
    document.getElementById('feat-tabs').addEventListener('click', (e) => {
        const chip = e.target.closest('.chip');
        if (!chip) return;
        featCategory = chip.dataset.c;
        document.querySelectorAll('#feat-tabs .chip').forEach((c) => c.classList.toggle('active', c === chip));
        loadFeatSamples();
    });

    poll(GROUP, 'tasks', loadTasks, 5000);
    poll(GROUP, 'lineage', loadLineage, 60000);
    poll(GROUP, 'layers', loadLayers, 15000);
    poll(GROUP, 'dqc', loadDqc, 15000);
    poll(GROUP, 'feat', loadFeatures, 30000);
    poll(GROUP, 'gov', loadGovernance, 60000);
    poll(GROUP, 'duration', loadDuration, 30000);
}

export function unmount() {
    stopGroup(GROUP);
}

/* ---------------------------- 血缘图 ---------------------------- */

async function loadLineage() {
    const g = await get('/api/warehouse/lineage');
    const nodes = g.nodes.map((n) => ({
        id: n.id,
        name: n.id,
        x: 30 + n.x * 230,
        y: 40 + (n.y + 0.5) * (330 / n.n),
        symbolSize: n.layer === 'src' || n.layer === 'app' ? 12 : 16,
        itemStyle: { color: LAYER_COLORS[n.layer] || C.slate },
        label: { show: true, fontSize: 11, color: C.text2, position: 'right' },
    }));
    const edges = g.edges.map((e) => ({ source: e.from, target: e.to, lineStyle: { color: '#CBD5E1', width: 1.2, curveness: 0.12 } }));
    lineageChart.setOption({
        xAxis: { show: false, min: 0, max: 1250 },
        yAxis: { show: false, min: 0, max: 380 },
        series: [{
            type: 'graph', layout: 'none', data: nodes, links: edges,
            roam: false, edgeSymbol: ['none', 'arrow'], edgeSymbolSize: 6,
        }],
    });
}

/* ---------------------------- ETL 任务 ---------------------------- */

async function loadTasks() {
    const tasks = await get('/api/warehouse/tasks');
    document.getElementById('wh-task-wrap').innerHTML = tableHtml(
        [
            { k: 'taskName', label: '任务' },
            { k: 'layer', label: '分层' },
            { k: 'engine', label: '引擎' },
            { k: 'status', label: '状态' },
            { k: 'lastDurationMs', label: '耗时(ms)', align: 'right' },
            { k: 'rowsAffected', label: '影响行数', align: 'right' },
            { k: 'retryCnt', label: '重试', align: 'right' },
        ],
        tasks,
        (t) => `
            <td><b style="color:var(--text)">${esc(t.taskName)}</b><br><span class="mono" style="font-size:10px;color:var(--text-3)">${esc(t.scheduleCron)}</span></td>
            <td>${badge(t.layer, '')}</td>
            <td>${esc(t.engine)}</td>
            <td>${badge(t.status, t.status === 'RUNNING' ? 'run' : '')}</td>
            <td class="num">${fmtNum(t.lastDurationMs)}</td>
            <td class="num">${fmtNum(t.rowsAffected)}</td>
            <td class="num" style="color:${t.retryCnt > 0 ? 'var(--yellow-strong)' : 'inherit'}">${t.retryCnt}</td>`,
    );
}

async function loadDuration() {
    const tasks = await get('/api/warehouse/duration-trend');
    durationChart.setOption({
        legend: { top: 0 },
        grid: { left: 8, right: 12, top: 30, bottom: 4, containLabel: true },
        xAxis: { type: 'category', data: tasks.map((t) => t.taskName.split(' ')[0]), axisLabel: { rotate: 35, fontSize: 10 } },
        yAxis: { type: 'value', name: 'ms' },
        series: [
            { name: '平均耗时', type: 'bar', data: tasks.map((t) => t.avgDurationMs), itemStyle: { color: C.blueMid } },
            { name: '最近耗时', type: 'bar', data: tasks.map((t) => t.lastDurationMs), itemStyle: { color: C.blue } },
        ],
        tooltip: { trigger: 'axis' },
    });
}

async function loadLayers() {
    const s = await get('/api/warehouse/layer-stats');
    const names = { dim: '维度层', ods: '贴源层', dwd: '明细层', dws: '汇总层', ads: '应用层' };
    const order = ['dim', 'ods', 'dwd', 'dws', 'ads'];
    const m = Object.fromEntries(s.summary.map((x) => [x.layer, x.rows]));
    layerChart.setOption({
        grid: { left: 8, right: 16, top: 10, bottom: 4, containLabel: true },
        xAxis: { type: 'category', data: order.map((o) => names[o]) },
        yAxis: { type: 'value', name: '记录数' },
        series: [{
            type: 'bar',
            data: order.map((o, i) => ({ value: m[o] || 0, itemStyle: { color: [C.blueDark, '#60A5FA', C.blue, C.blueStrong, C.green][i] } })),
            label: { show: true, position: 'top', fontSize: 10, color: C.slate, formatter: (p) => fmtNum(p.value) },
        }],
    });
}

/* ---------------------------- DQC ---------------------------- */

async function loadDqc() {
    const [summary, rules, results] = await Promise.all([
        get('/api/dqc/summary'),
        get('/api/dqc/rules'),
        get('/api/dqc/results'),
    ]);
    const fail = summary.fail || 0;
    document.getElementById('dqc-kpis').innerHTML = [
        kpiCard('🛡️', fail > 0 ? 'red' : 'green', '近 24h 通过率', (summary.passRate * 100).toFixed(1) + '%', fail > 0 ? 'red' : 'green',
            { text: `${summary.pass} 通过 / ${summary.total} 次检查`, cls: 'flat' }),
        kpiCard('❌', fail > 0 ? 'red' : 'green', '未通过检查', fmtNum(fail), fail > 0 ? 'red' : 'green'),
        kpiCard('📋', 'blue', '启用规则数', fmtNum(rules.filter((r) => r.enabled).length), 'blue',
            { text: '五类质量维度', cls: 'flat' }),
        kpiCard('🔍', 'yellow', '最近巡检', results.length ? results[0].checkTs.slice(11, 19) : '-', 'yellow',
            { text: '每 60 秒一轮', cls: 'flat' }),
    ].join('');

    document.getElementById('dqc-rule-wrap').innerHTML = tableHtml(
        [
            { k: 'ruleName', label: '规则' },
            { k: 'targetTable', label: '目标表' },
            { k: 'ruleType', label: '维度' },
            { k: 'severity', label: '级别' },
            { k: 'description', label: '说明' },
        ],
        rules,
        (r) => `
            <td><b style="color:var(--text)">${esc(r.ruleName)}</b><br><span class="mono" style="font-size:10px;color:var(--text-3)">${esc(r.expr)}</span></td>
            <td class="mono">${esc(r.targetTable)}</td>
            <td>${badge(r.ruleType, 'blue')}</td>
            <td>${badge(r.severity)}</td>
            <td style="white-space:normal;min-width:160px;font-size:12px">${esc(r.description)}</td>`,
    );

    document.getElementById('dqc-result-wrap').innerHTML = tableHtml(
        [
            { k: 'checkTs', label: '时间' },
            { k: 'ruleName', label: '规则' },
            { k: 'status', label: '结果' },
            { k: 'metricValue', label: '度量值', align: 'right' },
            { k: 'threshold', label: '阈值', align: 'right' },
            { k: 'alertMsg', label: '说明' },
        ],
        results.slice(0, 30),
        (r) => `
            <td class="mono" style="font-size:11px">${r.checkTs.slice(5, 19)}</td>
            <td>${esc(r.ruleName)}</td>
            <td>${badge(r.status)}</td>
            <td class="num">${typeof r.metricValue === 'number' ? r.metricValue.toFixed(4) : r.metricValue}</td>
            <td class="num">${r.threshold}</td>
            <td style="font-size:12px">${esc(r.alertMsg)}</td>`,
    );
}

/* ---------------------------- 特征工程 ---------------------------- */

async function loadFeatures() {
    const cat = await get('/api/features/catalog');
    document.getElementById('feat-table-wrap').innerHTML = tableHtml(
        [
            { k: 'featureName', label: '特征' },
            { k: 'category', label: '类别' },
            { k: 'sourceTables', label: '血缘来源' },
            { k: 'computeJob', label: '计算作业' },
            { k: 'updateFreq', label: '更新频率' },
            { k: 'coverage', label: '覆盖率' },
        ],
        cat.features,
        (f) => `
            <td><b style="color:var(--text)">${esc(f.featureName)}</b><br><span style="font-size:11px;color:var(--text-3)">${esc(f.description)}</span></td>
            <td>${badge(f.category, f.category === '司机' ? 'blue' : f.category === '车辆' ? 'green' : f.category === '时空' ? 'yellow' : 'slate')}</td>
            <td class="mono" style="font-size:11px">${esc(f.sourceTables)}</td>
            <td class="mono" style="font-size:11px">${esc(f.computeJob)}</td>
            <td>${esc(f.updateFreq)}</td>
            <td style="min-width:120px"><div class="progress ${f.coverage >= 0.95 ? 'green' : f.coverage >= 0.9 ? 'yellow' : 'red'}" style="display:inline-flex;width:70px;vertical-align:middle"><i style="width:${f.coverage * 100}%"></i></div>
                <span class="mono" style="font-size:11px;margin-left:6px">${(f.coverage * 100).toFixed(0)}%</span></td>`,
    );
    loadFeatSamples();
}

async function loadFeatSamples() {
    const s = await get(`/api/features/samples?category=${featCategory}`);
    document.getElementById('feat-sample-wrap').innerHTML = tableHtml(
        s.columns.map((c) => ({ k: c, label: c })),
        s.rows,
        (r) => s.columns.map((c) => {
            const v = r[c];
            if (c === 'tags') return `<td style="font-size:11px;white-space:normal;max-width:220px">${esc(v)}</td>`;
            if (typeof v === 'number') return `<td class="num">${Number(v).toFixed ? Number(v).toFixed(1) : v}</td>`;
            return `<td>${esc(v ?? '-')}</td>`;
        }).join(''),
    );
}

/* ---------------------------- 数据治理 ---------------------------- */

async function loadGovernance() {
    const items = await get('/api/governance/items');
    document.getElementById('gov-grid').innerHTML = items.map((g) => `
        <div class="gov-item">
            <div class="g-head">
                <span class="g-name">${esc(g.itemName)}</span>
                ${badge(g.status)}
            </div>
            <div class="g-bar">
                <div class="progress ${g.status === '已完成' ? 'green' : g.status === '治理中' ? 'blue' : 'yellow'}">
                    <i style="width:${g.progress}%"></i>
                </div>
                <span class="g-pct">${g.progress}%</span>
            </div>
            <div class="g-detail">${esc(g.detail)} · 负责人 ${esc(g.owner)}</div>
        </div>`).join('');
}

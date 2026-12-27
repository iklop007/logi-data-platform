/* 货源与订单页：货源池（智能调度交互）/ 订单列表 / 派单记录 */

import { get, poll, post, stopGroup } from '../api.js';
import { C } from '../theme.js';
import { badge, closeModal, dateTimeOf, esc, fmt1, fmtMoney, openModal, scoreBars, tableHtml, toast } from '../ui.js';

const GROUP = 'orders';
let cargos = [];
let orderFilter = '';
let dispatchCargoId = null;

export function mount() {
    // Tab 切换
    document.getElementById('order-tabs').addEventListener('click', (e) => {
        const tab = e.target.closest('.tab');
        if (!tab) return;
        document.querySelectorAll('#order-tabs .tab').forEach((t) => t.classList.toggle('active', t === tab));
        document.querySelectorAll('.tab-pane').forEach((p) => p.classList.toggle('active', p.id === `tab-${tab.dataset.tab}`));
    });
    // 订单状态筛选
    document.getElementById('order-filter').addEventListener('click', (e) => {
        const chip = e.target.closest('.chip');
        if (!chip) return;
        orderFilter = chip.dataset.s;
        document.querySelectorAll('#order-filter .chip').forEach((c) => c.classList.toggle('active', c === chip));
        loadOrders();
    });
    document.getElementById('btn-refresh-cargo').addEventListener('click', loadCargos);

    poll(GROUP, 'cargo', loadCargos, 8000);
    poll(GROUP, 'orders', loadOrders, 5000);
    poll(GROUP, 'dispatch', loadDispatchLogs, 15000);
}

export function unmount() {
    stopGroup(GROUP);
}

/* ---------------------------- 货源池 ---------------------------- */

async function loadCargos() {
    cargos = await get('/api/cargos');
    document.getElementById('cargo-table-wrap').innerHTML = tableHtml(
        [
            { k: 'cargoId', label: '货源ID' },
            { k: 'cargoType', label: '货型' },
            { k: 'weightT', label: '重量(吨)', align: 'right' },
            { k: 'regionName', label: '提货园区' },
            { k: 'destination', label: '目的地' },
            { k: 'amount', label: '货值', align: 'right' },
            { k: 'status', label: '状态' },
            { k: 'deadlineTs', label: '截止时间' },
            { k: '_op', label: '操作' },
        ],
        cargos,
        (c) => `
            <td class="mono">${c.cargoId}</td>
            <td>${esc(c.cargoType)}</td>
            <td class="num">${fmt1(c.weightT)}</td>
            <td>${esc(c.regionName)}</td>
            <td>${esc(c.destination)}</td>
            <td class="num">${fmtMoney(c.amount)}</td>
            <td>${badge(c.status)}</td>
            <td class="mono">${dateTimeOf(c.deadlineTs)}</td>
            <td>${c.status === '待调度'
                ? `<button class="btn btn-yellow btn-sm" data-dispatch="${c.cargoId}">⚡ 智能调度</button>`
                : '<span style="color:var(--text-3)">-</span>'}</td>`,
    );
    document.querySelectorAll('#cargo-table-wrap [data-dispatch]').forEach((btn) => {
        btn.addEventListener('click', () => openDispatchModal(Number(btn.dataset.dispatch)));
    });
}

/* ---------------------------- 智能调度弹窗 ---------------------------- */

async function openDispatchModal(cargoId) {
    const cargo = cargos.find((c) => c.cargoId === cargoId);
    dispatchCargoId = cargoId;
    const preview = await post(`/api/dispatch/preview/${cargoId}`);
    const cands = preview.candidates;
    const w = preview.weights;
    if (!cands.length) {
        openModal('智能调度 · 无可派车辆', `
            <div class="empty">当前无空闲且载重满足的车辆（运力不足）<br>订单将进入排队队列，超时触发调度 SLA 告警</div>`, '知道了', null);
        return;
    }
    const rows = cands.map((c, i) => `
        <tr ${i === 0 ? 'style="background:var(--green-soft)"' : ''}>
            <td>${i === 0 ? '🥇' : i + 1}</td>
            <td><b class="mono" style="color:var(--blue-strong)">${esc(c.plateNo)}</b></td>
            <td>${esc(c.driverName)} ${badge(c.driverLevel)}</td>
            <td class="num">${fmt1(c.capacityT)}</td>
            <td class="num">${fmt1(c.distKm)}</td>
            <td class="num">${c.etaMin}</td>
            <td class="num" style="font-weight:800;color:${i === 0 ? 'var(--green-strong)' : 'var(--text-2)'}">${c.score.toFixed(3)}</td>
        </tr>`).join('');
    const best = cands[0];
    openModal(`智能调度 · 货源 #${cargoId}（${esc(cargo.cargoType)} ${fmt1(cargo.weightT)} 吨）`, `
        <div style="font-size:12px;color:var(--text-3);margin-bottom:10px">
            打分模型：score = <b>${w.dist}</b>×距离分 + <b>${w.load}</b>×载重分 + <b>${w.driver}</b>×司机画像分 + <b>${w.eta}</b>×ETA分
            （特征血缘：dispatch_log，供算法团队权重迭代）
        </div>
        <div class="table-wrap" style="max-height:280px">
            <table>
                <thead><tr>
                    <th>#</th><th>车辆</th><th>司机</th><th>载重(t)</th><th>距离(km)</th><th>ETA(分)</th><th>综合分</th>
                </tr></thead>
                <tbody>${rows}</tbody>
            </table>
        </div>
        <div style="margin-top:14px;font-weight:700;font-size:13px">🥇 最优候选 ${esc(best.plateNo)} · 特征分解</div>
        ${scoreBars([
            ['距离分', best.distScore, C.blue],
            ['载重分', best.loadScore, C.green],
            ['司机分', best.driverScore, C.yellow],
            ['ETA分', best.etaScore, C.blue],
        ])}`,
        `🚛 确认派单 · ${best.plateNo}`,
        () => confirmDispatch(cargoId, best.vehicleId));
}

async function confirmDispatch(cargoId, vehicleId) {
    try {
        const r = await post(`/api/dispatch/execute/${cargoId}/${vehicleId}`);
        closeModal();
        toast(`派单成功：订单 ${r.orderId} → 车辆 ${r.match.plateNo}（综合分 ${r.match.score.toFixed(3)}）`, 'green');
        await Promise.all([loadCargos(), loadOrders(), loadDispatchLogs()]);
    } catch (e) {
        toast(e.message, 'red');
    }
}

/* ---------------------------- 订单列表 ---------------------------- */

async function loadOrders() {
    const orders = await get(`/api/orders?status=${orderFilter}&limit=120`);
    document.getElementById('order-table-wrap').innerHTML = tableHtml(
        [
            { k: 'orderId', label: '订单号' },
            { k: 'regionName', label: '园区' },
            { k: 'cargoType', label: '货型' },
            { k: 'weightT', label: '重量(吨)', align: 'right' },
            { k: 'amount', label: '货值', align: 'right' },
            { k: 'status', label: '状态' },
            { k: 'vehicleId', label: '车辆' },
            { k: 'driverName', label: '司机' },
            { k: 'dispatchScore', label: '派单分', align: 'right' },
            { k: 'createTs', label: '创建时间' },
            { k: 'fulfillMin', label: '履约(分)', align: 'right' },
        ],
        orders,
        (o) => `
            <td class="mono">${o.orderId}</td>
            <td>${esc(o.regionName ?? '-')}</td>
            <td>${esc(o.cargoType)}</td>
            <td class="num">${fmt1(o.weightT)}</td>
            <td class="num">${fmtMoney(o.amount)}</td>
            <td>${badge(o.status)}</td>
            <td class="mono">${esc(o.plateNo ?? '-')}</td>
            <td>${esc(o.driverName ?? '-')}</td>
            <td class="num">${o.dispatchScore ?? '-'}</td>
            <td class="mono">${dateTimeOf(o.createTs)}</td>
            <td class="num">${o.fulfillMin ?? '-'}</td>`,
    );
}

/* ---------------------------- 派单记录 ---------------------------- */

async function loadDispatchLogs() {
    const logs = await get('/api/dispatch/recent');
    document.getElementById('dispatch-table-wrap').innerHTML = tableHtml(
        [
            { k: 'orderId', label: '订单号' },
            { k: 'plateNo', label: '车辆' },
            { k: 'driverName', label: '司机' },
            { k: 'distKm', label: '距离(km)', align: 'right' },
            { k: 'etaMin', label: 'ETA(分)', align: 'right' },
            { k: 'score', label: '综合分', align: 'right' },
            { k: 'breakdown', label: '距离/载重/司机/ETA' },
            { k: 'ts', label: '派单时间' },
        ],
        logs,
        (l) => `
            <td class="mono">${l.orderId}</td>
            <td class="mono" style="color:var(--blue-strong);font-weight:700">${esc(l.plateNo ?? '-')}</td>
            <td>${esc(l.driverName ?? '-')}</td>
            <td class="num">${fmt1(l.distKm)}</td>
            <td class="num">${l.etaMin}</td>
            <td class="num" style="font-weight:800;color:var(--blue)">${l.score.toFixed(3)}</td>
            <td class="mono" style="font-size:11px">${l.distScore.toFixed(2)} / ${l.loadScore.toFixed(2)} / ${l.driverScore.toFixed(2)} / ${l.etaScore.toFixed(2)}</td>
            <td class="mono">${dateTimeOf(l.ts)}</td>`,
    );
}

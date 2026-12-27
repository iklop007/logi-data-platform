/* 车辆监控页：Canvas 实时地图 + 车队清单 + 单车轨迹详情 */

import { get, poll, stopGroup } from '../api.js';
import { VehicleMap } from '../map.js';
import { C } from '../theme.js';
import { badge, esc, fmt1, tableHtml, timeOf } from '../ui.js';

const GROUP = 'vehicles';
let map = null;
let selectedId = null;
let allVehicles = [];
let currentFilter = '';

export function mount() {
    const canvas = document.getElementById('map-canvas');
    if (!map) {
        map = new VehicleMap(canvas, { onSelect: (id) => selectVehicle(id) });
        get('/api/map/meta').then((meta) => map.setMeta(meta));
        document.getElementById('veh-filter').addEventListener('click', (e) => {
            const chip = e.target.closest('.chip');
            if (!chip) return;
            currentFilter = chip.dataset.s;
            document.querySelectorAll('#veh-filter .chip').forEach((c) => c.classList.toggle('active', c === chip));
            renderTable();
        });
    }
    poll(GROUP, 'realtime', loadRealtime, 2000);
    poll(GROUP, 'list', loadList, 5000);
}

export function unmount() {
    stopGroup(GROUP);
}

async function loadRealtime() {
    const list = await get('/api/vehicles/realtime');
    map.update(list);
    if (selectedId) {
        const v = list.find((x) => x.vehicleId === selectedId);
        if (v) renderInfoLive(v);
    }
}

async function loadList() {
    allVehicles = await get('/api/vehicles');
    renderTable();
    if (selectedId) renderInfoFull();
}

/* ---------------------------- 车队清单 ---------------------------- */

function renderTable() {
    const rows = allVehicles.filter((v) => !currentFilter || v.status === currentFilter);
    document.getElementById('veh-table-wrap').innerHTML = tableHtml(
        [
            { k: 'plateNo', label: '车牌' },
            { k: 'typeName', label: '车型' },
            { k: 'driverName', label: '司机' },
            { k: 'status', label: '状态' },
            { k: 'speedKmh', label: '速度(km/h)', align: 'right' },
            { k: 'regionId', label: '所在园区' },
            { k: 'todayOrders', label: '今日单量', align: 'right' },
            { k: 'todayMileage', label: '今日里程(km)', align: 'right' },
            { k: 'geohash', label: 'GeoHash' },
        ],
        rows,
        (v) => `
            <td><span class="mono" style="color:var(--blue-strong);font-weight:700">${esc(v.plateNo)}</span></td>
            <td>${esc(v.typeName)}</td>
            <td>${esc(v.driverName ?? '-')}</td>
            <td>${badge(v.status)}</td>
            <td class="num">${fmt1(v.speedKmh)}</td>
            <td>${esc(v.regionName ?? '-')}</td>
            <td class="num">${v.todayOrders}</td>
            <td class="num">${fmt1(v.todayMileage)}</td>
            <td class="mono" style="color:var(--slate)">${esc(v.geohash ?? '-')}</td>`,
    );
    document.querySelectorAll('#veh-table-wrap tbody tr').forEach((tr) => {
        const v = rows[Number(tr.dataset.i)];
        if (v.vehicleId === selectedId) tr.classList.add('selected');
        tr.addEventListener('click', () => selectVehicle(v.vehicleId));
    });
}

/* ---------------------------- 单车详情 ---------------------------- */

async function selectVehicle(id) {
    selectedId = id;
    document.getElementById('veh-empty').style.display = 'none';
    document.getElementById('veh-info').style.display = '';
    renderTable();
    await Promise.all([renderInfoFull(), loadTrack()]);
}

async function loadTrack() {
    const track = await get(`/api/vehicles/${selectedId}/track`);
    map.select(selectedId, track);
    const drift = track.filter((p) => p.isDrift).length;
    const el = document.getElementById('veh-track-info');
    if (el) {
        el.innerHTML = `
            <div class="v">${track.length} 点</div>
            <div class="k">近30分钟轨迹</div>
            <div class="v" style="color:${drift > 0 ? 'var(--red)' : 'var(--green-strong)'}">${drift} 点</div>
            <div class="k">漂移点（已清洗）</div>`;
    }
}

async function renderInfoFull() {
    const [v, stats] = await Promise.all([
        allVehicles.find((x) => x.vehicleId === selectedId),
        get(`/api/vehicles/${selectedId}/stats`),
    ]);
    if (!v) return;
    const el = document.getElementById('veh-info');
    const live = allVehicles.find((x) => x.vehicleId === selectedId) || {};
    el.innerHTML = `
        <div style="display:flex;justify-content:space-between;align-items:flex-start">
            <div>
                <h3>${esc(live.driverName ?? '司机')}</h3>
                <div class="plate-big">${esc(v.plateNo)}</div>
            </div>
            ${badge(live.status || v.status)}
        </div>
        <div class="veh-meta">
            <div><div class="k">车型</div><div class="v">${esc(v.typeName)}</div></div>
            <div><div class="k">核定载重</div><div class="v">${fmt1(v.loadCapacityT)} 吨</div></div>
            <div><div class="k">实时速度</div><div class="v" id="v-live-speed">${fmt1(v.speedKmh)} km/h</div></div>
            <div><div class="k">总里程</div><div class="v">${fmt1(v.totalMileageKm)} km</div></div>
            <div><div class="k">今日里程</div><div class="v">${fmt1(v.todayMileage)} km</div></div>
            <div><div class="k">今日单量</div><div class="v">${v.todayOrders}</div></div>
            <div><div class="k">今日超速</div><div class="v" style="color:${v.overspeedCnt > 0 ? 'var(--yellow-strong)' : 'inherit'}">${v.overspeedCnt ?? 0} 次</div></div>
            <div><div class="k">GeoHash</div><div class="v">${esc(live.geohash ?? v.geohash ?? '-')}</div></div>
            <div><div class="k">所在园区</div><div class="v">${esc(v.regionName ?? '-')}</div></div>
            <div><div class="k">最近上报</div><div class="v">${timeOf(live.lastGpsTime ?? live.ts)}</div></div>
        </div>
        <div class="veh-meta" id="veh-track-info" style="border-top:1px dashed var(--border);padding-top:10px"></div>
        <div style="font-size:11px;color:var(--text-3);line-height:1.7">
            💡 轨迹数据来自 dwd_vehicle_gps（实时清洗链路），漂移点已自动打标剔除；
            GeoHash 为 7 位空间索引，支撑轨迹邻近查询。
        </div>`;
    loadTrack();
}

/** 仅更新实时速度字段（2s 高频刷新，避免整卡重绘） */
function renderInfoLive(v) {
    const sp = document.getElementById('v-live-speed');
    if (sp) sp.textContent = `${fmt1(v.speedKmh)} km/h`;
}

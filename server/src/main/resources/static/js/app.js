/* ============================================================================
 * 应用入口：主题注册 / 页面路由 / 顶部全局状态
 * ========================================================================== */

import { registerTheme } from './theme.js';
import { get, poll } from './api.js';
import * as overview from './pages/overview.js';
import * as vehicles from './pages/vehicles.js';
import * as drivers from './pages/drivers.js';
import * as orders from './pages/orders.js';
import * as pipeline from './pages/pipeline.js';
import * as warehouse from './pages/warehouse.js';

const PAGES = { overview, vehicles, drivers, orders, pipeline, warehouse };
const TITLES = {
    overview: '数据总览',
    vehicles: '车辆实时监控',
    drivers: '司机画像',
    orders: '货源与订单',
    pipeline: '实时链路监控',
    warehouse: '数仓与数据质量',
};

let current = 'overview';

registerTheme();

/* ---------------------------- 路由 ---------------------------- */

document.getElementById('nav').addEventListener('click', (e) => {
    const item = e.target.closest('.nav-item');
    if (!item) return;
    switchPage(item.dataset.page);
});

function switchPage(page) {
    if (page === current) return;
    PAGES[current].unmount();
    document.querySelectorAll('.nav-item').forEach((i) => i.classList.toggle('active', i.dataset.page === page));
    document.querySelectorAll('.page').forEach((p) => p.classList.toggle('active', p.id === `page-${page}`));
    document.getElementById('page-title').textContent = TITLES[page];
    current = page;
    PAGES[page].mount();
}

/* ---------------------------- 顶部全局状态 ---------------------------- */

setInterval(() => {
    document.getElementById('clock').textContent = new Date().toTimeString().slice(0, 8);
}, 1000);

async function tick() {
    try {
        const kpi = await get('/api/overview/kpi');
        document.getElementById('top-msg-rate').textContent = kpi.msgRate;
        document.getElementById('top-veh').textContent = kpi.onlineVehicles;
        const box = document.getElementById('top-alerts');
        if (kpi.activeAlerts > 0) {
            box.style.display = '';
            document.getElementById('top-alert-cnt').textContent = kpi.activeAlerts;
        } else {
            box.style.display = 'none';
        }
    } catch (e) {
        console.warn('[global]', e.message);
    }
}

poll('global', 'tick', tick, 3000);

/* ---------------------------- 启动 ---------------------------- */

PAGES.overview.mount();

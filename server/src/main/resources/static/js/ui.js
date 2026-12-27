/* ============================================================================
 * UI 组件库：格式化 / 徽章 / 表格 / 弹窗 / Toast / 打分条
 * ========================================================================== */

import { BADGE_CLASS, C } from './theme.js';

export function esc(s) {
    return String(s ?? '').replace(/[&<>"']/g, (c) => ({
        '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
    }[c]));
}

export const fmtNum = (n) => Number(n ?? 0).toLocaleString('zh-CN');
export const fmt1 = (n) => (Number(n ?? 0)).toFixed(1);
export const fmtMoney = (n) => '¥' + fmtNum(Math.round(Number(n ?? 0)));

/** 状态徽章（badge 样式自动按状态映射，未知状态回退 slate） */
export function badge(status, extra = '') {
    if (status === null || status === undefined || status === '') return '<span class="badge gray">-</span>';
    const cls = BADGE_CLASS[status] || 'slate';
    return `<span class="badge ${cls} ${extra}">${esc(status)}</span>`;
}

/** 带图标的状态徽章（状态色永不单独承载语义） */
export function badgeIcon(icon, status) {
    const cls = BADGE_CLASS[status] || 'slate';
    return `<span class="badge ${cls}">${icon} ${esc(status)}</span>`;
}

/**
 * 生成表格 HTML。
 * @param headers [{k, label, align?}]
 * @param rows    [{...}]
 * @param cells   (row) => string（单元格 HTML 拼接）
 */
export function tableHtml(headers, rows, cells) {
    const head = headers.map((h) =>
        `<th style="${h.align === 'right' ? 'text-align:right' : ''}">${esc(h.label)}</th>`).join('');
    const body = rows.map((r, i) => `<tr data-i="${i}">${cells(r, i)}</tr>`).join('');
    if (!rows.length) {
        return `<table><thead><tr>${head}</tr></thead><tbody><tr><td colspan="${headers.length}" class="empty">暂无数据</td></tr></tbody></table>`;
    }
    return `<table><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table>`;
}

export function toast(msg, type = 'blue') {
    const box = document.getElementById('toasts');
    const el = document.createElement('div');
    el.className = `toast ${type}`;
    el.textContent = msg;
    box.appendChild(el);
    setTimeout(() => {
        el.style.transition = 'opacity .4s, transform .4s';
        el.style.opacity = '0';
        el.style.transform = 'translateX(30px)';
        setTimeout(() => el.remove(), 420);
    }, 3200);
}

/* ---------------------------- 弹窗 ---------------------------- */

let modalConfirm = null;

export function openModal(title, bodyHtml, confirmText, onConfirm) {
    const modal = document.getElementById('modal');
    modal.querySelector('.modal-head span').textContent = title;
    document.getElementById('modal-body').innerHTML = bodyHtml;
    const btn = document.getElementById('modal-confirm');
    btn.textContent = confirmText || '确认';
    btn.style.display = onConfirm ? '' : 'none';
    modalConfirm = onConfirm;
    modal.classList.add('open');
}

export function closeModal() {
    document.getElementById('modal').classList.remove('open');
    modalConfirm = null;
}

document.getElementById('modal-close').addEventListener('click', closeModal);
document.getElementById('modal-cancel').addEventListener('click', closeModal);
document.getElementById('modal').addEventListener('click', (e) => {
    if (e.target.id === 'modal') closeModal();
});
document.getElementById('modal-confirm').addEventListener('click', () => {
    if (modalConfirm) modalConfirm();
});

/* ---------------------------- 打分条 ---------------------------- */

/** 特征分解打分条：label + 进度条 + 数值（黄→绿→蓝 按维度区分） */
export function scoreBars(items, colors) {
    return items.map(([label, val, color]) => `
        <div class="score-bar" style="margin:5px 0">
            <span class="sb-label">${esc(label)}</span>
            <div class="progress" style="height:8px"><i style="width:${Math.round(val * 100)}%;background:${color}"></i></div>
            <span class="sb-val">${(val).toFixed(3)}</span>
        </div>`).join('');
}

/** KPI 指标卡 */
export function kpiCard(icon, iconCls, label, value, valCls, delta) {
    return `
    <div class="kpi-card">
        <div class="kpi-ico ${iconCls}">${icon}</div>
        <div>
            <div class="kpi-val ${valCls}">${value}</div>
            <div class="kpi-label">${esc(label)}</div>
            ${delta ? `<div class="kpi-delta ${delta.cls}">${esc(delta.text)}</div>` : ''}
        </div>
    </div>`;
}

/** 初始化 ECharts 实例（带窗口自适应） */
const charts = new Set();

export function initChart(el, theme = 'logi') {
    const chart = echarts.init(el, theme);
    charts.add(chart);
    return chart;
}

window.addEventListener('resize', () => charts.forEach((c) => c.resize()));

/** 时间格式化：ISO → HH:mm:ss */
export function timeOf(iso) {
    if (!iso) return '-';
    return iso.replace('T', ' ').slice(11, 19);
}

export function dateTimeOf(iso) {
    if (!iso) return '-';
    return iso.replace('T', ' ').slice(5, 16);
}

export { C };

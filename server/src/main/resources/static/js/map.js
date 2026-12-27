/* ============================================================================
 * 车辆实时地图引擎（Canvas）
 *  - 经纬度 → 画布投影，渲染路网 / 园区电子围栏 / 车辆
 *  - 车辆位置在两次轮询间做插值动画，呈现平滑行驶效果
 *  - 选中车辆绘制 30 分钟轨迹（漂移点红色标注）
 *  - 悬停提示 + 点选交互
 * ========================================================================== */

import { VEHICLE_COLORS, C } from './theme.js';

export class VehicleMap {

    constructor(canvas, { onSelect, onHover } = {}) {
        this.canvas = canvas;
        this.ctx = canvas.getContext('2d');
        this.onSelect = onSelect || (() => {});
        this.onHover = onHover || (() => {});
        this.meta = null;
        this.vehicles = new Map();   // id -> {prev, curr, status, plate, updatedAt}
        this.selectedId = null;
        this.track = null;           // [{lng, lat, isDrift}]
        this.raf = null;
        this.dpr = window.devicePixelRatio || 1;
        this.tooltip = document.createElement('div');
        this.tooltip.style.cssText = 'position:absolute;display:none;background:#fff;border:1px solid #E2E8F0;'
            + 'border-radius:8px;box-shadow:0 6px 20px rgba(15,23,42,.15);padding:8px 12px;font-size:12px;'
            + 'pointer-events:none;z-index:10;line-height:1.6;color:#475569';
        canvas.parentElement.appendChild(this.tooltip);

        this._resize();
        new ResizeObserver(() => this._resize()).observe(canvas);
        canvas.addEventListener('mousemove', (e) => this._onMove(e));
        canvas.addEventListener('mouseleave', () => { this.tooltip.style.display = 'none'; });
        canvas.addEventListener('click', (e) => this._onClick(e));

        this._loop = this._loop.bind(this);
        this.raf = requestAnimationFrame(this._loop);
    }

    _resize() {
        const rect = this.canvas.getBoundingClientRect();
        this.w = Math.max(300, rect.width);
        this.h = Math.max(300, rect.height);
        this.canvas.width = this.w * this.dpr;
        this.canvas.height = this.h * this.dpr;
        this.ctx.setTransform(this.dpr, 0, 0, this.dpr, 0, 0);
    }

    /* ------------------------- 数据注入 ------------------------- */

    setMeta(meta) {
        this.meta = meta;
    }

    /** 每 2 秒轮询注入最新位置；内部做 prev→curr 插值 */
    update(list) {
        const now = performance.now();
        for (const v of list) {
            const old = this.vehicles.get(v.vehicleId);
            this.vehicles.set(v.vehicleId, {
                prev: old ? { x: old.curr.x, y: old.curr.y, dir: old.curr.dir } : null,
                curr: { x: v.lng, y: v.lat, dir: v.direction ?? 0 },
                status: v.status,
                plate: v.plateNo,
                speed: v.speedKmh,
                regionId: v.regionId,
                updatedAt: now,
            });
        }
        // 清理消失的车辆
        const ids = new Set(list.map((v) => v.vehicleId));
        for (const id of this.vehicles.keys()) {
            if (!ids.has(id)) this.vehicles.delete(id);
        }
    }

    select(vehicleId, track) {
        this.selectedId = vehicleId;
        this.track = track || null;
    }

    clearTrack() {
        this.track = null;
    }

    /* ------------------------- 投影 ------------------------- */

    _proj(lng, lat) {
        const b = this.meta.bounds;
        const pad = 24;
        const x = pad + (lng - b.minLng) / (b.maxLng - b.minLng) * (this.w - pad * 2);
        const y = pad + (b.maxLat - lat) / (b.maxLat - b.minLat) * (this.h - pad * 2);
        return [x, y];
    }

    _pxPerKm() {
        const b = this.meta.bounds;
        return (this.h - 48) / (b.maxLat - b.minLat) / 111;
    }

    /* ------------------------- 渲染 ------------------------- */

    _loop() {
        this._draw();
        this.raf = requestAnimationFrame(this._loop);
    }

    _draw() {
        const ctx = this.ctx;
        if (!this.meta) {
            this.raf = requestAnimationFrame(this._loop);
            return;
        }
        ctx.clearRect(0, 0, this.w, this.h);

        this._drawRoads(ctx);
        this._drawRegions(ctx);
        this._drawTrack(ctx);
        this._drawVehicles(ctx);
    }

    _drawRoads(ctx) {
        for (const seg of this.meta.roads) {
            const [a, b] = this._proj(seg[0][0], seg[0][1]);
            const [c, d] = this._proj(seg[1][0], seg[1][1]);
            const express = Math.abs(seg[0][1] - 36.26) < 1e-9 || Math.abs(seg[0][0] - 120.34) < 1e-9;
            ctx.strokeStyle = express ? '#CBD5E1' : '#E8EDF4';
            ctx.lineWidth = express ? 3 : 1.5;
            ctx.beginPath();
            ctx.moveTo(a, b);
            ctx.lineTo(c, d);
            ctx.stroke();
        }
    }

    _drawRegions(ctx) {
        const pxKm = this._pxPerKm();
        for (const r of this.meta.regions) {
            const [x, y] = this._proj(r.centerLng, r.centerLat);
            const radius = Math.max(14, r.radiusKm * pxKm);
            ctx.beginPath();
            ctx.arc(x, y, radius, 0, Math.PI * 2);
            ctx.fillStyle = 'rgba(37, 99, 235, 0.05)';
            ctx.fill();
            ctx.setLineDash([6, 5]);
            ctx.strokeStyle = '#BFDBFE';
            ctx.lineWidth = 1.5;
            ctx.stroke();
            ctx.setLineDash([]);
            // 园区名标签
            ctx.fillStyle = '#1D4ED8';
            ctx.font = '600 12px -apple-system, "PingFang SC", sans-serif';
            ctx.textAlign = 'center';
            ctx.fillText(r.regionName, x, y - radius - 6);
            // 中心点
            ctx.beginPath();
            ctx.arc(x, y, 3, 0, Math.PI * 2);
            ctx.fillStyle = '#93C5FD';
            ctx.fill();
        }
    }

    _drawTrack(ctx) {
        if (!this.track || !this.track.length) return;
        // 轨迹线
        ctx.beginPath();
        let started = false;
        for (const p of this.track) {
            const [x, y] = this._proj(p.lng, p.lat);
            if (!started) { ctx.moveTo(x, y); started = true; } else { ctx.lineTo(x, y); }
        }
        ctx.strokeStyle = C.blue;
        ctx.lineWidth = 2.5;
        ctx.globalAlpha = 0.55;
        ctx.stroke();
        ctx.globalAlpha = 1;
        // 漂移点（清洗作业标记的脏数据）
        for (const p of this.track) {
            if (!p.isDrift) continue;
            const [x, y] = this._proj(p.lng, p.lat);
            ctx.beginPath();
            ctx.arc(x, y, 5, 0, Math.PI * 2);
            ctx.fillStyle = C.red;
            ctx.fill();
            ctx.strokeStyle = '#fff';
            ctx.lineWidth = 1.5;
            ctx.stroke();
        }
        // 起终点
        if (this.track.length > 1) {
            const s = this.track[0], e = this.track[this.track.length - 1];
            const [sx, sy] = this._proj(s.lng, s.lat);
            const [ex, ey] = this._proj(e.lng, e.lat);
            ctx.beginPath(); ctx.arc(sx, sy, 4, 0, Math.PI * 2);
            ctx.fillStyle = C.slateLight; ctx.fill();
            ctx.beginPath(); ctx.arc(ex, ey, 4, 0, Math.PI * 2);
            ctx.fillStyle = C.blue; ctx.fill();
        }
    }

    _drawVehicles(ctx) {
        const now = performance.now();
        this._screenPos = [];
        for (const [id, v] of this.vehicles) {
            const t = Math.min(1, (now - v.updatedAt) / 2000);
            let x, y, dir;
            if (v.prev) {
                // 方位角按最短弧插值
                let d = v.curr.dir - v.prev.dir;
                if (d > 180) d -= 360;
                if (d < -180) d += 360;
                dir = v.prev.dir + d * t;
                x = v.prev.x + (v.curr.x - v.prev.x) * t;
                y = v.prev.y + (v.curr.y - v.prev.y) * t;
            } else {
                x = v.curr.x; y = v.curr.y; dir = v.curr.dir;
            }
            const [sx, sy] = this._proj(x, y);
            const color = VEHICLE_COLORS[v.status] || C.slate;
            const selected = id === this.selectedId;

            if (selected) {
                ctx.beginPath();
                ctx.arc(sx, sy, 12, 0, Math.PI * 2);
                ctx.fillStyle = 'rgba(37, 99, 235, 0.12)';
                ctx.fill();
                ctx.setLineDash([3, 3]);
                ctx.strokeStyle = C.blue;
                ctx.lineWidth = 1.5;
                ctx.stroke();
                ctx.setLineDash([]);
                // 车牌标签
                ctx.fillStyle = '#fff';
                ctx.font = '700 11px Menlo, monospace';
                const w = ctx.measureText(v.plate).width + 12;
                const ly = sy - 22;
                ctx.fillStyle = C.blue;
                this._roundRect(ctx, sx - w / 2, ly - 8, w, 17, 4);
                ctx.fill();
                ctx.fillStyle = '#fff';
                ctx.textAlign = 'center';
                ctx.fillText(v.plate, sx, ly + 4);
            }

            // 车身（圆点 + 朝向三角）
            ctx.beginPath();
            ctx.arc(sx, sy, 6.5, 0, Math.PI * 2);
            ctx.fillStyle = color;
            ctx.fill();
            ctx.lineWidth = 2;
            ctx.strokeStyle = '#fff';
            ctx.stroke();

            if (v.status !== '离线' && v.status !== '休息') {
                const rad = (dir - 90) * Math.PI / 180;
                const tx = sx + Math.cos(rad) * 9;
                const ty = sy + Math.sin(rad) * 9;
                ctx.beginPath();
                ctx.moveTo(tx, ty);
                ctx.lineTo(tx - Math.cos(rad - 0.5) * 6, ty - Math.sin(rad - 0.5) * 6);
                ctx.lineTo(tx - Math.cos(rad + 0.5) * 6, ty - Math.sin(rad + 0.5) * 6);
                ctx.closePath();
                ctx.fillStyle = color;
                ctx.fill();
            }

            this._screenPos.push({ id, sx, sy, v });
        }
    }

    _roundRect(ctx, x, y, w, h, r) {
        ctx.beginPath();
        ctx.moveTo(x + r, y);
        ctx.arcTo(x + w, y, x + w, y + h, r);
        ctx.arcTo(x + w, y + h, x, y + h, r);
        ctx.arcTo(x, y + h, x, y, r);
        ctx.arcTo(x, y, x + w, y, r);
        ctx.closePath();
    }

    /* ------------------------- 交互 ------------------------- */

    _hit(e) {
        const rect = this.canvas.getBoundingClientRect();
        const mx = e.clientX - rect.left;
        const my = e.clientY - rect.top;
        for (const p of this._screenPos || []) {
            const d = Math.hypot(p.sx - mx, p.sy - my);
            if (d < 13) return p;
        }
        return null;
    }

    _onMove(e) {
        const hit = this._hit(e);
        if (hit) {
            this.canvas.style.cursor = 'pointer';
            const v = hit.v;
            this.tooltip.innerHTML = `
                <b style="color:#0F172A">${v.plate}</b> · ${v.status}<br>
                速度 <b class="mono">${(v.speed ?? 0).toFixed(1)}</b> km/h`;
            this.tooltip.style.display = 'block';
            const rect = this.canvas.getBoundingClientRect();
            this.tooltip.style.left = (e.clientX - rect.left + 14) + 'px';
            this.tooltip.style.top = (e.clientY - rect.top + 14) + 'px';
            this.onHover(hit.id);
        } else {
            this.canvas.style.cursor = 'default';
            this.tooltip.style.display = 'none';
        }
    }

    _onClick(e) {
        const hit = this._hit(e);
        if (hit) {
            this.onSelect(hit.id);
        }
    }

    destroy() {
        cancelAnimationFrame(this.raf);
        this.tooltip.remove();
    }
}

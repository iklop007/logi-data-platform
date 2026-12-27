/* ============================================================================
 * API 封装与轮询管理
 * ========================================================================== */

/**
 * 响应键名规范化：H2 返回全大写蛇形列名（如 ORDER_ID），
 * 统一转换为前端 camelCase（orderId）；已是 camelCase 的键原样保留。
 */
function camelize(key) {
    return key.toLowerCase().replace(/_([a-z0-9])/g, (m, c) => c.toUpperCase());
}

function normalize(v) {
    if (Array.isArray(v)) return v.map(normalize);
    if (v && typeof v === 'object') {
        const out = {};
        for (const [k, val] of Object.entries(v)) {
            const nk = /^[A-Z0-9_]+$/.test(k) ? camelize(k) : k;
            out[nk] = normalize(val);
        }
        return out;
    }
    return v;
}

async function request(method, path) {
    const r = await fetch(path, { method });
    if (!r.ok) {
        throw new Error(`请求失败 ${path} → HTTP ${r.status}`);
    }
    return normalize(await r.json());
}

export const get = (path) => request('GET', path);
export const post = (path) => request('POST', path);

/** 轮询注册表：页面卸载时按组批量停止 */
const groups = new Map();

/**
 * 注册轮询任务。
 * @param group 页面分组（切换页面时停止）
 * @param id    任务 id
 * @param fn    异步回调（异常会被吞掉，避免打断轮询）
 * @param ms    间隔
 */
export function poll(group, id, fn, ms) {
    if (!groups.has(group)) groups.set(group, new Map());
    const map = groups.get(group);
    stopPoll(group, id);
    const run = async () => {
        try {
            await fn();
        } catch (e) {
            console.warn('[poll]', id, e.message);
        }
    };
    const t = setInterval(run, ms);
    map.set(id, t);
    run();
    return t;
}

export function stopPoll(group, id) {
    const map = groups.get(group);
    if (map && map.has(id)) {
        clearInterval(map.get(id));
        map.delete(id);
    }
}

export function stopGroup(group) {
    const map = groups.get(group);
    if (!map) return;
    for (const t of map.values()) clearInterval(t);
    map.clear();
}

/* ============================================================================
 * 主题与调色板 —— 蓝 / 黄 / 绿 / 白
 * 分类色序固定（蓝→黄→绿），经 CVD 色觉缺陷模拟验证（OKLab ΔE ≥ 8）。
 * 状态色（红）仅用于语义告警，绝不参与分类系列。
 * ========================================================================== */

export const C = {
    blue: '#2563EB',
    blueStrong: '#1D4ED8',
    blueDark: '#1E40AF',
    blueSoft: '#EFF6FF',
    blueMid: '#BFDBFE',
    yellow: '#F59E0B',
    yellowStrong: '#B45309',
    yellowSoft: '#FEF3C7',
    green: '#10B981',
    greenStrong: '#047857',
    greenSoft: '#D1FAE5',
    red: '#EF4444',
    redSoft: '#FEE2E2',
    slate: '#64748B',
    slateDark: '#334155',
    slateLight: '#94A3B8',
    grayLight: '#CBD5E1',
    border: '#E2E8F0',
    bg: '#F6F8FB',
    text: '#0F172A',
    text2: '#475569',
    text3: '#94A3B8',
};

/** 车辆状态 → 颜色（状态语义，固定映射） */
export const VEHICLE_COLORS = {
    '空闲': C.blue,
    '运输中': C.green,
    '装货中': C.yellow,
    '休息': C.slate,
    '离线': C.grayLight,
};

/** 订单状态 → 颜色 */
export const ORDER_COLORS = {
    '待接单': C.yellow,
    '已接单': C.blue,
    '装货中': '#EAB308',
    '运输中': C.green,
    '已送达': C.greenStrong,
    '调度失败': C.red,
};

/** 通用状态徽章样式映射 */
export const BADGE_CLASS = {
    '空闲': 'blue', '运输中': 'green', '装货中': 'yellow', '休息': 'slate', '离线': 'gray',
    '待接单': 'yellow', '已接单': 'blue', '已送达': 'green', '调度失败': 'red',
    '待调度': 'yellow', '已调度': 'blue', '已完成': 'green', '已取消': 'slate',
    '在线': 'green', '出车中': 'blue',
    'RUNNING': 'blue', 'SUCCESS': 'green', 'FAILED': 'red', 'RETRY': 'yellow',
    'PASS': 'green', 'FAIL': 'red',
    'HIGH': 'red', 'MEDIUM': 'yellow', 'LOW': 'blue', 'INFO': 'green',
    'ACTIVE': 'yellow', 'HANDLED': 'green',
    '已完成': 'green', '治理中': 'blue', '待治理': 'yellow',
    '初级': 'slate', '熟练': 'blue', '资深': 'yellow', '金牌': 'green',
};

/** 标签类型 → 样式 */
export const TAG_CLASS = {
    '基础属性': 'blue',
    '行为统计': 'green',
    '模型预测': 'yellow',
    '时空特征': 'slate',
};

/** ECharts 全局主题 */
export function registerTheme() {
    echarts.registerTheme('logi', {
        color: [C.blue, C.yellow, C.green],
        backgroundColor: 'transparent',
        textStyle: { fontFamily: '-apple-system, "PingFang SC", "Microsoft YaHei", sans-serif', color: C.text2 },
        title: { textStyle: { color: C.text, fontSize: 14, fontWeight: 700 } },
        legend: {
            textStyle: { color: C.text2, fontSize: 12 },
            icon: 'circle',
            itemWidth: 9,
            itemHeight: 9,
        },
        tooltip: {
            backgroundColor: '#FFFFFF',
            borderColor: C.border,
            borderWidth: 1,
            textStyle: { color: C.text, fontSize: 12 },
            extraCssText: 'box-shadow: 0 6px 20px rgba(15,23,42,.12); border-radius: 8px;',
        },
        categoryAxis: {
            axisLine: { lineStyle: { color: C.border } },
            axisTick: { show: false },
            axisLabel: { color: C.slate, fontSize: 11 },
            splitLine: { show: false },
        },
        valueAxis: {
            axisLine: { show: false },
            axisTick: { show: false },
            axisLabel: { color: C.slate, fontSize: 11 },
            splitLine: { lineStyle: { color: C.border, type: 'dashed' } },
        },
        line: {
            smooth: 0.3,
            symbol: 'circle',
            symbolSize: 6,
            lineStyle: { width: 2 },
            itemStyle: { borderWidth: 2, borderColor: '#fff' },
        },
        bar: {
            barMaxWidth: 22,
            itemStyle: { borderRadius: [4, 4, 0, 0] },
        },
        pie: {
            itemStyle: { borderColor: '#fff', borderWidth: 2 },
            label: { color: C.text2, fontSize: 12 },
        },
    });
}

/** 图表公共标题样式 */
export function chartTitle(text, sub) {
    return {
        text,
        subtext: sub || '',
        left: 0,
        top: 0,
        subtextStyle: { color: C.text3, fontSize: 11 },
    };
}

const hourlyBucketFormatter = new Intl.DateTimeFormat('zh-CN', {
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    hour12: false,
    timeZone: 'Asia/Shanghai',
});

export function formatMinutes(minutes) {
    if (minutes === null || minutes === undefined || !Number.isFinite(minutes)) return '--';
    if (minutes <= 0) return '0m';
    const total = Math.round(minutes);
    const h = Math.floor(total / 60);
    const m = total % 60;
    return h <= 0 ? `${m}m` : `${h}h ${m}m`;
}

export function toFiniteNumber(val) {
    if (typeof globalThis !== 'undefined' && typeof globalThis.toFiniteNumber === 'function') {
        return globalThis.toFiniteNumber(val);
    }
    if (val === null || val === undefined || val === '') return null;
    const num = Number(val);
    return Number.isFinite(num) ? num : null;
}

export function formatNumber(val, digits = 2) {
    const num = toFiniteNumber(val);
    if (num === null) return '--';
    return num.toLocaleString(undefined, { maximumFractionDigits: digits });
}

export function formatSignedMoney(val, digits = 0, formatUsd = window.formatUsd) {
    const num = toFiniteNumber(val);
    if (num === null) return '--';
    const safeDecimals = Number.isInteger(digits) && digits >= 0 && digits <= 20 ? digits : 0;
    if (typeof globalThis !== 'undefined' && typeof globalThis.formatSignedUsd === 'function' && formatUsd === globalThis.formatUsd) {
        return globalThis.formatSignedUsd(num, safeDecimals);
    }
    const factor = Math.pow(10, safeDecimals);
    const rounded = Math.round(num * factor) / factor;
    const normalized = Math.abs(rounded) === 0 ? 0 : rounded;
    return normalized >= 0 ? `+${formatUsd(normalized, safeDecimals)}` : formatUsd(normalized, safeDecimals);
}

export async function adminFetchJson(adminFetch, url, options = {}) {
    const response = await adminFetch(url, options);
    const payload = await response.json().catch(() => null);
    if (!response.ok) {
        let detail = '';
        if (payload && typeof payload === 'object') {
            if (typeof payload.detail === 'string') {
                detail = payload.detail;
            } else if (Array.isArray(payload.detail)) {
                detail = payload.detail
                    .map((item) => (item && typeof item === 'object' ? (item.msg || JSON.stringify(item)) : String(item)))
                    .join('; ');
            } else if (typeof payload.message === 'string') {
                detail = payload.message;
            }
        }
        if (response.status === 401 && !detail) {
            detail = '管理员认证已取消或无效';
        }
        throw new Error(detail || `HTTP ${response.status}`);
    }
    return payload || {};
}

export function buildHourlyEquitySeries(metricData) {
    if (!metricData || metricData.length === 0) return [];
    const hourly = [];
    let lastKey = null;
    for (const point of metricData) {
        const key = hourlyBucketFormatter.format(point.time);
        if (key !== lastKey) {
            hourly.push({ time: point.time, val: point.val });
            lastKey = key;
        } else {
            hourly[hourly.length - 1] = { time: point.time, val: point.val };
        }
    }
    return hourly;
}

export function computeSeriesVolatility(metricData) {
    if (!metricData || metricData.length < 2) return 0;
    const returns = [];
    for (let i = 1; i < metricData.length; i++) {
        const prev = metricData[i - 1].val;
        returns.push(prev !== 0 ? (metricData[i].val - prev) / prev : 0);
    }
    if (returns.length === 0) return 0;
    const mean = returns.reduce((a, b) => a + b, 0) / returns.length;
    const variance = returns.reduce((a, b) => a + Math.pow(b - mean, 2), 0) / returns.length;
    return Math.sqrt(variance) * 100;
}

export function buildVolatilitySeries(metricData, windowSize = 20) {
    if (!metricData || metricData.length < 2) return [];
    const returns = [];
    for (let i = 1; i < metricData.length; i++) {
        const prev = metricData[i - 1].val;
        returns.push(prev !== 0 ? (metricData[i].val - prev) / prev : 0);
    }

    const series = [];
    for (let i = 0; i < returns.length; i++) {
        const start = Math.max(0, i - windowSize + 1);
        const slice = returns.slice(start, i + 1);
        const mean = slice.reduce((a, b) => a + b, 0) / slice.length;
        const variance = slice.reduce((a, b) => a + Math.pow(b - mean, 2), 0) / slice.length;
        const vol = Math.sqrt(variance) * 100;
        series.push({ x: metricData[i + 1].time, y: parseFloat(vol.toFixed(4)) });
    }
    return series;
}

export function computeEquityAnalytics(balanceData) {
    const initialBalance = balanceData[0].value;
    const currentBalance = balanceData[balanceData.length - 1].value;

    const metricData = balanceData.map((d) => ({
        time: d.time,
        val: (d.cumulative_equity !== undefined && d.cumulative_equity !== null) ? d.cumulative_equity : d.value,
    }));

    const initialEquity = metricData[0].val;
    const currentEquity = metricData[metricData.length - 1].val;

    let peakEquity = metricData[0].val;
    let peakTime = metricData[0].time;
    let currentDDStart = null;

    let maxDDRatio = 0;
    let maxDDPeakTime = null;
    let maxDDPeakVal = null;
    let maxDDTroughTime = null;

    for (const d of metricData) {
        if (d.val > peakEquity) {
            peakEquity = d.val;
            peakTime = d.time;
            currentDDStart = null;
        } else if (d.val < peakEquity) {
            if (currentDDStart === null) currentDDStart = peakTime;
        } else {
            currentDDStart = null;
        }

        const ddRatio = peakEquity > 0 ? (peakEquity - d.val) / peakEquity : 0;
        if (ddRatio > maxDDRatio) {
            maxDDRatio = ddRatio;
            maxDDPeakTime = peakTime;
            maxDDPeakVal = peakEquity;
            maxDDTroughTime = d.time;
        }
    }

    const drawdown = peakEquity > 0 ? ((peakEquity - currentEquity) / peakEquity) * 100 : 0;
    const maxDD = maxDDRatio * 100;
    const lastTime = metricData[metricData.length - 1].time;
    const ddMinutes = currentDDStart ? Math.max(0, Math.round((lastTime - currentDDStart) / 60000)) : 0;

    let recoveryMinutes = null;
    if (maxDDPeakTime !== null && maxDDPeakVal !== null) {
        for (const d of metricData) {
            if (d.time > maxDDPeakTime && d.val > maxDDPeakVal) {
                recoveryMinutes = Math.max(0, Math.round((d.time - maxDDPeakTime) / 60000));
                break;
            }
        }
    }

    let velocity = 0;
    const recentData = metricData.slice(-60);
    if (recentData.length > 1) {
        const diff = currentEquity - recentData[0].val;
        const timeDiffMinutes = (recentData[recentData.length - 1].time - recentData[0].time) / 60000;
        velocity = timeDiffMinutes > 0 ? (diff / timeDiffMinutes) * 60 : 0;
    }

    let sharpe = 0;
    let calmar = 0;
    let winRate = 0;
    const maxDDWindow = (maxDDRatio > 0 && maxDDPeakTime !== null && maxDDTroughTime !== null)
        ? { start: maxDDPeakTime, end: maxDDTroughTime }
        : null;

    if (metricData.length > 1) {
        const returns = [];
        for (let i = 1; i < metricData.length; i++) {
            const prev = metricData[i - 1].val;
            returns.push(prev !== 0 ? (metricData[i].val - prev) / prev : 0);
        }

        if (returns.length > 0) {
            const mean = returns.reduce((a, b) => a + b, 0) / returns.length;
            const variance = returns.reduce((a, b) => a + Math.pow(b - mean, 2), 0) / returns.length;
            const wins = returns.filter((r) => r > 0).length;
            winRate = (wins / returns.length) * 100;

            const timeSpan = metricData[metricData.length - 1].time - metricData[0].time;
            if (timeSpan > 0 && Math.sqrt(variance) > 0) {
                const periodsPerYear = 31536000000 / (timeSpan / returns.length);
                sharpe = (mean / Math.sqrt(variance)) * Math.sqrt(periodsPerYear);
            }

            const totalReturn = initialEquity !== 0 ? (currentEquity - initialEquity) / initialEquity : 0;
            const years = timeSpan / 31536000000;
            if (initialEquity !== 0 && years > 0 && maxDD > 0.0001) {
                const annReturn = totalReturn / years;
                const rawCalmar = annReturn / (maxDD / 100);
                calmar = Number.isFinite(rawCalmar) ? rawCalmar : 0;
            }
        }
    }

    const hourlySeries = buildHourlyEquitySeries(metricData);
    const volSeries = buildVolatilitySeries(hourlySeries, 24);
    const hourlyVol = computeSeriesVolatility(hourlySeries);

    const safeDrawdown = Number.isFinite(drawdown) ? drawdown : 0;
    const safeHourlyVol = Number.isFinite(hourlyVol) ? hourlyVol : 0;
    let score = 100 - (safeDrawdown * 5) - (safeHourlyVol * 2);
    score = Number.isFinite(score) ? Math.max(0, Math.min(100, score)) : 0;

    return {
        balances: { initialBalance, currentBalance, peakBalance: peakEquity },
        drawdown,
        maxDD,
        ddMinutes,
        recoveryMinutes,
        maxDDWindow,
        velocity,
        hourlyVol,
        volSeries,
        score,
        sharpe,
        calmar,
        winRate,
    };
}

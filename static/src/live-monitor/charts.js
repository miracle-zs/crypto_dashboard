const chartDateTimeFormatter = new Intl.DateTimeFormat('zh-CN', {
    month: 'numeric',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    hour12: false,
    timeZone: 'Asia/Shanghai',
});

const chartDateFormatter = new Intl.DateTimeFormat('zh-CN', {
    month: 'numeric',
    day: 'numeric',
    timeZone: 'Asia/Shanghai',
});

const chartTimeFormatter = new Intl.DateTimeFormat('en-GB', {
    hour: '2-digit',
    minute: '2-digit',
    hour12: false,
    timeZone: 'Asia/Shanghai',
});

const chartTooltipFormatter = new Intl.DateTimeFormat('en-GB', {
    day: '2-digit',
    month: 'short',
    year: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    hour12: false,
    timeZone: 'Asia/Shanghai',
});

const chartShanghaiHmFormatter = new Intl.DateTimeFormat('en-US', {
    timeZone: 'Asia/Shanghai',
    hour: '2-digit',
    minute: '2-digit',
    hour12: false,
});

function isShanghaiMidnight(timestamp) {
    const parts = chartShanghaiHmFormatter.formatToParts(timestamp);
    let hour = '';
    let minute = '';
    for (const part of parts) {
        if (part.type === 'hour') hour = part.value;
        else if (part.type === 'minute') minute = part.value;
    }
    return (hour === '00' || hour === '24') && minute === '00';
}

function getAnnotationPillPalette(isDark) {
    if (isDark) {
        return {
            base: { border: '#64748b', color: '#e2e8f0', bg: '#1e293b' },
            now: { border: '#0ea5e9', color: '#bae6fd', bg: '#0c4a6e' },
            peak: { border: '#f59e0b', color: '#fde68a', bg: '#78350f' },
            deposit: { border: '#22c55e', color: '#bbf7d0', bg: '#14532d' },
            withdraw: { border: '#ef4444', color: '#fecaca', bg: '#7f1d1d' },
            maxdd: { border: '#dc2626', color: '#fecaca', bg: '#7f1d1d' },
        };
    }
    return {
        base: { border: '#94a3b8', color: '#0f172a', bg: '#e2e8f0' },
        now: { border: '#0284c7', color: '#0c4a6e', bg: '#e0f2fe' },
        peak: { border: '#d97706', color: '#78350f', bg: '#fef3c7' },
        deposit: { border: '#16a34a', color: '#14532d', bg: '#dcfce7' },
        withdraw: { border: '#dc2626', color: '#7f1d1d', bg: '#fee2e2' },
        maxdd: { border: '#dc2626', color: '#7f1d1d', bg: '#fee2e2' },
    };
}

export function createMonitorCharts({ getDailyTargetValue, sharedFormatPct }) {
    let chart = null;
    let volSparkChart = null;
    let activeTimeRange = '1d';
    let fadeTimer = null;
    let latestAnnotationState = null;
    let latestYAxisFormatter = (val) => {
        const num = Number(val);
        return Number.isFinite(num) ? `$${num.toLocaleString()}` : '--';
    };

    const formatXAxisLabel = (_value, timestamp) => {
        const ts = Number(timestamp);
        if (!Number.isFinite(ts)) return '';
        if (['1w', '1m', '1y'].includes(activeTimeRange)) {
            return chartDateTimeFormatter.format(ts);
        }
        if (isShanghaiMidnight(ts)) {
            return chartDateFormatter.format(ts);
        }
        return chartTimeFormatter.format(ts);
    };

    function buildFinalAnnotations(state, isDark) {
        if (!state || !state.showMarkers) {
            return { xaxis: [], yaxis: [], points: [] };
        }
        const palette = getAnnotationPillPalette(isDark);
        const {
            ddAnnotation,
            baselineValue,
            currentView,
            formatValue,
            formatTransferMoney,
            lastPoint,
            peakPoint,
            nowOffsetX,
            nowOffsetY,
            peakOffsetX,
            peakOffsetY,
            transferMarkers,
            ddMidX,
            yMax,
        } = state;

        const annotations = { xaxis: ddAnnotation.xaxis || [], yaxis: [], points: [] };

        if (baselineValue !== null && Number.isFinite(baselineValue)) {
            const baseLabel = currentView === 'percent' ? 'BASE 0.00%' : `BASE ${formatValue(baselineValue)}`;
            annotations.yaxis.push({
                y: baselineValue,
                borderColor: palette.base.border,
                strokeDashArray: 4,
                label: {
                    text: baseLabel,
                    style: { color: palette.base.color, background: palette.base.bg, fontSize: '10px', fontWeight: 700 },
                    offsetX: -12,
                },
            });
        }

        if (lastPoint) {
            annotations.points.push({
                x: lastPoint.x,
                y: lastPoint.y,
                marker: { size: 4, fillColor: '#0ea5e9', strokeColor: '#0ea5e9' },
                label: {
                    text: `NOW ${formatValue(lastPoint.y)}`,
                    borderColor: palette.now.border,
                    style: { color: palette.now.color, background: palette.now.bg, fontSize: '10px', fontWeight: 700 },
                    offsetY: nowOffsetY,
                    offsetX: nowOffsetX,
                },
            });
        }

        if (peakPoint && (!lastPoint || peakPoint.x !== lastPoint.x)) {
            annotations.points.push({
                x: peakPoint.x,
                y: peakPoint.y,
                marker: { size: 4, fillColor: '#f59e0b', strokeColor: '#f59e0b' },
                label: {
                    text: `PEAK ${formatValue(peakPoint.y)}`,
                    borderColor: palette.peak.border,
                    style: { color: palette.peak.color, background: palette.peak.bg, fontSize: '10px', fontWeight: 700 },
                    offsetY: peakOffsetY,
                    offsetX: peakOffsetX,
                },
            });
        }

        for (const transfer of transferMarkers) {
            const isDeposit = transfer.amount > 0;
            const sign = isDeposit ? '+' : '-';
            const pill = isDeposit ? palette.deposit : palette.withdraw;
            const label = `${isDeposit ? 'IN' : 'OUT'} ${sign}${formatTransferMoney(transfer.amount)}${transfer.count > 1 ? ` x${transfer.count}` : ''}`;
            annotations.points.push({
                x: transfer.x,
                y: transfer.y,
                marker: {
                    size: 3,
                    fillColor: isDeposit ? '#22c55e' : '#ef4444',
                    strokeColor: isDeposit ? '#22c55e' : '#ef4444',
                },
                label: {
                    text: label,
                    borderColor: pill.border,
                    style: {
                        color: pill.color,
                        background: pill.bg,
                        fontSize: '10px',
                        fontWeight: 700,
                    },
                    offsetY: isDeposit ? 14 : -14,
                },
            });
        }

        if (ddMidX !== null && yMax !== null) {
            annotations.points.push({
                x: ddMidX,
                y: yMax,
                marker: { size: 0, strokeWidth: 0, fillColor: 'transparent' },
                label: {
                    text: 'MAX_DD',
                    borderColor: palette.maxdd.border,
                    style: { color: palette.maxdd.color, background: palette.maxdd.bg, fontSize: '10px', fontWeight: 700 },
                    offsetY: 8,
                },
            });
        }

        return annotations;
    }

    function updateChartsTheme(dark) {
        if (typeof window.ApexCharts !== 'function') return;
        const isDark = Boolean(dark);
        const themeMode = isDark ? 'dark' : 'light';
        const gridColor = isDark ? '#334155' : '#cbd5e1';
        const legendColor = isDark ? '#a1a1aa' : '#4b5563';
        const axisLabelColor = isDark ? '#94a3b8' : '#64748b';

        if (chart) {
            const updatePayload = {
                theme: { mode: themeMode },
                grid: { borderColor: gridColor },
                legend: { labels: { colors: legendColor } },
                xaxis: {
                    labels: {
                        style: { colors: axisLabelColor, fontSize: '10px' },
                        formatter: formatXAxisLabel,
                    },
                },
                yaxis: {
                    labels: {
                        formatter: latestYAxisFormatter,
                        style: { colors: axisLabelColor, fontSize: '10px' },
                    },
                },
            };
            if (latestAnnotationState) {
                updatePayload.annotations = buildFinalAnnotations(latestAnnotationState, isDark);
            }
            chart.updateOptions(updatePayload);
        }
        if (volSparkChart) {
            volSparkChart.updateOptions({
                theme: { mode: themeMode },
            });
        }
    }

    function updateVolatilityChart(seriesData) {
        const container = document.querySelector('#volatility-spark');
        if (!container) return;

        if (!volSparkChart) {
            if (typeof window.ApexCharts !== 'function') return;
            const isDark = document.documentElement.classList.contains('dark-mode');
            const options = {
                chart: {
                    type: 'line',
                    height: 60,
                    sparkline: { enabled: true },
                    background: 'transparent',
                },
                theme: { mode: isDark ? 'dark' : 'light' },
                series: [{ name: 'Volatility', data: seriesData || [] }],
                stroke: { width: 2, curve: 'smooth', colors: ['#a855f7'] },
                fill: { opacity: 0.25 },
                tooltip: {
                    enabled: true,
                    x: {
                        formatter: (value) => {
                            const ts = Number(value);
                            return Number.isFinite(ts) ? chartDateTimeFormatter.format(ts) : '--';
                        },
                    },
                    y: {
                        formatter: (val) => {
                            const num = Number(val);
                            return Number.isFinite(num) ? `${num.toFixed(2)}%` : '--';
                        },
                    },
                },
            };
            volSparkChart = new window.ApexCharts(container, options);
            volSparkChart.render();
        } else {
            if (typeof window.ApexCharts !== 'function') return;
            volSparkChart.updateSeries([{ name: 'Volatility', data: seriesData || [] }]);
        }
    }

    function updateVolatilityMeta(seriesData) {
        const avgEl = document.getElementById('disp-vol-avg');
        const deltaEl = document.getElementById('disp-vol-delta');
        if (!avgEl || !deltaEl) return;

        if (!seriesData || seriesData.length === 0) {
            avgEl.textContent = '--%';
            deltaEl.textContent = '--';
            deltaEl.className = 'font-mono ml-1 text-gray-400';
            return;
        }

        const values = seriesData.map((p) => p.y);
        const avg = values.reduce((a, b) => a + b, 0) / values.length;
        const latest = values[values.length - 1];
        const prev = values.length > 1 ? values[values.length - 2] : latest;
        const delta = latest - prev;

        avgEl.textContent = sharedFormatPct(avg, 2);
        deltaEl.textContent = sharedFormatPct(delta, 2, true);
        deltaEl.className = `font-mono ml-1 ${delta >= 0 ? 'text-red-400' : 'text-emerald-400'}`;
    }

    function updateEquityChart({ balanceData, currentView, currentTimeRange, showMarkers, maxDDWindow }) {
        activeTimeRange = currentTimeRange || '1d';

        const container = document.querySelector('#chart-container');
        if (!container) return;
        if (!chart && typeof window.ApexCharts !== 'function') return;
        if (chart && typeof window.ApexCharts !== 'function') return;

        let initialEquity = null;
        if (balanceData.length > 0) {
            const first = balanceData[0];
            initialEquity = (first.cumulative_equity !== undefined && first.cumulative_equity !== null)
                ? first.cumulative_equity
                : first.value;
        }

        const seriesData = balanceData.map((d) => {
            let rawVal = d ? d.value : null;
            if ((currentView === 'equity' || currentView === 'percent') && d && d.cumulative_equity !== undefined && d.cumulative_equity !== null) {
                rawVal = d.cumulative_equity;
            }
            const numericVal = (rawVal === null || rawVal === undefined) ? NaN : Number(rawVal);
            if (!Number.isFinite(numericVal)) {
                return { x: d ? d.time : null, y: null };
            }
            let val = numericVal;
            if (currentView === 'percent') {
                val = (initialEquity && initialEquity !== 0)
                    ? ((val - initialEquity) / initialEquity) * 100
                    : 0;
            }
            return { x: d.time, y: currentView === 'percent' ? Number(val.toFixed(4)) : Number(val.toFixed(2)) };
        });

        const numericSeries = seriesData
            .filter((p) => p.y !== null && p.y !== undefined && Number.isFinite(Number(p.y)))
            .map((p) => ({ x: p.x, y: Number(p.y) }));

        const transferMarkersRaw = balanceData.map((d, idx) => {
            const amount = Number(d.transfer_amount);
            if (!Number.isFinite(amount) || Math.abs(amount) < 1e-9) return null;
            const point = seriesData[idx];
            if (!point || point.y === null || !Number.isFinite(point.y)) return null;
            const count = Number(d.transfer_count || 0);
            return {
                x: point.x,
                y: point.y,
                amount,
                count: Number.isFinite(count) && count > 0 ? Math.floor(count) : 1,
            };
        }).filter(Boolean);

        const maxTransferMarkers = 14;
        const transferMarkers = transferMarkersRaw.length > maxTransferMarkers
            ? transferMarkersRaw.filter((_, idx) => (
                idx % Math.ceil(transferMarkersRaw.length / maxTransferMarkers) === 0
                || idx === transferMarkersRaw.length - 1
            ))
            : transferMarkersRaw;

        const dailyTarget = getDailyTargetValue();
        const firstX = numericSeries.length > 0 ? numericSeries[0].x : null;
        const firstY = numericSeries.length > 0 ? numericSeries[0].y : null;
        const dayMs = 24 * 60 * 60 * 1000;
        const dailyTargetForPercent = initialEquity && initialEquity !== 0
            ? (dailyTarget / initialEquity) * 100
            : 0;

        const idealSeriesData = (firstX !== null && firstY !== null && dailyTarget >= 0)
            ? numericSeries.map((point) => {
                const elapsedDays = Math.max(0, (point.x - firstX) / dayMs);
                const idealValue = currentView === 'percent'
                    ? dailyTargetForPercent * elapsedDays
                    : firstY + dailyTarget * elapsedDays;
                return {
                    x: point.x,
                    y: currentView === 'percent' ? Number(idealValue.toFixed(4)) : Number(idealValue.toFixed(2)),
                };
            })
            : [];

        const showIdeal = currentView === 'equity' && idealSeriesData.length > 0;
        const primaryName = currentView === 'percent' ? 'Return %' : 'Balance';
        const idealName = `Ideal (+$${dailyTarget.toLocaleString()}/day)`;
        const chartSeries = [
            { name: primaryName, type: 'area', data: seriesData },
            ...(showIdeal ? [{ name: idealName, type: 'line', data: idealSeriesData }] : []),
        ];

        const ddAnnotation = maxDDWindow ? {
            xaxis: [{
                x: maxDDWindow.start,
                x2: maxDDWindow.end,
                borderColor: '#dc2626',
                fillColor: 'rgba(220, 38, 38, 0.12)',
                opacity: 0.25,
            }],
        } : { xaxis: [] };

        const formatValue = (val) => {
            const num = Number(val);
            if (!Number.isFinite(num)) return '--';
            if (currentView === 'percent') {
                if (num > 0) return `+${num.toFixed(2)}%`;
                if (num < 0) return `${num.toFixed(2)}%`;
                return '0.00%';
            }
            return `$${num.toLocaleString(undefined, { maximumFractionDigits: 2 })}`;
        };
        const formatTransferMoney = (val) => {
            const num = Number(val);
            return Number.isFinite(num)
                ? `$${Math.abs(num).toLocaleString(undefined, { maximumFractionDigits: 2 })}`
                : '--';
        };

        const lastPoint = numericSeries.length ? numericSeries[numericSeries.length - 1] : null;
        const peakPoint = numericSeries.reduce((max, p) => (max === null || p.y > max.y ? p : max), null);
        const baselineValue = currentView === 'percent'
            ? 0
            : (initialEquity !== null ? initialEquity : (numericSeries[0] ? numericSeries[0].y : null));

        let yMin = null;
        let yMax = null;
        const indexByX = new Map();
        numericSeries.forEach((p, idx) => {
            if (yMin === null || p.y < yMin) yMin = p.y;
            if (yMax === null || p.y > yMax) yMax = p.y;
            if (!indexByX.has(p.x)) indexByX.set(p.x, idx);
        });
        const totalPoints = numericSeries.length;
        const lastIndex = lastPoint ? indexByX.get(lastPoint.x) : null;
        const peakIndex = peakPoint ? indexByX.get(peakPoint.x) : null;
        const isNearRight = (idx) => idx !== null && idx >= Math.max(0, totalPoints - 3);
        const isNearLeft = (idx) => idx !== null && idx <= 1;
        const closeInX = lastIndex !== null && peakIndex !== null
            ? Math.abs(lastIndex - peakIndex) <= Math.max(2, Math.floor(totalPoints * 0.03))
            : false;
        const yRange = (yMin !== null && yMax !== null) ? (yMax - yMin) : 0;
        const closeInY = lastPoint && peakPoint && yRange > 0
            ? Math.abs(lastPoint.y - peakPoint.y) <= yRange * 0.08
            : false;

        let nowOffsetX = isNearRight(lastIndex) ? -72 : -44;
        if (isNearLeft(lastIndex)) nowOffsetX = -8;
        let peakOffsetX = isNearRight(peakIndex) ? -120 : -60;
        if (isNearLeft(peakIndex)) peakOffsetX = -8;
        let nowOffsetY = 12;
        let peakOffsetY = -14;
        if (closeInX || closeInY) {
            nowOffsetY = 22;
            peakOffsetY = -28;
            if (!isNearLeft(peakIndex) && !isNearRight(peakIndex)) peakOffsetX = -30;
            if (!isNearLeft(lastIndex) && !isNearRight(lastIndex)) nowOffsetX = -54;
            if (!isNearLeft(peakIndex) && !isNearLeft(lastIndex) && Math.abs(nowOffsetX - peakOffsetX) < 16) {
                peakOffsetX = nowOffsetX - 20;
            }
        }

        const ddMidX = maxDDWindow ? (maxDDWindow.start + (maxDDWindow.end - maxDDWindow.start) / 2) : null;
        latestAnnotationState = {
            showMarkers,
            ddAnnotation,
            baselineValue,
            currentView,
            formatValue,
            formatTransferMoney,
            lastPoint,
            peakPoint,
            nowOffsetX,
            nowOffsetY,
            peakOffsetX,
            peakOffsetY,
            transferMarkers,
            ddMidX,
            yMax,
        };

        const isDark = document.documentElement.classList.contains('dark-mode');
        const axisLabelColor = isDark ? '#94a3b8' : '#64748b';
        const finalAnnotations = buildFinalAnnotations(latestAnnotationState, isDark);

        const yAxisFormatter = currentView === 'percent'
            ? ((val) => {
                const num = Number(val);
                if (!Number.isFinite(num)) return '--';
                return `${num >= 0 ? '+' : ''}${num.toFixed(2)}%`;
            })
            : ((val) => {
                const num = Number(val);
                if (!Number.isFinite(num)) return '--';
                return `$${num.toLocaleString()}`;
            });
        latestYAxisFormatter = yAxisFormatter;

        if (!chart) {
            const themeMode = isDark ? 'dark' : 'light';
            const gridColor = isDark ? '#334155' : '#cbd5e1';

            const options = {
                chart: { type: 'area', height: '100%', background: 'transparent', toolbar: { show: false } },
                theme: { mode: themeMode },
                series: chartSeries,
                xaxis: {
                    type: 'datetime',
                    labels: {
                        style: { colors: axisLabelColor, fontSize: '10px' },
                        formatter: formatXAxisLabel,
                    },
                },
                yaxis: { labels: { formatter: yAxisFormatter, style: { colors: axisLabelColor, fontSize: '10px' } } },
                stroke: {
                    curve: 'smooth',
                    width: showIdeal ? [2, 3] : [2],
                    dashArray: showIdeal ? [0, 7] : [0],
                    colors: showIdeal ? ['#0ea5e9', '#8b5cf6'] : ['#0ea5e9'],
                },
                fill: {
                    type: showIdeal ? ['gradient', 'solid'] : ['gradient'],
                    opacity: showIdeal ? [0.5, 1] : [0.5],
                    gradient: { shadeIntensity: 1, opacityFrom: 0.5, opacityTo: 0.1, stops: [0, 90, 100] },
                },
                colors: showIdeal ? ['#0ea5e9', '#8b5cf6'] : ['#0ea5e9'],
                markers: { size: 0, hover: { size: 5 } },
                dataLabels: { enabled: false },
                grid: { borderColor: gridColor, strokeDashArray: 2 },
                annotations: finalAnnotations,
                legend: {
                    show: true,
                    position: 'top',
                    horizontalAlign: 'left',
                    labels: { colors: isDark ? '#a1a1aa' : '#4b5563' },
                },
                tooltip: {
                    x: {
                        formatter: (value) => {
                            const ts = Number(value);
                            return Number.isFinite(ts) ? chartTooltipFormatter.format(ts) : '--';
                        },
                    },
                },
            };
            chart = new window.ApexCharts(container, options);
            chart.render();
        } else {
            chart.updateOptions({
                series: chartSeries,
                xaxis: {
                    labels: {
                        style: { colors: axisLabelColor, fontSize: '10px' },
                        formatter: formatXAxisLabel,
                    },
                },
                yaxis: { labels: { formatter: yAxisFormatter, style: { colors: axisLabelColor, fontSize: '10px' } } },
                annotations: finalAnnotations,
                stroke: {
                    curve: 'smooth',
                    width: showIdeal ? [2, 3] : [2],
                    dashArray: showIdeal ? [0, 7] : [0],
                    colors: showIdeal ? ['#0ea5e9', '#8b5cf6'] : ['#0ea5e9'],
                },
                fill: {
                    type: showIdeal ? ['gradient', 'solid'] : ['gradient'],
                    opacity: showIdeal ? [0.5, 1] : [0.5],
                    gradient: { shadeIntensity: 1, opacityFrom: 0.5, opacityTo: 0.1, stops: [0, 90, 100] },
                },
                colors: showIdeal ? ['#0ea5e9', '#8b5cf6'] : ['#0ea5e9'],
            });
        }
    }

    function fadeChart() {
        const container = document.getElementById('chart-container');
        if (!container) return;
        if (fadeTimer !== null) {
            clearTimeout(fadeTimer);
            fadeTimer = null;
        }
        container.classList.add('fade-swap');
        fadeTimer = setTimeout(() => {
            fadeTimer = null;
            container.classList.remove('fade-swap');
        }, 160);
    }

    return {
        updateChartsTheme,
        updateVolatilityChart,
        updateVolatilityMeta,
        updateEquityChart,
        fadeChart,
    };
}

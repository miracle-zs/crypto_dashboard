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

export function createMonitorCharts({ getDailyTargetValue, sharedFormatPct }) {
    let chart = null;
    let volSparkChart = null;

    function updateChartsTheme(dark) {
        const themeMode = dark ? 'dark' : 'light';
        const gridColor = dark ? '#334155' : '#cbd5e1';
        const legendColor = dark ? '#a1a1aa' : '#4b5563';

        if (chart) {
            chart.updateOptions({
                theme: { mode: themeMode },
                grid: { borderColor: gridColor },
                legend: { labels: { colors: legendColor } },
            });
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
                        formatter: (value) => chartDateTimeFormatter.format(value),
                    },
                    y: { formatter: (val) => `${parseFloat(val).toFixed(2)}%` },
                },
            };
            volSparkChart = new window.ApexCharts(container, options);
            volSparkChart.render();
        } else {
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
            if (currentView === 'percent') {
                if (val > 0) return `+${val.toFixed(2)}%`;
                if (val < 0) return `${val.toFixed(2)}%`;
                return '0.00%';
            }
            return `$${Number(val).toLocaleString(undefined, { maximumFractionDigits: 2 })}`;
        };
        const formatTransferMoney = (val) => (
            `$${Math.abs(Number(val)).toLocaleString(undefined, { maximumFractionDigits: 2 })}`
        );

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
        const annotations = { xaxis: ddAnnotation.xaxis || [], yaxis: [], points: [] };

        if (baselineValue !== null && Number.isFinite(baselineValue)) {
            const baseLabel = currentView === 'percent' ? 'BASE 0.00%' : `BASE ${formatValue(baselineValue)}`;
            annotations.yaxis.push({
                y: baselineValue,
                borderColor: '#94a3b8',
                strokeDashArray: 4,
                label: {
                    text: baseLabel,
                    style: { color: '#0f172a', background: '#e2e8f0', fontSize: '10px', fontWeight: 700 },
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
                    borderColor: '#0ea5e9',
                    style: { color: '#0f172a', background: '#bae6fd', fontSize: '10px', fontWeight: 700 },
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
                    borderColor: '#f59e0b',
                    style: { color: '#0f172a', background: '#fde68a', fontSize: '10px', fontWeight: 700 },
                    offsetY: peakOffsetY,
                    offsetX: peakOffsetX,
                },
            });
        }

        for (const transfer of transferMarkers) {
            const isDeposit = transfer.amount > 0;
            const sign = isDeposit ? '+' : '-';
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
                    borderColor: isDeposit ? '#16a34a' : '#dc2626',
                    style: {
                        color: '#0f172a',
                        background: isDeposit ? '#bbf7d0' : '#fecaca',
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
                    borderColor: '#dc2626',
                    style: { color: '#111827', background: '#fecaca', fontSize: '10px', fontWeight: 700 },
                    offsetY: 8,
                },
            });
        }

        const finalAnnotations = showMarkers ? annotations : { xaxis: [], yaxis: [], points: [] };
        const yAxisFormatter = currentView === 'percent'
            ? ((val) => `${val >= 0 ? '+' : ''}${parseFloat(val).toFixed(2)}%`)
            : ((val) => `$${parseFloat(val).toLocaleString()}`);

        if (!chart) {
            const isDark = document.documentElement.classList.contains('dark-mode');
            const themeMode = isDark ? 'dark' : 'light';
            const gridColor = isDark ? '#334155' : '#cbd5e1';

            const options = {
                chart: { type: 'area', height: '100%', background: 'transparent', toolbar: { show: false } },
                theme: { mode: themeMode },
                series: chartSeries,
                xaxis: {
                    type: 'datetime',
                    labels: {
                        style: { colors: '#64748b', fontSize: '10px' },
                        formatter: (_value, timestamp) => {
                            const d = new Date(timestamp);
                            if (['1w', '1m', '1y'].includes(currentTimeRange)) {
                                return chartDateTimeFormatter.format(timestamp);
                            }
                            if (d.getHours() === 0 && d.getMinutes() === 0) {
                                return chartDateFormatter.format(timestamp);
                            }
                            return chartTimeFormatter.format(timestamp);
                        },
                    },
                },
                yaxis: { labels: { formatter: yAxisFormatter, style: { colors: '#64748b', fontSize: '10px' } } },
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
                    x: { formatter: (value) => chartTooltipFormatter.format(value) },
                },
            };
            chart = new window.ApexCharts(document.querySelector('#chart-container'), options);
            chart.render();
        } else {
            chart.updateOptions({
                series: chartSeries,
                yaxis: { labels: { formatter: yAxisFormatter, style: { colors: '#64748b', fontSize: '10px' } } },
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
        container.classList.add('fade-swap');
        setTimeout(() => container.classList.remove('fade-swap'), 160);
    }

    return {
        updateChartsTheme,
        updateVolatilityChart,
        updateVolatilityMeta,
        updateEquityChart,
        fadeChart,
    };
}

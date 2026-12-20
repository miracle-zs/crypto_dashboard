const HOURLY_CATEGORIES = Array.from({ length: 24 }, (_, i) => i);

export function createDashboardCharts({ escapeHtml, formatUsd, toFiniteNumber }) {
    let equityChartInstance = null;
    let durationChartInstance = null;
    let hourlyChartInstance = null;
    let dailyTradesChartInstance = null;
    let latestDailyDates = [];
    let lastEquityChartSignature = null;
    let lastDurationChartSignature = null;
    let lastHourlyChartSignature = null;
    let lastDailyTradesChartSignature = null;

    function isDarkThemeActive() {
        return document.documentElement.classList.contains('dark-mode')
            || document.body.classList.contains('dark-mode');
    }

    function getChartThemePalette(dark) {
        return {
            mode: dark ? 'dark' : 'light',
            borderColor: dark ? '#27272a' : '#d6d0c4',
            axisLabelColor: dark ? '#a1a1aa' : '#4b5563',
            legendLabelColor: dark ? '#a1a1aa' : '#4b5563',
            titleColor: dark ? '#a1a1aa' : '#4b5563',
        };
    }

    function buildEquityXAxis(axisLabelColor) {
        return {
            // A category axis measures every label even when labels are hidden.
            type: 'numeric',
            tickAmount: 6,
            labels: { style: { colors: axisLabelColor }, show: false },
            axisBorder: { show: false },
            axisTicks: { show: false },
        };
    }

    function buildEquityYAxis(axisLabelColor) {
        return {
            labels: {
                style: { colors: axisLabelColor },
                formatter: (value) => {
                    const n = Number(value);
                    return Number.isFinite(n) ? `$${(n / 1000).toFixed(1)}k` : '--';
                },
            },
        };
    }

    function buildDurationXAxis(axisLabelColor, titleColor) {
        return {
            type: 'numeric',
            tickAmount: 10,
            labels: {
                style: { colors: axisLabelColor },
                formatter: (val) => {
                    const n = Number(val);
                    if (!Number.isFinite(n)) return '';
                    return n < 60 ? `${n.toFixed(0)}m` : `${(n / 60).toFixed(1)}h`;
                },
            },
            title: { text: 'Duration', style: { color: titleColor, fontSize: '11px' } },
        };
    }

    function buildDurationYAxis(axisLabelColor) {
        return {
            labels: {
                style: { colors: axisLabelColor },
                formatter: (val) => {
                    const n = Number(val);
                    return Number.isFinite(n) ? `$${n.toFixed(0)}` : '--';
                },
            },
        };
    }

    function buildDurationTooltip(mode) {
        return {
            theme: mode,
            custom({ seriesIndex, dataPointIndex, w }) {
                const data = w?.config?.series?.[seriesIndex]?.data?.[dataPointIndex];
                if (!data) return '';
                const safeSymbol = escapeHtml(data.symbol || '--');
                const safeTime = escapeHtml(data.time || '--');
                const pnlVal = Number(data.y);
                const formattedPnl = formatUsd(pnlVal, 2);
                return `
                    <div class="chart-tooltip-card px-2.5 py-1.5 rounded text-xs">
                        <div class="font-bold">${safeSymbol}</div>
                        <div class="muted-copy">Time: ${safeTime}</div>
                        <div class="${Number.isFinite(pnlVal) && pnlVal >= 0 ? 'text-pos' : 'text-neg'} font-mono">PnL: ${escapeHtml(formattedPnl)}</div>
                    </div>
                `;
            },
        };
    }

    function buildHourlyXAxis(axisLabelColor) {
        return {
            categories: HOURLY_CATEGORIES,
            labels: {
                style: { colors: axisLabelColor, fontSize: '11px' },
                formatter(val) {
                    return val % 4 === 0 ? `${val}h` : '';
                },
            },
            axisBorder: { show: false },
            axisTicks: { show: false },
        };
    }

    function buildHourlyYAxis(axisLabelColor) {
        return {
            labels: {
                style: { colors: axisLabelColor, fontSize: '11px' },
                formatter: (val) => {
                    const n = Number(val);
                    if (!Number.isFinite(n)) return '--';
                    return n >= 1000 || n <= -1000
                        ? `${(n / 1000).toFixed(1)}k`
                        : n.toFixed(0);
                },
            },
        };
    }

    function buildHourlyTooltip(mode) {
        return {
            theme: mode,
            y: {
                formatter(val) {
                    const n = Number(val);
                    return Number.isFinite(n) ? `$${n.toLocaleString()}` : '--';
                },
            },
        };
    }

    function buildDailyTradesXAxis(dates, axisLabelColor) {
        return {
            categories: dates,
            labels: {
                style: { colors: axisLabelColor, fontSize: '10px' },
                rotate: -45,
                rotateAlways: true,
            },
            axisBorder: { show: false },
            axisTicks: { show: false },
        };
    }

    function buildDailyTradesYAxes(axisLabelColor) {
        return [
            {
                title: {
                    text: '数量',
                    style: { color: '#0ea5e9', fontSize: '11px' },
                },
                labels: {
                    style: { colors: axisLabelColor, fontSize: '11px' },
                    formatter: (val) => {
                        const n = Number(val);
                        return Number.isFinite(n) ? n.toFixed(0) : '--';
                    },
                },
            },
            {
                opposite: true,
                title: {
                    text: '金额',
                    style: { color: '#f59e0b', fontSize: '11px' },
                },
                labels: {
                    style: { colors: axisLabelColor, fontSize: '11px' },
                    formatter: (val) => {
                        const n = Number(val);
                        if (!Number.isFinite(n)) return '--';
                        return n >= 1000 ? `${(n / 1000).toFixed(0)}k` : n.toFixed(0);
                    },
                },
            },
        ];
    }

    function buildDailyTradesTooltip(mode) {
        return {
            theme: mode,
            shared: true,
            intersect: false,
            y: {
                formatter(val, { seriesIndex }) {
                    if (val === undefined || val === null) return '';
                    const n = Number(val);
                    if (!Number.isFinite(n)) return '--';
                    if (seriesIndex === 0) return `${n.toFixed(0)} 笔`;
                    return `$${n.toLocaleString()}`;
                },
            },
        };
    }

    function updateDashboardChartsTheme(dark) {
        if (typeof window.ApexCharts !== 'function') return;
        const { mode, borderColor, axisLabelColor, legendLabelColor, titleColor } = getChartThemePalette(dark);

        if (equityChartInstance) {
            equityChartInstance.updateOptions({
                theme: { mode },
                grid: { borderColor, strokeDashArray: 4 },
                tooltip: { theme: mode },
                xaxis: buildEquityXAxis(axisLabelColor),
                yaxis: buildEquityYAxis(axisLabelColor),
            });
        }
        if (durationChartInstance) {
            durationChartInstance.updateOptions({
                theme: { mode },
                grid: {
                    borderColor,
                    strokeDashArray: 4,
                    xaxis: { lines: { show: true } },
                    yaxis: { lines: { show: true } },
                },
                tooltip: buildDurationTooltip(mode),
                legend: { labels: { colors: legendLabelColor } },
                xaxis: buildDurationXAxis(axisLabelColor, titleColor),
                yaxis: buildDurationYAxis(axisLabelColor),
            });
        }
        if (hourlyChartInstance) {
            hourlyChartInstance.updateOptions({
                theme: { mode },
                grid: {
                    borderColor,
                    strokeDashArray: 4,
                    yaxis: { lines: { show: true } },
                    xaxis: { lines: { show: false } },
                },
                tooltip: buildHourlyTooltip(mode),
                xaxis: buildHourlyXAxis(axisLabelColor),
                yaxis: buildHourlyYAxis(axisLabelColor),
            });
        }
        if (dailyTradesChartInstance) {
            dailyTradesChartInstance.updateOptions({
                theme: { mode },
                grid: { borderColor, strokeDashArray: 4 },
                tooltip: buildDailyTradesTooltip(mode),
                legend: { labels: { colors: legendLabelColor } },
                xaxis: buildDailyTradesXAxis(latestDailyDates, axisLabelColor),
                yaxis: buildDailyTradesYAxes(axisLabelColor),
            });
        }
    }

    function renderEquityChart(container, dataPointsRaw) {
        const dataPoints = Array.isArray(dataPointsRaw)
            ? dataPointsRaw.map((v) => toFiniteNumber(v, 0))
            : [];
        const sig = JSON.stringify(dataPoints);
        if (equityChartInstance && sig === lastEquityChartSignature) {
            return;
        }
        lastEquityChartSignature = sig;
        const series = [{ name: '累计净盈亏 (PnL)', data: dataPoints.map((y, x) => ({ x, y })) }];

        const { mode, borderColor, axisLabelColor } = getChartThemePalette(isDarkThemeActive());

        if (equityChartInstance) {
            equityChartInstance.updateOptions({
                xaxis: buildEquityXAxis(axisLabelColor),
                series,
            });
            return;
        }

        const options = {
            chart: {
                animations: { enabled: false },
                type: 'area',
                height: 250,
                toolbar: { show: false },
                background: 'transparent',
                fontFamily: 'Space Mono',
            },
            series,
            theme: { mode },
            stroke: { curve: 'straight', width: 2.25, colors: ['#0ea5e9'] },
            fill: {
                type: 'gradient',
                gradient: {
                    shadeIntensity: 1,
                    opacityFrom: 0.7,
                    opacityTo: 0.1,
                    stops: [0, 90, 100],
                    colorStops: [{ offset: 0, color: '#0ea5e9', opacity: 0.5 }, { offset: 100, color: '#0ea5e9', opacity: 0 }],
                },
            },
            dataLabels: { enabled: false },
            grid: { borderColor, strokeDashArray: 4 },
            xaxis: buildEquityXAxis(axisLabelColor),
            yaxis: buildEquityYAxis(axisLabelColor),
            tooltip: { theme: mode, x: { formatter: value => value === 0 ? 'Start' : String(value) } },
        };

        equityChartInstance = new window.ApexCharts(container, options);
        equityChartInstance.render();
    }

    function renderDurationChart(container, durationPointsRaw) {
        const durationPoints = Array.isArray(durationPointsRaw) ? durationPointsRaw : [];
        const wins = [];
        const losses = [];

        durationPoints.forEach((p) => {
            if (!p || typeof p !== 'object') return;
            const xVal = toFiniteNumber(p.x, 0);
            const yVal = toFiniteNumber(p.y, 0);
            const payload = {
                x: xVal,
                y: yVal,
                symbol: p.symbol || '--',
                time: p.time || '--',
            };
            if (yVal > 0) {
                wins.push(payload);
            } else if (yVal < 0) {
                losses.push(payload);
            }
        });

        const sig = JSON.stringify([wins, losses]);
        if (durationChartInstance && sig === lastDurationChartSignature) {
            return;
        }
        lastDurationChartSignature = sig;

        if (durationChartInstance) {
            durationChartInstance.updateSeries([
                { name: 'Wins', data: wins },
                { name: 'Losses', data: losses },
            ]);
            return;
        }

        const { mode, borderColor, axisLabelColor, legendLabelColor, titleColor } = getChartThemePalette(isDarkThemeActive());
        const options = {
            chart: {
                animations: { enabled: false },
                type: 'scatter',
                height: 200,
                toolbar: { show: false },
                background: 'transparent',
                fontFamily: 'Space Mono',
                zoom: { enabled: true, type: 'xy' },
            },
            theme: { mode },
            series: [
                { name: 'Wins', data: wins },
                { name: 'Losses', data: losses },
            ],
            colors: ['#10b981', '#ef4444'],
            grid: {
                borderColor,
                strokeDashArray: 4,
                xaxis: { lines: { show: true } },
                yaxis: { lines: { show: true } },
            },
            xaxis: buildDurationXAxis(axisLabelColor, titleColor),
            yaxis: buildDurationYAxis(axisLabelColor),
            legend: { labels: { colors: legendLabelColor } },
            markers: { size: 4, strokeWidth: 0, hover: { size: 6 } },
            tooltip: buildDurationTooltip(mode),
        };

        durationChartInstance = new window.ApexCharts(container, options);
        durationChartInstance.render();
    }

    function renderHourlyChart(container, hourlyPnlRaw) {
        const source = Array.isArray(hourlyPnlRaw) ? hourlyPnlRaw : [];
        const hourlyPnL = Array.from({ length: 24 }, (_, i) => toFiniteNumber(source[i], 0));
        const sig = JSON.stringify(hourlyPnL);
        if (hourlyChartInstance && sig === lastHourlyChartSignature) {
            return;
        }
        lastHourlyChartSignature = sig;

        if (hourlyChartInstance) {
            hourlyChartInstance.updateSeries([{
                name: 'Net PnL',
                data: hourlyPnL,
            }]);
            return;
        }

        const { mode, borderColor, axisLabelColor } = getChartThemePalette(isDarkThemeActive());
        const options = {
            chart: {
                animations: { enabled: false },
                type: 'bar',
                height: 200,
                toolbar: { show: false },
                fontFamily: 'Space Mono',
                background: 'transparent',
            },
            theme: { mode },
            series: [{
                name: 'Net PnL',
                data: hourlyPnL,
            }],
            colors: ['#0ea5e9'],
            plotOptions: {
                bar: {
                    borderRadius: 2,
                    columnWidth: '60%',
                    colors: {
                        ranges: [{
                            from: -Infinity,
                            to: -0.01,
                            color: '#ef4444',
                        }, {
                            from: 0,
                            to: Infinity,
                            color: '#10b981',
                        }],
                    },
                },
            },
            dataLabels: { enabled: false },
            grid: {
                borderColor,
                strokeDashArray: 4,
                yaxis: { lines: { show: true } },
                xaxis: { lines: { show: false } },
            },
            xaxis: buildHourlyXAxis(axisLabelColor),
            yaxis: buildHourlyYAxis(axisLabelColor),
            tooltip: buildHourlyTooltip(mode),
        };

        hourlyChartInstance = new window.ApexCharts(container, options);
        hourlyChartInstance.render();
    }

    function renderDailyTradesChart(container, dailyStats) {
        const safeStats = Array.isArray(dailyStats) ? dailyStats : [];

        const sortedData = [...safeStats].reverse();
        const recentData = sortedData.slice(-14);

        const dates = recentData.map((d) => {
            const raw = String(d?.date || '');
            if (raw.length === 8) {
                return `${raw.slice(4, 6)}-${raw.slice(6, 8)}`;
            }
            return raw.substring(5);
        });
        const tradeCounts = recentData.map((d) => toFiniteNumber(d?.trade_count, 0));
        const totalAmounts = recentData.map((d) => toFiniteNumber(d?.total_amount, 0));
        const sig = JSON.stringify([dates, tradeCounts, totalAmounts]);
        if (dailyTradesChartInstance && sig === lastDailyTradesChartSignature) {
            return;
        }
        lastDailyTradesChartSignature = sig;
        latestDailyDates = dates;

        const { mode, borderColor, axisLabelColor, legendLabelColor } = getChartThemePalette(isDarkThemeActive());

        if (dailyTradesChartInstance) {
            dailyTradesChartInstance.updateOptions({
                xaxis: buildDailyTradesXAxis(dates, axisLabelColor),
                series: [
                    { name: '开单数量', type: 'column', data: tradeCounts },
                    { name: '开单金额', type: 'column', data: totalAmounts },
                ],
            });
            return;
        }

        const options = {
            chart: {
                animations: { enabled: false },
                type: 'bar',
                height: 180,
                toolbar: { show: false },
                fontFamily: 'Space Mono',
                background: 'transparent',
            },
            theme: { mode },
            series: [
                { name: '开单数量', type: 'column', data: tradeCounts },
                { name: '开单金额', type: 'column', data: totalAmounts },
            ],
            colors: ['#0ea5e9', '#f59e0b'],
            stroke: {
                width: 2,
                colors: ['transparent'],
            },
            plotOptions: {
                bar: {
                    borderRadius: 2,
                    columnWidth: '64%',
                },
            },
            dataLabels: { enabled: false },
            tooltip: buildDailyTradesTooltip(mode),
            grid: {
                borderColor,
                strokeDashArray: 4,
            },
            xaxis: buildDailyTradesXAxis(dates, axisLabelColor),
            yaxis: buildDailyTradesYAxes(axisLabelColor),
            legend: {
                show: true,
                position: 'top',
                horizontalAlign: 'right',
                fontSize: '11px',
                labels: { colors: legendLabelColor },
                markers: { width: 8, height: 8 },
            },
        };

        dailyTradesChartInstance = new window.ApexCharts(container, options);
        dailyTradesChartInstance.render();
    }

    // A poll can replace pending data before the user scrolls to a chart.
    const pending = new Map();
    const observer = new IntersectionObserver(async (entries) => {
        for (const { target, isIntersecting } of entries) {
            if (!isIntersecting) continue;
            observer.unobserve(target);
            const { render, data } = pending.get(target);
            pending.delete(target);
            render(target, data);
            await new Promise(requestAnimationFrame);
        }
    }, { rootMargin: '120px 0px' });

    document.getElementById('apexcharts-script').addEventListener('load', () => {
        for (const target of pending.keys()) observer.observe(target);
    }, { once: true });

    function schedule(id, render) {
        const target = document.getElementById(id);
        return data => {
            pending.set(target, { render, data });
            if (window.ApexCharts) observer.observe(target);
        };
    }

    return {
        renderEquityChart: schedule('equityChart', renderEquityChart),
        renderDurationChart: schedule('durationChart', renderDurationChart),
        renderHourlyChart: schedule('hourlyChart', renderHourlyChart),
        renderDailyTradesChart: schedule('dailyTradesChart', renderDailyTradesChart),
        updateDashboardChartsTheme,
    };
}

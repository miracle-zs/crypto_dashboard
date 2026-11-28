(function (global) {
    'use strict';

    const {
        escapeHtml,
        fetchJson,
        adminFetch,
        showToast,
        updateLastUpdated,
        initThemeToggle,
        formatUsd,
        formatPct,
        debounce,
        createIconsIn,
    } = global;

    if (global.lucide && typeof global.lucide.createIcons === 'function') {
        global.lucide.createIcons({ attrs: { 'stroke-width': 1.6 } });
    }

    // ============================================
    // 1. 数据获取 (Fetch from API)
    // ============================================

    const DASHBOARD_UPDATE_INTERVAL = 60000;
    const TRADE_LOG_MOBILE_COLLAPSE_LIMIT = 6;
    const TRADE_PAGE_SIZE = 10;
    const mobileMediaQuery = window.matchMedia('(max-width: 767px)');
    let warnedConfig = false;
    let latestTrades = [];
    let tradeLogMobileExpanded = false;
    let tradePageOffset = 0;
    let lastValidTradePageOffset = 0;
    let tradePageHasNext = false;
    let totalTradePages = 1;
    let dashboardRequestSeq = 0;
    let dashboardAbortController = null;
    let tradePageRequestSeq = 0;
    let tradePageAbortController = null;
    let dashboardPollTimer = null;
    let lastDashboardFetchAt = 0;
    let lastModalTriggerEl = null;

    function toFiniteNumber(value, fallback = 0) {
        if (value === null || value === undefined || value === '') return fallback;
        const num = Number(value);
        return Number.isFinite(num) ? num : fallback;
    }

    function toggleTradeLogMobile() {
        tradeLogMobileExpanded = !tradeLogMobileExpanded;
        renderTable(latestTrades);
    }

    function goToPrevTradePage() {
        if (tradePageOffset <= 0) return;
        tradePageOffset = Math.max(0, tradePageOffset - TRADE_PAGE_SIZE);
        tradeLogMobileExpanded = false;
        fetchTradesPage();
    }

    function goToNextTradePage() {
        if (!tradePageHasNext) return;
        tradePageOffset += TRADE_PAGE_SIZE;
        tradeLogMobileExpanded = false;
        fetchTradesPage();
    }

    function jumpToTradePage() {
        const selectEl = document.getElementById('trade-page-select');
        if (!selectEl) return;
        const page = parseInt(String(selectEl.value || '').trim(), 10);
        if (!Number.isFinite(page) || page < 1) {
            return;
        }
        tradePageOffset = (page - 1) * TRADE_PAGE_SIZE;
        tradeLogMobileExpanded = false;
        fetchTradesPage({ suppressOutOfRangeAlert: false });
    }

    function renderTradePageOptions() {
        const selectEl = document.getElementById('trade-page-select');
        if (!selectEl) return;
        const currentPage = Math.floor(tradePageOffset / TRADE_PAGE_SIZE) + 1;
        const pages = Math.max(1, totalTradePages);
        const existing = Number(selectEl.dataset.pageCount || 0);
        if (existing !== pages) {
            const options = [];
            for (let i = 1; i <= pages; i++) {
                options.push(`<option value="${i}">第 ${i} 页</option>`);
            }
            selectEl.innerHTML = options.join('');
            selectEl.dataset.pageCount = String(pages);
        }
        selectEl.value = String(Math.min(currentPage, pages));
    }

    function updateTradePagination(visibleCount) {
        const pageInfoEl = document.getElementById('trade-page-info');
        const prevBtn = document.getElementById('trade-page-prev');
        const nextBtn = document.getElementById('trade-page-next');
        if (!pageInfoEl || !prevBtn || !nextBtn) return;

        const pageNumber = Math.floor(tradePageOffset / TRADE_PAGE_SIZE) + 1;
        if (visibleCount > 0) {
            const start = tradePageOffset + 1;
            const end = tradePageOffset + visibleCount;
            pageInfoEl.textContent = `第 ${pageNumber} 页 · ${start}-${end}`;
        } else {
            pageInfoEl.textContent = `第 ${pageNumber} 页 · 0 条`;
        }

        prevBtn.disabled = tradePageOffset <= 0;
        nextBtn.disabled = !tradePageHasNext;
        renderTradePageOptions();
    }

    async function fetchTradesPage(options = {}) {
        const suppressOutOfRangeAlert = Boolean(options.suppressOutOfRangeAlert);
        const requestSeq = ++tradePageRequestSeq;
        if (tradePageAbortController) {
            tradePageAbortController.abort();
        }
        tradePageAbortController = typeof AbortController === 'function' ? new AbortController() : null;

        try {
            const tradesUrl = `/api/trades?limit=${TRADE_PAGE_SIZE + 1}&offset=${tradePageOffset}`;
            const fetchOptions = tradePageAbortController ? { signal: tradePageAbortController.signal } : {};
            const tradesRaw = await fetchJson(tradesUrl, fetchOptions);
            if (requestSeq !== tradePageRequestSeq) return;

            const tradesWithProbe = Array.isArray(tradesRaw) ? tradesRaw : [];
            tradePageHasNext = tradesWithProbe.length > TRADE_PAGE_SIZE;
            const tradesData = tradePageHasNext
                ? tradesWithProbe.slice(-TRADE_PAGE_SIZE)
                : tradesWithProbe;

            if (tradesData.length === 0 && tradePageOffset > 0) {
                const attemptedOffset = tradePageOffset;
                tradePageOffset = lastValidTradePageOffset;
                tradePageHasNext = false;
                if (!suppressOutOfRangeAlert) {
                    showToast("页码超出范围，已返回最近可用页。", "warn");
                }
                if (attemptedOffset !== tradePageOffset) {
                    return fetchTradesPage({ suppressOutOfRangeAlert: true });
                }
            }
            if (tradesData.length > 0 || tradePageOffset === 0) {
                lastValidTradePageOffset = tradePageOffset;
            }

            latestTrades = tradesData;
            renderTable(latestTrades);
            updateTradePagination(latestTrades.length);
        } catch (error) {
            if (error && error.name === 'AbortError') return;
            console.error("Error fetching trades page:", error);
            showToast("交易记录加载失败，请稍后重试", "error");
        }
    }

    async function fetchDashboardData() {
        const requestSeq = ++dashboardRequestSeq;
        if (dashboardAbortController) {
            dashboardAbortController.abort();
        }
        dashboardAbortController = typeof AbortController === 'function' ? new AbortController() : null;

        const tradesPromise = fetchTradesPage({ suppressOutOfRangeAlert: true });

        try {
            const fetchOptions = dashboardAbortController ? { signal: dashboardAbortController.signal } : {};
            // Parallel fetching for performance
            const [status, summaryData, aggregatesData, dailyStatsData] = await Promise.all([
                fetchJson('/api/status', fetchOptions),
                fetchJson('/api/summary', fetchOptions),
                fetchJson('/api/trades-aggregates', fetchOptions),
                fetchJson('/api/daily-stats', fetchOptions)
            ]);
            if (requestSeq !== dashboardRequestSeq) return;

            if (status && status.configured === false) {
                if (!warnedConfig) {
                    showToast("System Warning: API Keys not configured in .env file", "warn");
                    warnedConfig = true;
                }
            }

            updateUI(summaryData, dailyStatsData, aggregatesData);
            loadAccountBalance();
            loadFundingSummary();
            await tradesPromise;
            if (requestSeq !== dashboardRequestSeq) return;
            lastDashboardFetchAt = Date.now();
            updateLastUpdated();
        } catch (error) {
            if (error && error.name === 'AbortError') return;
            console.error("Error fetching data:", error);
            showToast("仪表盘数据加载失败，请稍后重试", "error");
        }
    }

    async function loadAccountBalance() {
        const balanceEl = document.getElementById('disp-balance');
        if (!balanceEl) return;

        try {
            const history = await fetchJson('/api/balance-history?time_range=1h', { cache: 'no-store' });
            const latest = Array.isArray(history) && history.length
                ? history[history.length - 1]
                : null;
            balanceEl.textContent = latest ? formatUsd(latest.value) : '--';
        } catch (error) {
            console.error('Error fetching account balance:', error);
            balanceEl.textContent = '--';
        }
    }

    async function loadFundingSummary() {
        const amountEl = document.getElementById('disp-funding');
        const rangeEl = document.getElementById('funding-range');
        if (!amountEl || !rangeEl) return;
        try {
            const data = await fetchJson('/api/funding-summary');
            if (!data || !data.record_count || data.amount == null || !Number.isFinite(Number(data.amount))) {
                amountEl.textContent = '--';
                rangeEl.textContent = '暂无已记录流水；不代表资金费为零。';
                return;
            }
            const amount = Number(data.amount);
            amountEl.textContent = `${amount > 0 ? '+' : ''}${amount.toLocaleString(undefined, { maximumFractionDigits: 2 })} USDT`;
            const date = ms => new Date(ms).toLocaleDateString('zh-CN', { timeZone: 'Asia/Shanghai' });
            rangeEl.textContent = `已记录 ${data.record_count} 笔 · ${date(data.first_record_ms)}–${date(data.last_record_ms)}`;
        } catch (error) {
            amountEl.textContent = '--';
            rangeEl.textContent = '资金费读取失败';
        }
    }

    // ============================================
    // 2. UI 更新逻辑
    // ============================================
    function updateUI(stats, dailyStats, aggregates) {
        const safeStats = stats && typeof stats === 'object' ? stats : {};
        const tradeAggregates = aggregates && typeof aggregates === 'object' ? aggregates : {};
        const totalTrades = Math.max(0, toFiniteNumber(safeStats.total_trades, 0));
        totalTradePages = Math.max(1, Math.ceil(totalTrades / TRADE_PAGE_SIZE));
        applyMood(safeStats);

        // 交易盈亏与账户余额是不同口径。
        const totalPnl = toFiniteNumber(safeStats.total_pnl, NaN);
        const pnlEl = document.getElementById('disp-pnl');
        if (pnlEl) {
            pnlEl.textContent = formatUsd(totalPnl);
            pnlEl.className = `text-l2 font-bold pulse-text ${Number.isFinite(totalPnl) && totalPnl < 0 ? 'text-red-500' : 'text-green-400'}`;
        }

        // This fixed capital is the displayed ROI basis.
        const initialCapital = 24000;
        const roi = initialCapital > 0 && Number.isFinite(totalPnl) ? (totalPnl / initialCapital) * 100 : NaN;
        const roiEl = document.getElementById('disp-roi');
        if (roiEl) {
            roiEl.textContent = formatPct(roi, 2);
            roiEl.className = `text-l2 font-bold ${Number.isFinite(roi) && roi < 0 ? 'text-red-500' : 'text-green-400'}`;
        }

        const feesEl = document.getElementById('disp-fees');
        if (feesEl) feesEl.textContent = formatUsd(safeStats.total_fees);
        const winsEl = document.getElementById('disp-wins');
        if (winsEl) winsEl.textContent = String(toFiniteNumber(safeStats.win_count, 0));
        const lossesEl = document.getElementById('disp-losses');
        if (lossesEl) lossesEl.textContent = String(toFiniteNumber(safeStats.loss_count, 0));

        // 高级指标
        const winRate = toFiniteNumber(safeStats.win_rate, NaN);
        const winRateEl = document.getElementById('metric-winrate');
        const winRateBar = document.getElementById('bar-winrate');
        if (winRateEl) winRateEl.textContent = formatPct(winRate, 1);
        if (winRateBar) winRateBar.style.width = `${Number.isFinite(winRate) ? Math.min(Math.max(winRate, 0), 100) : 0}%`;

        const rr = toFiniteNumber(safeStats.risk_reward_ratio, NaN);
        const rrEl = document.getElementById('metric-rr');
        if (rrEl) {
            rrEl.textContent = Number.isFinite(rr) ? rr.toFixed(2) : '--';
            rrEl.className = `text-l2 font-bold mt-1 ${Number.isFinite(rr) && rr >= 1.5 ? 'text-amber-400' : 'text-gray-500'}`;
        }

        const pf = toFiniteNumber(safeStats.profit_factor, NaN);
        const pfEl = document.getElementById('metric-pf');
        if (pfEl) {
            pfEl.textContent = Number.isFinite(pf) ? pf.toFixed(2) : '--';
            pfEl.className = `text-l2 font-bold mt-1 ${Number.isFinite(pf) && pf >= 2 ? 'text-green-400' : 'text-gray-400'}`;
        }

        const ev = toFiniteNumber(safeStats.expected_value, NaN);
        const evEl = document.getElementById('metric-ev');
        if (evEl) {
            evEl.textContent = formatUsd(ev, 0);
            evEl.className = `text-l3 font-bold mt-1 ${Number.isFinite(ev) && ev < 0 ? 'text-red-400' : 'text-emerald-400'}`;
        }

        // Kelly
        const kelly = toFiniteNumber(safeStats.kelly_criterion, 0);
        const kellyEl = document.getElementById('metric-kelly');
        if (kellyEl) {
            kellyEl.textContent = kelly > 0 ? formatPct(kelly * 100, 1) : '0%';
            kellyEl.className = `text-l2 font-bold mt-2 ${kelly > 0.2 ? 'text-purple-400' : 'text-gray-500'}`;
        }

        // SQN
        const sqn = toFiniteNumber(safeStats.sqn, NaN);
        const sqnEl = document.getElementById('metric-sqn');
        if (sqnEl) {
            sqnEl.textContent = Number.isFinite(sqn) ? sqn.toFixed(2) : '--';
            let sqnColor = 'text-gray-500';
            if (Number.isFinite(sqn)) {
                if (sqn > 1.6) sqnColor = 'text-blue-400';
                if (sqn > 2.0) sqnColor = 'text-green-400';
                if (sqn > 3.0) sqnColor = 'text-purple-400';
            }
            sqnEl.className = `text-l2 font-bold mt-2 ${sqnColor}`;
        }

        // Streak & Drawdown
        const currentStreak = toFiniteNumber(safeStats.current_streak, 0);
        const streakEl = document.getElementById('metric-streak');
        if (streakEl) {
            streakEl.textContent = currentStreak > 0 ? `+${currentStreak} W` : `${currentStreak} L`;
            streakEl.className = `text-l3 font-bold mt-1 ${currentStreak > 0 ? 'text-green-400' : 'text-red-500'}`;
        }

        const bestEl = document.getElementById('metric-streak-best');
        const worstEl = document.getElementById('metric-streak-worst');
        if (bestEl && worstEl) {
            if (totalTrades > 0) {
                bestEl.textContent = `+${toFiniteNumber(safeStats.best_win_streak, 0)} W`;
                worstEl.textContent = `-${Math.abs(toFiniteNumber(safeStats.worst_loss_streak, 0))} L`;
            } else {
                bestEl.textContent = '--';
                worstEl.textContent = '--';
            }
        }

        const singleLossEl = document.getElementById('metric-mdd');
        if (singleLossEl) {
            const maxSingleLoss = toFiniteNumber(safeStats.max_single_loss, NaN);
            singleLossEl.textContent = (safeStats.max_single_loss == null || !Number.isFinite(maxSingleLoss))
                ? '--'
                : formatUsd(-Math.abs(maxSingleLoss), 2);
        }

        renderChart(Array.isArray(safeStats.equity_curve) ? safeStats.equity_curve : []);
        renderDurationChart(Array.isArray(tradeAggregates.duration_points) ? tradeAggregates.duration_points : []);
        renderHourlyChart(Array.isArray(tradeAggregates.hourly_pnl) ? tradeAggregates.hourly_pnl : []);
        renderDailyTradesChart(Array.isArray(dailyStats) ? dailyStats : []);
        updateTradePagination(latestTrades.length);
        renderSymbolLeaderboard(tradeAggregates.symbol_rank || { winners: [], losers: [] });
        initKpiFocus();
    }

    function applyMood(stats) {
        const down = Boolean(stats && Number.isFinite(Number(stats.total_pnl)) && Number(stats.total_pnl) < 0);
        document.body.classList.toggle('mood-down', down);
    }


    // ============================================
    // 3. 图表渲染 (ApexCharts)
    // ============================================
    let equityChartInstance = null;
    let durationChartInstance = null;
    let hourlyChartInstance = null;
    let dailyTradesChartInstance = null;

    function updateDashboardChartsTheme(dark) {
        const mode = dark ? 'dark' : 'light';
        const borderColor = dark ? '#334155' : '#e2e8f0';
        const themeUpdate = {
            theme: { mode },
            grid: { borderColor },
            tooltip: { theme: mode },
        };
        [equityChartInstance, durationChartInstance, hourlyChartInstance, dailyTradesChartInstance]
            .forEach((instance) => {
                if (instance) {
                    instance.updateOptions(themeUpdate);
                }
            });
    }

    function renderChart(dataPointsRaw) {
        const container = document.querySelector("#equityChart");
        if (!container) return;
        const dataPoints = Array.isArray(dataPointsRaw)
            ? dataPointsRaw.map((v) => toFiniteNumber(v, 0))
            : [];
        const categories = dataPoints.map((_, i) => i === 0 ? 'Start' : i);

        if (equityChartInstance) {
            equityChartInstance.updateOptions({
                xaxis: { categories },
                series: [{ name: 'Cumulative Trade PnL', data: dataPoints }],
            });
            return;
        }

        const isDark = document.body.classList.contains('dark-mode');
        const options = {
            chart: {
                type: 'area',
                height: 250,
                toolbar: { show: false },
                background: 'transparent',
                fontFamily: 'Space Mono'
            },
            series: [{ name: 'Cumulative Trade PnL', data: dataPoints }],
            theme: { mode: isDark ? 'dark' : 'light' },
            stroke: { curve: 'smooth', width: 2.5, colors: ['#0ea5e9'] },
            fill: {
                type: 'gradient',
                gradient: {
                    shadeIntensity: 1,
                    opacityFrom: 0.7,
                    opacityTo: 0.1,
                    stops: [0, 90, 100],
                    colorStops: [{ offset: 0, color: '#0ea5e9', opacity: 0.5 }, { offset: 100, color: '#0ea5e9', opacity: 0 }]
                }
            },
            dataLabels: { enabled: false },
            grid: { borderColor: isDark ? '#334155' : '#e2e8f0', strokeDashArray: 4 },
            xaxis: {
                categories: categories,
                labels: { style: { colors: '#64748b' }, show: false }, // Hide labels if too many
                axisBorder: { show: false },
                axisTicks: { show: false }
            },
            yaxis: {
                labels: {
                    style: { colors: '#64748b' },
                    formatter: (value) => {
                        const n = Number(value);
                        return Number.isFinite(n) ? "$" + (n / 1000).toFixed(1) + "k" : "--";
                    }
                }
            },
            tooltip: { theme: isDark ? 'dark' : 'light' }
        };

        equityChartInstance = new ApexCharts(container, options);
        equityChartInstance.render();
    }

    function renderDurationChart(durationPointsRaw) {
        const container = document.querySelector("#durationChart");
        if (!container) return;
        const durationPoints = Array.isArray(durationPointsRaw) ? durationPointsRaw : [];
        const wins = [];
        const losses = [];

        durationPoints.forEach(p => {
            if (!p || typeof p !== 'object') return;
            const xVal = toFiniteNumber(p.x, 0);
            const yVal = toFiniteNumber(p.y, 0);
            const payload = {
                x: xVal,
                y: yVal,
                symbol: p.symbol || '--',
                time: p.time || '--',
            };
            if (yVal >= 0) {
                wins.push(payload);
            } else {
                losses.push(payload);
            }
        });

        if (durationChartInstance) {
            durationChartInstance.updateSeries([
                { name: 'Wins', data: wins },
                { name: 'Losses', data: losses }
            ]);
            return;
        }

        const isDark = document.body.classList.contains('dark-mode');
        const options = {
            chart: {
                type: 'scatter',
                height: 200,
                toolbar: { show: false },
                background: 'transparent',
                fontFamily: 'Space Mono',
                zoom: { enabled: true, type: 'xy' }
            },
            theme: { mode: isDark ? 'dark' : 'light' },
            series: [
                { name: 'Wins', data: wins },
                { name: 'Losses', data: losses }
            ],
            colors: ['#10b981', '#ef4444'], // Green, Red
            grid: {
                borderColor: isDark ? '#334155' : '#e2e8f0',
                strokeDashArray: 4,
                xaxis: { lines: { show: true } },
                yaxis: { lines: { show: true } },
            },
            xaxis: {
                type: 'numeric',
                tickAmount: 10,
                labels: {
                    style: { colors: '#64748b' },
                    formatter: (val) => {
                        const n = Number(val);
                        if (!Number.isFinite(n)) return '';
                        return n < 60 ? n.toFixed(0) + 'm' : (n / 60).toFixed(1) + 'h';
                    }
                },
                title: { text: 'Duration', style: { color: '#475569', fontSize: '11px' } }
            },
            yaxis: {
                labels: { style: { colors: '#64748b' } },
            },
            markers: { size: 4, strokeWidth: 0, hover: { size: 6 } },
            tooltip: {
                theme: isDark ? 'dark' : 'light',
                custom: function({ seriesIndex, dataPointIndex, w }) {
                    const data = w?.config?.series?.[seriesIndex]?.data?.[dataPointIndex];
                    if (!data) return '';
                    const safeSymbol = escapeHtml(data.symbol || '--');
                    const safeTime = escapeHtml(data.time || '--');
                    const pnlVal = Number(data.y);
                    const safePnl = Number.isFinite(pnlVal) ? pnlVal : '--';
                    return `
                        <div class="px-2 py-1 bg-slate-800 border border-gray-700 text-xs">
                            <div class="font-bold text-white">${safeSymbol}</div>
                            <div class="text-gray-400">Time: ${safeTime}</div>
                            <div class="${pnlVal >= 0 ? 'text-green-400' : 'text-red-400'}">PnL: $${safePnl}</div>
                        </div>
                    `;
                }
            }
        };

        durationChartInstance = new ApexCharts(container, options);
        durationChartInstance.render();
    }

    function renderHourlyChart(hourlyPnlRaw) {
        const container = document.querySelector("#hourlyChart");
        if (!container) return;
        const source = Array.isArray(hourlyPnlRaw) ? hourlyPnlRaw : [];
        const hourlyPnL = Array.from({ length: 24 }, (_, i) => toFiniteNumber(source[i], 0));

        if (hourlyChartInstance) {
            hourlyChartInstance.updateSeries([{
                name: 'Net PnL',
                data: hourlyPnL
            }]);
            return;
        }

        const isDark = document.body.classList.contains('dark-mode');
        // 2. Configure Chart
        const options = {
            chart: {
                type: 'bar',
                height: 200,
                toolbar: { show: false },
                fontFamily: 'Space Mono',
                background: 'transparent'
            },
            theme: { mode: isDark ? 'dark' : 'light' },
            series: [{
                name: 'Net PnL',
                data: hourlyPnL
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
                            color: '#ef4444' // Red for Loss
                        }, {
                            from: 0,
                            to: Infinity,
                            color: '#10b981' // Green for Profit
                        }]
                    }
                }
            },
            dataLabels: { enabled: false },
            grid: {
                borderColor: isDark ? '#334155' : '#e2e8f0',
                strokeDashArray: 4,
                yaxis: { lines: { show: true } },
                xaxis: { lines: { show: false } }
            },
            xaxis: {
                categories: Array.from({ length: 24 }, (_, i) => i),
                labels: {
                    style: { colors: '#64748b', fontSize: '11px' },
                    // Show every 4th hour to avoid clutter (0, 4, 8...)
                    formatter: function(val) {
                        return val % 4 === 0 ? val + 'h' : '';
                    }
                },
                axisBorder: { show: false },
                axisTicks: { show: false }
            },
            yaxis: {
                labels: {
                    style: { colors: '#64748b', fontSize: '11px' },
                    formatter: (val) => {
                        const n = Number(val);
                        if (!Number.isFinite(n)) return '--';
                        return n >= 1000 || n <= -1000
                            ? (n / 1000).toFixed(1) + 'k'
                            : n.toFixed(0);
                    }
                }
            },
            tooltip: {
                theme: isDark ? 'dark' : 'light',
                y: {
                    formatter: function (val) {
                        const n = Number(val);
                        return Number.isFinite(n) ? "$" + n.toLocaleString() : '--';
                    }
                }
            }
        };

        hourlyChartInstance = new ApexCharts(container, options);
        hourlyChartInstance.render();
    }

    function renderDailyTradesChart(dailyStats) {
        const container = document.querySelector("#dailyTradesChart");
        if (!container) return;
        if (!Array.isArray(dailyStats) || dailyStats.length === 0) return;

        // 按日期正序排列（API返回的是倒序）
        const sortedData = [...dailyStats].reverse();

        // 只显示最近14天
        const recentData = sortedData.slice(-14);

        const dates = recentData.map(d => {
            const raw = String(d?.date || '');
            if (raw.length === 8) {
                // YYYYMMDD -> MM-DD
                return `${raw.slice(4, 6)}-${raw.slice(6, 8)}`;
            }
            // Fallback for YYYY-MM-DD or other formats
            return raw.substring(5);
        });
        const tradeCounts = recentData.map(d => toFiniteNumber(d?.trade_count, 0));
        const totalAmounts = recentData.map(d => toFiniteNumber(d?.total_amount, 0));

        if (dailyTradesChartInstance) {
            dailyTradesChartInstance.updateOptions({
                xaxis: { categories: dates },
                series: [
                    { name: '开单数量', type: 'column', data: tradeCounts },
                    { name: '开单金额', type: 'line', data: totalAmounts }
                ],
            });
            return;
        }

        const isDark = document.body.classList.contains('dark-mode');
        const options = {
            chart: {
                type: 'line',
                height: 180,
                toolbar: { show: false },
                fontFamily: 'Space Mono',
                background: 'transparent'
            },
            theme: { mode: isDark ? 'dark' : 'light' },
            series: [
                {
                    name: '开单数量',
                    type: 'column',
                    data: tradeCounts
                },
                {
                    name: '开单金额',
                    type: 'line',
                    data: totalAmounts
                }
            ],
            colors: ['#0ea5e9', '#f59e0b'],
            stroke: {
                width: [0, 3],
                curve: 'smooth'
            },
            plotOptions: {
                bar: {
                    borderRadius: 3,
                    columnWidth: '50%'
                }
            },
            dataLabels: { enabled: false },
            tooltip: {
                theme: isDark ? 'dark' : 'light',
                shared: true,
                intersect: false,
                y: {
                    formatter: function (val, { seriesIndex }) {
                        if (val === undefined || val === null) return '';
                        const n = Number(val);
                        if (!Number.isFinite(n)) return '--';
                        if (seriesIndex === 0) return n.toFixed(0) + ' 笔';
                        return '$' + n.toLocaleString();
                    }
                }
            },
            grid: {
                borderColor: isDark ? '#334155' : '#e2e8f0',
                strokeDashArray: 4
            },
            xaxis: {
                categories: dates,
                labels: {
                    style: { colors: '#64748b', fontSize: '9px' },
                    rotate: -45,
                    rotateAlways: true
                },
                axisBorder: { show: false },
                axisTicks: { show: false }
            },
            yaxis: [
                {
                    title: {
                        text: '数量',
                        style: { color: '#0ea5e9', fontSize: '11px' }
                    },
                    labels: {
                        style: { colors: '#64748b', fontSize: '11px' },
                        formatter: (val) => {
                            const n = Number(val);
                            return Number.isFinite(n) ? n.toFixed(0) : '--';
                        }
                    }
                },
                {
                    opposite: true,
                    title: {
                        text: '金额',
                        style: { color: '#f59e0b', fontSize: '11px' }
                    },
                    labels: {
                        style: { colors: '#64748b', fontSize: '11px' },
                        formatter: (val) => {
                            const n = Number(val);
                            if (!Number.isFinite(n)) return '--';
                            return n >= 1000 ? (n / 1000).toFixed(0) + 'k' : n.toFixed(0);
                        }
                    }
                }
            ],
            legend: {
                show: true,
                position: 'top',
                horizontalAlign: 'right',
                fontSize: '11px',
                labels: { colors: '#94a3b8' },
                markers: { width: 8, height: 8 }
            }
        };

        dailyTradesChartInstance = new ApexCharts(container, options);
        dailyTradesChartInstance.render();
    }

    // ============================================
    // 4. 表格渲染
    // ============================================
    function htmlToFragment(html) {
        const tpl = document.createElement('template');
        tpl.innerHTML = html;
        const frag = document.createDocumentFragment();
        frag.appendChild(tpl.content);
        return frag;
    }

    function renderTable(tradeData) {
        const tbody = document.getElementById('trade-table-body');
        const mobileContainer = document.getElementById('trade-list-mobile');
        const mobileToggleWrap = document.getElementById('trade-list-mobile-toggle-wrap');
        const mobileToggleBtn = document.getElementById('trade-list-mobile-toggle');
        const isMobile = mobileMediaQuery.matches;

        // Reverse to show latest first
        const safeTradeData = Array.isArray(tradeData) ? tradeData : [];
        const reversedData = [...safeTradeData].reverse();

        if (reversedData.length === 0) {
            if (isMobile) {
                if (tbody) tbody.replaceChildren();
                if (mobileContainer) {
                    mobileContainer.replaceChildren(htmlToFragment('<div class="text-center text-gray-500 py-8">暂无交易记录</div>'));
                }
            } else {
                if (mobileContainer) mobileContainer.replaceChildren();
                if (tbody) {
                    tbody.replaceChildren(htmlToFragment('<tr><td colspan="8" class="px-6 py-8 text-center text-gray-500">暂无交易记录</td></tr>'));
                }
            }
            if (mobileToggleWrap) mobileToggleWrap.classList.add('hidden');
            return;
        }

        const hasMoreOnMobile = reversedData.length > TRADE_LOG_MOBILE_COLLAPSE_LIMIT;

        if (!isMobile) {
            if (mobileContainer) mobileContainer.replaceChildren();
            if (tbody) {
                const rows = reversedData.map(t => {
                    const isWin = toFiniteNumber(t?.pnl_net, 0) > 0;
                    // Parse date string MM-DD HH:MM
                    const rawTime = String(t?.entry_time || '');
                    const dateParts = rawTime.split(' ');
                    const dateStr = dateParts[0] ? dateParts[0].substring(5) : ''; // Remove YYYY-
                    const timeStr = dateParts[1] ? dateParts[1].substring(0, 5) : ''; // HH:MM
                    const safeDateStr = escapeHtml(dateStr);
                    const safeTimeStr = escapeHtml(timeStr);
                    const safeSymbol = escapeHtml(t?.symbol || '--');
                    const safeHoldingTime = escapeHtml(t?.holding_time || '--');
                    const safeSide = escapeHtml(t?.side || '--');
                    const safeEntryPrice = escapeHtml(t?.entry_price ?? '--');
                    const safeExitPrice = escapeHtml(t?.exit_price ?? '--');
                    const safePnlNet = escapeHtml(t?.pnl_net ?? '--');
                    const safeReturnRate = escapeHtml(t?.return_rate ?? '--');

                    return `
                        <tr class="table-row hover:bg-white/5 transition-colors border-b border-gray-800">
                            <td class="px-6 py-4">
                                <div class="text-white font-bold">${safeTimeStr}</div>
                                <div class="text-[11px] text-gray-500">${safeDateStr}</div>
                            </td>
                            <td class="px-6 py-4 font-bold text-cyan-400">${safeSymbol}</td>
                            <td class="px-6 py-4 text-xs font-mono">${safeHoldingTime}</td>
                            <td class="px-6 py-4">
                                <span class="${t?.side === 'LONG' ? 'text-green-400 border-green-500/30' : 'text-red-400 border-red-500/30'} text-xs border px-1 rounded">
                                    ${safeSide}
                                </span>
                            </td>
                            <td class="px-6 py-4 text-xs font-mono">${safeEntryPrice} → ${safeExitPrice}</td>
                            <td class="px-6 py-4 text-right font-mono ${isWin ? 'text-green-400' : 'text-red-500'}">
                                ${isWin ? '+' : ''}${safePnlNet}
                            </td>
                            <td class="px-6 py-4 text-right font-mono ${isWin ? 'text-green-400' : 'text-red-500'}">
                                ${safeReturnRate}
                            </td>
                            <td class="px-6 py-4 text-center">
                                <span class="text-[11px] px-2 py-1 rounded ${isWin ? 'bg-green-500/10 text-green-400' : 'bg-red-500/10 text-red-400'}">
                                    ${isWin ? 'WIN' : 'LOSS'}
                                </span>
                            </td>
                        </tr>
                    `;
                });
                tbody.replaceChildren(htmlToFragment(rows.join('')));
                createIconsIn(tbody);
            }
            if (mobileToggleWrap) mobileToggleWrap.classList.add('hidden');
            return;
        }

        if (tbody) tbody.replaceChildren();
        if (mobileContainer) {
            const mobileVisibleData = !tradeLogMobileExpanded
                ? reversedData.slice(0, TRADE_LOG_MOBILE_COLLAPSE_LIMIT)
                : reversedData;
            const cards = mobileVisibleData.map(t => {
                const isWin = toFiniteNumber(t?.pnl_net, 0) > 0;
                const rawTime = String(t?.entry_time || '');
                const dateParts = rawTime.split(' ');
                const dateStr = dateParts[0] ? dateParts[0].substring(5) : '';
                const timeStr = dateParts[1] ? dateParts[1].substring(0, 5) : '';
                const safeDateStr = escapeHtml(dateStr);
                const safeTimeStr = escapeHtml(timeStr);
                const safeSymbol = escapeHtml(t?.symbol || '--');
                const safeHoldingTime = escapeHtml(t?.holding_time || '--');
                const safeSide = escapeHtml(t?.side || '--');
                const safeEntryPrice = escapeHtml(t?.entry_price ?? '--');
                const safeExitPrice = escapeHtml(t?.exit_price ?? '--');
                const safePnlNet = escapeHtml(t?.pnl_net ?? '--');
                const safeReturnRate = escapeHtml(t?.return_rate ?? '--');

                return `
                    <div class="p-4 bg-gray-800/30 border border-gray-700/50 rounded-lg hover:border-gray-600 transition-colors">
                        <div class="flex justify-between items-start mb-3 border-b border-gray-700/50 pb-2">
                            <div class="flex flex-col">
                                <span class="font-bold text-white text-base">${safeSymbol}</span>
                                <span class="text-[10px] text-gray-500">${safeDateStr} ${safeTimeStr}</span>
                            </div>
                            <div class="flex flex-col items-end gap-1">
                                <span class="${t?.side === 'LONG' ? 'text-green-400 border-green-500/30' : 'text-red-400 border-red-500/30'} text-[10px] border px-1.5 py-0.5 rounded font-bold">
                                    ${safeSide}
                                </span>
                                <span class="text-[10px] ${isWin ? 'text-green-400' : 'text-red-400'} font-bold">
                                    ${isWin ? 'WIN' : 'LOSS'}
                                </span>
                            </div>
                        </div>

                        <div class="space-y-2 text-sm">
                            <div class="flex justify-between items-center">
                                <span class="text-gray-500 text-xs">PnL (Net)</span>
                                <span class="font-mono font-bold ${isWin ? 'text-green-400' : 'text-red-500'}">
                                    ${isWin ? '+' : ''}${safePnlNet}
                                </span>
                            </div>
                            <div class="flex justify-between items-center">
                                <span class="text-gray-500 text-xs">ROI</span>
                                <span class="font-mono ${isWin ? 'text-green-400' : 'text-red-500'}">
                                    ${safeReturnRate}
                                </span>
                            </div>
                             <div class="flex justify-between items-center">
                                <span class="text-gray-500 text-xs">Price</span>
                                <span class="font-mono text-xs text-gray-300">
                                    ${safeEntryPrice} → ${safeExitPrice}
                                </span>
                            </div>
                            <div class="flex justify-between items-center">
                                <span class="text-gray-500 text-xs">Duration</span>
                                <span class="font-mono text-xs text-gray-300">
                                    ${safeHoldingTime}
                                </span>
                            </div>
                        </div>
                    </div>
                `;
            });
            mobileContainer.replaceChildren(htmlToFragment(cards.join('')));
            createIconsIn(mobileContainer);
        }

        if (mobileToggleWrap && mobileToggleBtn) {
            if (hasMoreOnMobile) {
                mobileToggleWrap.classList.remove('hidden');
                mobileToggleBtn.textContent = tradeLogMobileExpanded
                    ? '收起'
                    : `展开全部 (${reversedData.length})`;
            } else {
                mobileToggleWrap.classList.add('hidden');
            }
        }
    }

    function renderSymbolLeaderboard(symbolRank) {
        const redEl = document.getElementById('redlist');
        const blackEl = document.getElementById('blacklist');
        if (!redEl || !blackEl) return;
        const winners = Array.isArray(symbolRank?.winners) ? symbolRank.winners : [];
        const losers = Array.isArray(symbolRank?.losers) ? symbolRank.losers : [];

        const maxWinPnl = winners.length ? Math.max(...winners.map(r => toFiniteNumber(r?.pnl, 0))) : 1;
        const maxLossPnl = losers.length ? Math.min(...losers.map(r => toFiniteNumber(r?.pnl, 0))) : -1;

        const renderList = (list, el, positive) => {
            if (!list.length) {
                el.innerHTML = `<div class="text-[11px] text-gray-500">暂无数据</div>`;
                return;
            }
            el.innerHTML = list.map(item => {
                const safeSymbol = escapeHtml(item?.symbol || '--');
                const winRate = toFiniteNumber(item?.win_rate, 0).toFixed(0);
                const contribution = toFiniteNumber(item?.share, 0).toFixed(0);
                const pnl = toFiniteNumber(item?.pnl, 0);
                const denom = positive ? maxWinPnl : Math.abs(maxLossPnl);
                const barPct = denom > 0 ? Math.min((Math.abs(pnl) / denom) * 100, 100) : 0;
                return `
                    <div class="space-y-1">
                        <div class="grid grid-cols-[1fr_auto] items-center gap-2">
                            <div class="text-white font-mono truncate">${safeSymbol}</div>
                            <div class="grid grid-cols-[7ch_6ch_6ch_6ch] gap-2 text-right font-mono tabular-nums">
                                <span class="${positive ? 'text-emerald-400' : 'text-red-400'} font-mono">${positive ? '+' : ''}${pnl.toFixed(0)}</span>
                                <span class="text-gray-500 font-mono">${toFiniteNumber(item?.trade_count, 0)}</span>
                                <span class="text-gray-500 font-mono">${winRate}%</span>
                                <span class="text-gray-500 font-mono">${contribution}%</span>
                            </div>
                        </div>
                        <div class="grid grid-cols-[1fr_auto] items-center gap-2">
                            <div class="h-1.5 bg-gray-800 rounded-full overflow-hidden">
                                <div class="h-full ${positive ? 'bg-emerald-400' : 'bg-red-400'}" style="width: ${barPct}%"></div>
                            </div>
                            <div></div>
                        </div>
                    </div>
                `;
            }).join('');
        };

        renderList(winners, redEl, true);
        renderList(losers, blackEl, false);
    }

    let kpiBound = false;
    function initKpiFocus() {
        if (kpiBound) return;
        const cards = Array.from(document.querySelectorAll('.kpi-card'))
            .filter(card => !card.querySelector('button, a, input, select'));
        if (!cards.length) return;
        kpiBound = true;

        function toggleCard(card) {
            const isActive = card.classList.contains('kpi-active');
            cards.forEach(c => {
                c.classList.remove('kpi-active', 'kpi-muted');
                c.setAttribute('aria-pressed', 'false');
            });
            if (!isActive) {
                cards.forEach(c => { if (c !== card) c.classList.add('kpi-muted'); });
                card.classList.add('kpi-active');
                card.setAttribute('aria-pressed', 'true');
            }
        }

        cards.forEach(card => {
            if (!card.hasAttribute('role')) card.setAttribute('role', 'button');
            if (!card.hasAttribute('tabindex')) card.setAttribute('tabindex', '0');
            if (!card.hasAttribute('aria-pressed')) card.setAttribute('aria-pressed', 'false');

            card.addEventListener('click', (e) => {
                if (e.target.closest('button, input, select, dialog, a')) return;
                toggleCard(card);
            });

            card.addEventListener('keydown', (e) => {
                if (e.target !== card) return;
                if (e.key === 'Enter' || e.key === ' ') {
                    e.preventDefault();
                    toggleCard(card);
                }
            });
        });
    }

    // ============================================
    // 5. 月度目标进度
    // ============================================
    async function fetchMonthlyProgress() {
        try {
            const data = await fetchJson('/api/monthly-progress');
            updateMonthlyProgress(data);
        } catch (error) {
            console.error("Error fetching monthly progress:", error);
        }
    }

    function updateMonthlyProgress(data) {
        if (!data || typeof data !== 'object') return;
        const currentEl = document.getElementById('monthly-current');
        const targetEl = document.getElementById('monthly-target');
        const progressBar = document.getElementById('monthly-progress-bar');
        const progressPct = document.getElementById('monthly-progress-pct');
        const remainingEl = document.getElementById('monthly-remaining');
        if (!currentEl || !targetEl || !progressBar || !progressPct || !remainingEl) return;

        const current = toFiniteNumber(data.current, 0);
        const target = toFiniteNumber(data.target, 0);
        const progress = Math.min(Math.max(toFiniteNumber(data.progress, 0), 0), 100);
        const remaining = Math.max(target - current, 0);

        // 更新显示
        currentEl.textContent = formatUsd(current, 0);
        currentEl.className = `text-l2 font-bold ${current >= 0 ? 'text-emerald-400' : 'text-red-400'}`;

        targetEl.textContent = formatUsd(target, 0);
        progressBar.style.width = `${progress}%`;
        progressPct.textContent = formatPct(progress, 1);
        remainingEl.textContent = formatUsd(remaining, 0);

        // 根据进度改变颜色
        if (progress >= 100) {
            progressBar.style.background = 'linear-gradient(90deg, #10b981, #34d399, #fbbf24)';
            progressPct.className = 'text-yellow-400';
        } else if (progress >= 75) {
            progressBar.style.background = 'linear-gradient(90deg, #10b981, #34d399)';
        } else if (progress >= 50) {
            progressBar.style.background = 'linear-gradient(90deg, #0ea5e9, #10b981)';
        } else {
            progressBar.style.background = 'linear-gradient(90deg, #6366f1, #0ea5e9)';
        }
    }

    function openTargetModal() {
        const triggerBtn = document.getElementById('btn-open-target-modal');
        lastModalTriggerEl = document.activeElement instanceof HTMLElement ? document.activeElement : triggerBtn;
        const modal = document.getElementById('targetModal');
        if (modal && typeof modal.showModal === 'function') {
            if (!modal.open) {
                modal.showModal();
            }
        }
        // 获取当前目标值填入输入框
        fetchJson('/api/monthly-progress')
            .then(data => {
                const input = document.getElementById('targetInput');
                if (input && data && data.target != null && Number.isFinite(Number(data.target))) {
                    input.value = data.target;
                }
            })
            .catch(error => console.error("Error fetching monthly target:", error));
    }

    function restoreTargetModalFocus() {
        const focusTarget = (lastModalTriggerEl && lastModalTriggerEl.isConnected)
            ? lastModalTriggerEl
            : document.getElementById('btn-open-target-modal');
        lastModalTriggerEl = null;
        if (focusTarget && typeof focusTarget.focus === 'function') {
            focusTarget.focus();
        }
    }

    function closeTargetModal() {
        const modal = document.getElementById('targetModal');
        if (modal && typeof modal.close === 'function') {
            if (modal.open) {
                modal.close();
                return;
            }
        }
        restoreTargetModalFocus();
    }

    const targetModalElement = document.getElementById('targetModal');
    if (targetModalElement) {
        targetModalElement.addEventListener('close', restoreTargetModalFocus);
        targetModalElement.addEventListener('click', (e) => {
            const rect = targetModalElement.getBoundingClientRect();
            const isInDialog = (
                rect.top <= e.clientY && e.clientY <= rect.top + rect.height &&
                rect.left <= e.clientX && e.clientX <= rect.left + rect.width
            );
            if (!isInDialog) {
                closeTargetModal();
            }
        });
    }

    async function saveTarget() {
        const input = document.getElementById('targetInput');
        const target = parseFloat(input?.value);

        if (!Number.isFinite(target) || target <= 0) {
            showToast('请输入有效的目标金额', 'error');
            return;
        }

        try {
            const res = await adminFetch('/api/monthly-target', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ target })
            });

            if (res.ok) {
                closeTargetModal();
                fetchMonthlyProgress();
                showToast('月度目标已保存', 'success');
            } else {
                showToast('保存失败', 'error');
            }
        } catch (error) {
            console.error("Error saving target:", error);
            showToast('保存失败', 'error');
        }
    }

    // Bind UI controls cleanly inside the module
    document.getElementById('btn-open-target-modal')?.addEventListener('click', openTargetModal);
    document.getElementById('btn-close-target-modal')?.addEventListener('click', closeTargetModal);
    document.getElementById('btn-save-target-modal')?.addEventListener('click', saveTarget);
    document.getElementById('trade-list-mobile-toggle')?.addEventListener('click', toggleTradeLogMobile);
    document.getElementById('trade-page-prev')?.addEventListener('click', goToPrevTradePage);
    document.getElementById('trade-page-next')?.addEventListener('click', goToNextTradePage);
    document.getElementById('trade-page-jump-btn')?.addEventListener('click', jumpToTradePage);

    // Expose handlers on global for compatibility
    global.openTargetModal = openTargetModal;
    global.closeTargetModal = closeTargetModal;
    global.saveTarget = saveTarget;
    global.toggleTradeLogMobile = toggleTradeLogMobile;
    global.goToPrevTradePage = goToPrevTradePage;
    global.goToNextTradePage = goToNextTradePage;
    global.jumpToTradePage = jumpToTradePage;

    function clearDashboardPollTimer() {
        if (dashboardPollTimer !== null) {
            clearTimeout(dashboardPollTimer);
            dashboardPollTimer = null;
        }
    }

    function scheduleDashboardPoll(delay = DASHBOARD_UPDATE_INTERVAL) {
        clearDashboardPollTimer();
        if (document.hidden) return;
        dashboardPollTimer = setTimeout(async () => {
            dashboardPollTimer = null;
            if (document.hidden) return;
            await fetchDashboardData();
            scheduleDashboardPoll(DASHBOARD_UPDATE_INTERVAL);
        }, delay);
    }

    function handleDashboardVisibilityChange() {
        if (document.hidden) {
            clearDashboardPollTimer();
            return;
        }
        const elapsed = Date.now() - lastDashboardFetchAt;
        if (lastDashboardFetchAt === 0 || elapsed >= DASHBOARD_UPDATE_INTERVAL) {
            clearDashboardPollTimer();
            fetchDashboardData().finally(() => {
                scheduleDashboardPoll(DASHBOARD_UPDATE_INTERVAL);
            });
        } else {
            scheduleDashboardPoll(Math.max(1000, DASHBOARD_UPDATE_INTERVAL - elapsed));
        }
    }

    const onDashboardBreakpointChange = debounce(() => {
        renderTable(latestTrades);
    }, 100);
    if (typeof mobileMediaQuery.addEventListener === 'function') {
        mobileMediaQuery.addEventListener('change', onDashboardBreakpointChange);
    } else if (typeof mobileMediaQuery.addListener === 'function') {
        mobileMediaQuery.addListener(onDashboardBreakpointChange);
    }

    document.addEventListener('visibilitychange', handleDashboardVisibilityChange);

    // 启动
    fetchDashboardData().finally(() => {
        scheduleDashboardPoll(DASHBOARD_UPDATE_INTERVAL);
    });
    fetchMonthlyProgress();

    // Theme Handling
    initThemeToggle({
        onChange: (dark, { isInit }) => {
            if (!isInit) {
                updateDashboardChartsTheme(dark);
            }
        }
    });
})(window);

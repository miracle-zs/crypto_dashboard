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
        htmlToFragment,
        isDesktopViewport,
        watchDesktopViewport,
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
    let warnedConfig = false;
    let latestTrades = [];
    let tradeLogMobileExpanded = false;
    let tradePageOffset = 0;
    let lastValidTradePageOffset = 0;
    let tradePageHasNext = false;
    let totalTradePages = 1;
    let dashboardRequestSeq = 0;
    let dashboardAbortController = null;
    let dashboardInFlight = false;
    let tradePageRequestSeq = 0;
    let tradePageAbortController = null;
    let hasLoadedTrades = false;
    let tradesLoadError = null;
    let monthlyProgressRequestSeq = 0;
    let monthlyProgressAbortController = null;
    let dashboardPollTimer = null;
    let lastDashboardFetchAt = 0;
    let lastModalTriggerEl = null;
    let targetInputDirty = false;
    let targetModalOpenSeq = 0;
    let isSavingTarget = false;

    function createInlineErrorBox(message, retryLabel, onRetry) {
        const box = document.createElement('div');
        box.className = 'inline-error-box flex items-center justify-between gap-3 rounded-lg px-3.5 py-2.5 text-xs';
        box.setAttribute('role', 'alert');

        const msgSpan = document.createElement('span');
        msgSpan.textContent = message;

        const retryBtn = document.createElement('button');
        retryBtn.type = 'button';
        retryBtn.className = 'btn-retry shrink-0 rounded-md px-2.5 py-1 text-xs font-semibold';
        retryBtn.textContent = retryLabel || '重试';
        retryBtn.addEventListener('click', onRetry);

        box.appendChild(msgSpan);
        box.appendChild(retryBtn);
        return box;
    }

    function setDashboardError(message) {
        const banner = document.getElementById('dashboard-error-banner');
        if (!banner) return;
        if (!message) {
            banner.replaceChildren();
            banner.classList.add('hidden');
            return;
        }
        banner.replaceChildren(createInlineErrorBox(message, '重试', () => fetchDashboardData()));
        banner.classList.remove('hidden');
    }

    function renderTradesError(message) {
        const tbody = document.getElementById('trade-table-body');
        const mobileContainer = document.getElementById('trade-list-mobile');
        const mobileToggleWrap = document.getElementById('trade-list-mobile-toggle-wrap');

        if (tbody) {
            const tr = document.createElement('tr');
            const td = document.createElement('td');
            td.colSpan = 8;
            td.className = 'px-4 py-6';
            td.appendChild(createInlineErrorBox(message, '重试', () => fetchTradesPage({ suppressOutOfRangeAlert: false })));
            tr.appendChild(td);
            tbody.replaceChildren(tr);
        }
        if (mobileContainer) {
            mobileContainer.replaceChildren(
                createInlineErrorBox(message, '重试', () => fetchTradesPage({ suppressOutOfRangeAlert: false }))
            );
        }
        if (mobileToggleWrap) {
            mobileToggleWrap.classList.add('hidden');
        }
    }

    function toFiniteNumber(value, fallback = 0) {
        if (typeof global.toFiniteNumber === 'function') {
            const parsed = global.toFiniteNumber(value);
            return parsed !== null ? parsed : fallback;
        }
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
        const controller = typeof AbortController === 'function' ? new AbortController() : null;
        tradePageAbortController = controller;

        if (options.signal && controller) {
            if (options.signal.aborted) {
                controller.abort();
                return;
            }
            options.signal.addEventListener('abort', () => controller.abort(), { once: true });
        }

        try {
            const tradesUrl = `/api/trades?limit=${TRADE_PAGE_SIZE + 1}&offset=${tradePageOffset}`;
            const fetchOptions = controller ? { signal: controller.signal } : {};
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
                    return fetchTradesPage({ suppressOutOfRangeAlert: true, signal: options.signal });
                }
            }
            if (tradesData.length > 0 || tradePageOffset === 0) {
                lastValidTradePageOffset = tradePageOffset;
            }

            hasLoadedTrades = true;
            tradesLoadError = null;
            latestTrades = tradesData;
            renderTable(latestTrades);
            updateTradePagination(latestTrades.length);
        } catch (error) {
            if (error && error.name === 'AbortError') return;
            if (requestSeq !== tradePageRequestSeq) return;
            console.error("Error fetching trades page:", error);
            if (hasLoadedTrades) {
                tradePageOffset = lastValidTradePageOffset;
                updateTradePagination(latestTrades.length);
            }
            if (!hasLoadedTrades || latestTrades.length === 0) {
                tradesLoadError = '交易记录加载失败，请稍后重试';
                renderTradesError(tradesLoadError);
            }
            showToast("交易记录加载失败，请稍后重试", "error");
        }
    }

    async function fetchDashboardData() {
        clearDashboardPollTimer();
        const requestSeq = ++dashboardRequestSeq;
        if (dashboardAbortController) {
            dashboardAbortController.abort();
        }
        dashboardAbortController = typeof AbortController === 'function' ? new AbortController() : null;
        dashboardInFlight = true;

        const fetchOptions = dashboardAbortController ? { signal: dashboardAbortController.signal } : {};
        const tradesPromise = fetchTradesPage({ suppressOutOfRangeAlert: true, signal: fetchOptions.signal });

        try {
            // Parallel fetching for performance
            const [statusRes, summaryRes, aggregatesRes, dailyStatsRes] = await Promise.allSettled([
                fetchJson('/api/status', fetchOptions),
                fetchJson('/api/summary', fetchOptions),
                fetchJson('/api/trades-aggregates', fetchOptions),
                fetchJson('/api/daily-stats', fetchOptions)
            ]);
            if (requestSeq !== dashboardRequestSeq) return;

            const coreResults = [statusRes, summaryRes, aggregatesRes, dailyStatsRes];
            if (coreResults.some((r) => r.status === 'rejected' && r.reason && r.reason.name === 'AbortError')) {
                return;
            }

            if (statusRes.status === 'fulfilled' && statusRes.value && statusRes.value.configured === false) {
                if (!warnedConfig) {
                    showToast("System Warning: API Keys not configured in .env file", "warn");
                    warnedConfig = true;
                }
            }

            if (summaryRes.status === 'rejected') {
                console.error("Error fetching summary:", summaryRes.reason);
                if (typeof global.setConnectionStatus === 'function') {
                    global.setConnectionStatus('degraded', 'SYNC ERR');
                }
                setDashboardError('核心仪表盘数据加载失败，请稍后重试');
                showToast("仪表盘数据加载失败，请稍后重试", "error");
            } else {
                const aggregatesData = aggregatesRes.status === 'fulfilled' ? aggregatesRes.value : {};
                const dailyStatsData = dailyStatsRes.status === 'fulfilled' ? dailyStatsRes.value : [];
                updateUI(summaryRes.value, dailyStatsData, aggregatesData);

                if (aggregatesRes.status === 'rejected' || dailyStatsRes.status === 'rejected') {
                    if (aggregatesRes.status === 'rejected') {
                        console.error("Error fetching trade aggregates:", aggregatesRes.reason);
                    }
                    if (dailyStatsRes.status === 'rejected') {
                        console.error("Error fetching daily stats:", dailyStatsRes.reason);
                    }
                    if (typeof global.setConnectionStatus === 'function') {
                        global.setConnectionStatus('degraded', 'SYNC ERR');
                    }
                    setDashboardError('部分统计数据加载失败，请重试刷新');
                } else {
                    setDashboardError(null);
                    if (typeof global.setConnectionStatus === 'function') {
                        global.setConnectionStatus('online');
                    }
                }
            }

            await Promise.allSettled([
                loadAccountBalance(fetchOptions, requestSeq),
                loadFundingSummary(fetchOptions, requestSeq),
                fetchMonthlyProgress({ signal: fetchOptions.signal }),
                tradesPromise,
            ]);
            if (requestSeq !== dashboardRequestSeq) return;

            if (summaryRes.status === 'fulfilled') {
                lastDashboardFetchAt = Date.now();
                updateLastUpdated();
            }
        } catch (error) {
            if (error && error.name === 'AbortError') return;
            console.error("Error fetching data:", error);
            if (typeof global.setConnectionStatus === 'function') {
                global.setConnectionStatus('degraded', 'SYNC ERR');
            }
            setDashboardError('仪表盘数据加载失败，请稍后重试');
            showToast("仪表盘数据加载失败，请稍后重试", "error");
        } finally {
            if (requestSeq === dashboardRequestSeq) {
                dashboardInFlight = false;
                scheduleDashboardPoll(DASHBOARD_UPDATE_INTERVAL);
            }
        }
    }

    async function loadAccountBalance(fetchOptions = {}, requestSeq = dashboardRequestSeq) {
        const balanceEl = document.getElementById('disp-balance');
        if (!balanceEl) return;

        try {
            let history = await fetchJson('/api/balance-history?time_range=1h', { ...fetchOptions, cache: 'no-store' });
            if (requestSeq !== dashboardRequestSeq) return;
            if (!Array.isArray(history) || history.length === 0) {
                history = await fetchJson('/api/balance-history?time_range=1d', { ...fetchOptions, cache: 'no-store' });
                if (requestSeq !== dashboardRequestSeq) return;
            }
            const latest = Array.isArray(history) && history.length
                ? history[history.length - 1]
                : null;
            balanceEl.textContent = latest ? formatUsd(latest.value) : '--';
        } catch (error) {
            if (error && error.name === 'AbortError') return;
            if (requestSeq !== dashboardRequestSeq) return;
            console.error('Error fetching account balance:', error);
            balanceEl.textContent = '--';
        }
    }

    async function loadFundingSummary(fetchOptions = {}, requestSeq = dashboardRequestSeq) {
        const amountEl = document.getElementById('disp-funding');
        const rangeEl = document.getElementById('funding-range');
        if (!amountEl || !rangeEl) return;
        try {
            const data = await fetchJson('/api/funding-summary', fetchOptions);
            if (requestSeq !== dashboardRequestSeq) return;
            if (!data || !data.record_count || data.amount == null || !Number.isFinite(Number(data.amount))) {
                amountEl.textContent = '--';
                rangeEl.textContent = '暂无已记录流水；不代表资金费为零。';
                return;
            }
            const amount = Number(data.amount);
            amountEl.textContent = `${amount > 0 ? '+' : ''}${amount.toLocaleString(undefined, { maximumFractionDigits: 2 })} USDT`;
            const firstMs = Number(data.first_record_ms);
            const lastMs = Number(data.last_record_ms);
            const hasValidRange = data.first_record_ms != null && data.last_record_ms != null
                && Number.isFinite(firstMs) && firstMs > 0
                && Number.isFinite(lastMs) && lastMs > 0;
            const formatRangeDate = (ms) => {
                if (!Number.isFinite(ms) || ms <= 0) return '--';
                if (typeof global.formatShanghaiDateTime === 'function') {
                    return global.formatShanghaiDateTime(ms, { year: 'numeric', month: 'numeric', day: 'numeric' });
                }
                return new Date(ms).toLocaleDateString('zh-CN', { timeZone: 'Asia/Shanghai' });
            };
            rangeEl.textContent = hasValidRange
                ? `已记录 ${data.record_count} 笔 · ${formatRangeDate(firstMs)}–${formatRangeDate(lastMs)}`
                : `已记录 ${data.record_count} 笔`;
        } catch (error) {
            if (error && error.name === 'AbortError') return;
            if (requestSeq !== dashboardRequestSeq) return;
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
            pnlEl.className = `text-l2 font-bold pulse-text font-mono tabular-nums ${Number.isFinite(totalPnl) && totalPnl < 0 ? 'text-red-500' : 'text-green-400'}`;
        }

        // This fixed capital is the displayed ROI basis.
        const initialCapital = 24000;
        const roi = initialCapital > 0 && Number.isFinite(totalPnl) ? (totalPnl / initialCapital) * 100 : NaN;
        const roiEl = document.getElementById('disp-roi');
        if (roiEl) {
            roiEl.textContent = formatPct(roi, 2);
            roiEl.className = `text-l2 font-bold font-mono tabular-nums ${Number.isFinite(roi) && roi < 0 ? 'text-red-500' : 'text-green-400'}`;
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
        const clampedWinRate = Number.isFinite(winRate) ? Math.min(Math.max(winRate, 0), 100) : 0;
        if (winRateBar) {
            winRateBar.style.width = `${clampedWinRate}%`;
            winRateBar.setAttribute('aria-valuenow', clampedWinRate.toFixed(1));
        }

        const rr = toFiniteNumber(safeStats.risk_reward_ratio, NaN);
        const rrEl = document.getElementById('metric-rr');
        if (rrEl) {
            rrEl.textContent = Number.isFinite(rr) ? rr.toFixed(2) : '--';
            rrEl.className = `text-l2 font-bold mt-1 font-mono tabular-nums ${Number.isFinite(rr) && rr >= 1.5 ? 'text-amber-400' : 'text-gray-500'}`;
        }

        const pf = toFiniteNumber(safeStats.profit_factor, NaN);
        const pfEl = document.getElementById('metric-pf');
        if (pfEl) {
            pfEl.textContent = Number.isFinite(pf) ? pf.toFixed(2) : '--';
            pfEl.className = `text-l2 font-bold mt-1 font-mono tabular-nums ${Number.isFinite(pf) && pf >= 2 ? 'text-green-400' : 'text-gray-400'}`;
        }

        const ev = toFiniteNumber(safeStats.expected_value, NaN);
        const evEl = document.getElementById('metric-ev');
        if (evEl) {
            evEl.textContent = formatUsd(ev, 0);
            evEl.className = `text-l3 font-bold mt-1 font-mono tabular-nums ${Number.isFinite(ev) && ev < 0 ? 'text-red-400' : 'text-emerald-400'}`;
        }

        // Kelly
        const kelly = toFiniteNumber(safeStats.kelly_criterion, 0);
        const kellyEl = document.getElementById('metric-kelly');
        if (kellyEl) {
            kellyEl.textContent = kelly > 0 ? formatPct(kelly * 100, 1) : '0%';
            kellyEl.className = `text-l2 font-bold mt-2 font-mono tabular-nums ${kelly > 0.2 ? 'text-purple-400' : 'text-gray-500'}`;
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
            sqnEl.className = `text-l2 font-bold mt-2 font-mono tabular-nums ${sqnColor}`;
        }

        // Streak & Drawdown
        const currentStreak = toFiniteNumber(safeStats.current_streak, 0);
        const streakEl = document.getElementById('metric-streak');
        if (streakEl) {
            if (totalTrades === 0 || currentStreak === 0) {
                streakEl.textContent = '--';
                streakEl.className = 'text-l3 font-bold text-gray-500 mt-1 font-mono tabular-nums';
            } else {
                streakEl.textContent = currentStreak > 0 ? `+${currentStreak} W` : `${currentStreak} L`;
                streakEl.className = `text-l3 font-bold mt-1 font-mono tabular-nums ${currentStreak > 0 ? 'text-green-400' : 'text-red-500'}`;
            }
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
    let latestEquityCategories = [];
    let latestDailyDates = [];
    let lastEquityChartSignature = null;
    let lastDurationChartSignature = null;
    let lastHourlyChartSignature = null;
    let lastDailyTradesChartSignature = null;
    const HOURLY_CATEGORIES = Array.from({ length: 24 }, (_, i) => i);

    function getChartThemePalette(dark) {
        return {
            mode: dark ? 'dark' : 'light',
            borderColor: dark ? '#334155' : '#e2e8f0',
            axisLabelColor: dark ? '#94a3b8' : '#64748b',
            legendLabelColor: dark ? '#94a3b8' : '#4b5563',
            titleColor: dark ? '#94a3b8' : '#475569',
        };
    }

    function buildEquityXAxis(categories, axisLabelColor) {
        return {
            categories,
            labels: { style: { colors: axisLabelColor }, show: false }, // Hide labels if too many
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
                    return Number.isFinite(n) ? "$" + (n / 1000).toFixed(1) + "k" : "--";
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
                    return n < 60 ? n.toFixed(0) + 'm' : (n / 60).toFixed(1) + 'h';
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
            custom: function({ seriesIndex, dataPointIndex, w }) {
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
                        <div class="${Number.isFinite(pnlVal) && pnlVal >= 0 ? 'text-emerald-400' : 'text-red-400'} font-mono">PnL: ${escapeHtml(formattedPnl)}</div>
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
                // Show every 4th hour to avoid clutter (0, 4, 8...)
                formatter: function(val) {
                    return val % 4 === 0 ? val + 'h' : '';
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
                        ? (n / 1000).toFixed(1) + 'k'
                        : n.toFixed(0);
                },
            },
        };
    }

    function buildHourlyTooltip(mode) {
        return {
            theme: mode,
            y: {
                formatter: function (val) {
                    const n = Number(val);
                    return Number.isFinite(n) ? "$" + n.toLocaleString() : '--';
                },
            },
        };
    }

    function buildDailyTradesXAxis(dates, axisLabelColor) {
        return {
            categories: dates,
            labels: {
                style: { colors: axisLabelColor, fontSize: '9px' },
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
                        return n >= 1000 ? (n / 1000).toFixed(0) + 'k' : n.toFixed(0);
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
                formatter: function (val, { seriesIndex }) {
                    if (val === undefined || val === null) return '';
                    const n = Number(val);
                    if (!Number.isFinite(n)) return '--';
                    if (seriesIndex === 0) return n.toFixed(0) + ' 笔';
                    return '$' + n.toLocaleString();
                },
            },
        };
    }

    function updateDashboardChartsTheme(dark) {
        if (typeof ApexCharts !== 'function') return;
        const { mode, borderColor, axisLabelColor, legendLabelColor, titleColor } = getChartThemePalette(dark);

        if (equityChartInstance) {
            equityChartInstance.updateOptions({
                theme: { mode },
                grid: { borderColor, strokeDashArray: 4 },
                tooltip: { theme: mode },
                xaxis: buildEquityXAxis(latestEquityCategories, axisLabelColor),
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

    function renderChart(dataPointsRaw) {
        const container = document.querySelector("#equityChart");
        if (!container || typeof ApexCharts !== 'function') return;
        const dataPoints = Array.isArray(dataPointsRaw)
            ? dataPointsRaw.map((v) => toFiniteNumber(v, 0))
            : [];
        const sig = JSON.stringify(dataPoints);
        if (equityChartInstance && sig === lastEquityChartSignature) {
            return;
        }
        lastEquityChartSignature = sig;
        const categories = dataPoints.map((_, i) => i === 0 ? 'Start' : i);
        latestEquityCategories = categories;

        const isDark = document.body.classList.contains('dark-mode');
        const { mode, borderColor, axisLabelColor } = getChartThemePalette(isDark);

        if (equityChartInstance) {
            equityChartInstance.updateOptions({
                xaxis: buildEquityXAxis(categories, axisLabelColor),
                series: [{ name: 'Cumulative Trade PnL', data: dataPoints }],
            });
            return;
        }

        const options = {
            chart: {
                type: 'area',
                height: 250,
                toolbar: { show: false },
                background: 'transparent',
                fontFamily: 'Space Mono'
            },
            series: [{ name: 'Cumulative Trade PnL', data: dataPoints }],
            theme: { mode },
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
            grid: { borderColor, strokeDashArray: 4 },
            xaxis: buildEquityXAxis(categories, axisLabelColor),
            yaxis: buildEquityYAxis(axisLabelColor),
            tooltip: { theme: mode }
        };

        equityChartInstance = new ApexCharts(container, options);
        equityChartInstance.render();
    }

    function renderDurationChart(durationPointsRaw) {
        const container = document.querySelector("#durationChart");
        if (!container || typeof ApexCharts !== 'function') return;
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

        const sig = JSON.stringify([wins, losses]);
        if (durationChartInstance && sig === lastDurationChartSignature) {
            return;
        }
        lastDurationChartSignature = sig;

        if (durationChartInstance) {
            durationChartInstance.updateSeries([
                { name: 'Wins', data: wins },
                { name: 'Losses', data: losses }
            ]);
            return;
        }

        const isDark = document.body.classList.contains('dark-mode');
        const { mode, borderColor, axisLabelColor, legendLabelColor, titleColor } = getChartThemePalette(isDark);
        const options = {
            chart: {
                type: 'scatter',
                height: 200,
                toolbar: { show: false },
                background: 'transparent',
                fontFamily: 'Space Mono',
                zoom: { enabled: true, type: 'xy' }
            },
            theme: { mode },
            series: [
                { name: 'Wins', data: wins },
                { name: 'Losses', data: losses }
            ],
            colors: ['#10b981', '#ef4444'], // Green, Red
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
            tooltip: buildDurationTooltip(mode)
        };

        durationChartInstance = new ApexCharts(container, options);
        durationChartInstance.render();
    }

    function renderHourlyChart(hourlyPnlRaw) {
        const container = document.querySelector("#hourlyChart");
        if (!container || typeof ApexCharts !== 'function') return;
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
                data: hourlyPnL
            }]);
            return;
        }

        const isDark = document.body.classList.contains('dark-mode');
        const { mode, borderColor, axisLabelColor } = getChartThemePalette(isDark);
        // 2. Configure Chart
        const options = {
            chart: {
                type: 'bar',
                height: 200,
                toolbar: { show: false },
                fontFamily: 'Space Mono',
                background: 'transparent'
            },
            theme: { mode },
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
                borderColor,
                strokeDashArray: 4,
                yaxis: { lines: { show: true } },
                xaxis: { lines: { show: false } }
            },
            xaxis: buildHourlyXAxis(axisLabelColor),
            yaxis: buildHourlyYAxis(axisLabelColor),
            tooltip: buildHourlyTooltip(mode)
        };

        hourlyChartInstance = new ApexCharts(container, options);
        hourlyChartInstance.render();
    }

    function renderDailyTradesChart(dailyStats) {
        const container = document.querySelector("#dailyTradesChart");
        if (!container || typeof ApexCharts !== 'function') return;
        const safeStats = Array.isArray(dailyStats) ? dailyStats : [];

        // 按日期正序排列（API返回的是倒序）
        const sortedData = [...safeStats].reverse();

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
        const sig = JSON.stringify([dates, tradeCounts, totalAmounts]);
        if (dailyTradesChartInstance && sig === lastDailyTradesChartSignature) {
            return;
        }
        lastDailyTradesChartSignature = sig;
        latestDailyDates = dates;

        const isDark = document.body.classList.contains('dark-mode');
        const { mode, borderColor, axisLabelColor, legendLabelColor } = getChartThemePalette(isDark);

        if (dailyTradesChartInstance) {
            dailyTradesChartInstance.updateOptions({
                xaxis: buildDailyTradesXAxis(dates, axisLabelColor),
                series: [
                    { name: '开单数量', type: 'column', data: tradeCounts },
                    { name: '开单金额', type: 'line', data: totalAmounts }
                ],
            });
            return;
        }

        const options = {
            chart: {
                type: 'line',
                height: 180,
                toolbar: { show: false },
                fontFamily: 'Space Mono',
                background: 'transparent'
            },
            theme: { mode },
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
            tooltip: buildDailyTradesTooltip(mode),
            grid: {
                borderColor,
                strokeDashArray: 4
            },
            xaxis: buildDailyTradesXAxis(dates, axisLabelColor),
            yaxis: buildDailyTradesYAxes(axisLabelColor),
            legend: {
                show: true,
                position: 'top',
                horizontalAlign: 'right',
                fontSize: '11px',
                labels: { colors: legendLabelColor },
                markers: { width: 8, height: 8 }
            }
        };

        dailyTradesChartInstance = new ApexCharts(container, options);
        dailyTradesChartInstance.render();
    }

    // ============================================
    // 4. 表格渲染
    // ============================================
    function renderTable(tradeData) {
        const tbody = document.getElementById('trade-table-body');
        const mobileContainer = document.getElementById('trade-list-mobile');
        const mobileToggleWrap = document.getElementById('trade-list-mobile-toggle-wrap');
        const mobileToggleBtn = document.getElementById('trade-list-mobile-toggle');
        const isMobile = !isDesktopViewport();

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
                    const dateParts = rawTime.split(/[ T]/);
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
                            <td class="px-2.5 py-3 whitespace-nowrap">
                                <div class="text-white font-bold">${safeTimeStr}</div>
                                <div class="text-[11px] text-gray-500">${safeDateStr}</div>
                            </td>
                            <td class="px-2.5 py-3 font-bold text-cyan-400 whitespace-nowrap">${safeSymbol}</td>
                            <td class="px-2.5 py-3 text-xs font-mono whitespace-nowrap">${safeHoldingTime}</td>
                            <td class="px-2.5 py-3 whitespace-nowrap">
                                <span class="${t?.side === 'LONG' ? 'text-green-400 border-green-500/30' : 'text-red-400 border-red-500/30'} text-[11px] border px-1 rounded">
                                    ${safeSide}
                                </span>
                            </td>
                            <td class="px-2.5 py-3 text-[11px] font-mono tabular-nums whitespace-nowrap">${safeEntryPrice} → ${safeExitPrice}</td>
                            <td class="px-2.5 py-3 text-right text-xs font-mono tabular-nums whitespace-nowrap ${isWin ? 'text-green-400' : 'text-red-500'}">
                                ${isWin ? '+' : ''}${safePnlNet}
                            </td>
                            <td class="px-2.5 py-3 text-right text-xs font-mono tabular-nums whitespace-nowrap ${isWin ? 'text-green-400' : 'text-red-500'}">
                                ${safeReturnRate}
                            </td>
                            <td class="px-2.5 py-3 text-center whitespace-nowrap">
                                <span class="text-[11px] px-1.5 py-0.5 rounded ${isWin ? 'bg-green-500/10 text-green-400' : 'bg-red-500/10 text-red-400'}">
                                    ${isWin ? 'WIN' : 'LOSS'}
                                </span>
                            </td>
                        </tr>
                    `;
                });
                tbody.replaceChildren(htmlToFragment(rows.join('')));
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
                const dateParts = rawTime.split(/[ T]/);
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
                    <div class="mobile-row transition-colors">
                        <div class="flex justify-between items-start mb-3 border-b border-gray-700/50 pb-2">
                            <div class="flex flex-col">
                                <span class="font-bold text-white text-base">${safeSymbol}</span>
                                <span class="text-[11px] text-gray-500">${safeDateStr} ${safeTimeStr}</span>
                            </div>
                            <div class="flex flex-col items-end gap-1">
                                <span class="${t?.side === 'LONG' ? 'text-green-400 border-green-500/30' : 'text-red-400 border-red-500/30'} text-[11px] border px-1.5 py-0.5 rounded font-bold">
                                    ${safeSide}
                                </span>
                                <span class="text-[11px] ${isWin ? 'text-green-400' : 'text-red-400'} font-bold">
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
                        <div class="grid grid-cols-1 sm:grid-cols-[1fr_auto] items-center gap-1 sm:gap-2">
                            <div class="text-white font-mono truncate">${safeSymbol}</div>
                            <div class="grid grid-cols-[7ch_6ch_6ch_6ch] gap-2 text-right font-mono tabular-nums justify-self-end">
                                <span class="${positive ? 'text-emerald-400' : 'text-red-400'} font-mono">${positive ? '+' : ''}${pnl.toFixed(0)}</span>
                                <span class="text-gray-500 font-mono">${toFiniteNumber(item?.trade_count, 0)}</span>
                                <span class="text-gray-500 font-mono">${winRate}%</span>
                                <span class="text-gray-500 font-mono">${contribution}%</span>
                            </div>
                        </div>
                        <div class="grid grid-cols-[1fr_auto] items-center gap-2">
                            <div class="h-1.5 progress-track rounded-full overflow-hidden col-span-full sm:col-span-1">
                                <div class="h-full ${positive ? 'bg-emerald-400' : 'bg-red-400'}" style="width: ${barPct}%"></div>
                            </div>
                            <div class="hidden sm:block"></div>
                        </div>
                    </div>
                `;
            }).join('');
        };

        renderList(winners, redEl, true);
        renderList(losers, blackEl, false);
    }

    // ============================================
    // 5. 月度目标进度
    // ============================================
    function setMonthlyProgressError(message) {
        const errEl = document.getElementById('monthly-progress-error');
        if (!errEl) return;
        if (!message) {
            errEl.replaceChildren();
            errEl.classList.add('hidden');
            return;
        }
        errEl.replaceChildren(createInlineErrorBox(message, '重试', () => fetchMonthlyProgress()));
        errEl.classList.remove('hidden');
    }

    function showMonthlyProgressError(message) {
        const currentEl = document.getElementById('monthly-current');
        const targetEl = document.getElementById('monthly-target');
        const progressBar = document.getElementById('monthly-progress-bar');
        const progressPct = document.getElementById('monthly-progress-pct');
        const remainingEl = document.getElementById('monthly-remaining');
        if (currentEl) {
            currentEl.textContent = '--';
            currentEl.className = 'text-l2 font-bold text-gray-400 font-mono tabular-nums';
        }
        if (targetEl) targetEl.textContent = '--';
        if (progressBar) {
            progressBar.style.width = '0%';
            progressBar.setAttribute('aria-valuenow', '0');
        }
        if (progressPct) {
            progressPct.textContent = '--';
            progressPct.className = 'text-gray-400 font-bold font-mono tabular-nums';
        }
        if (remainingEl) remainingEl.textContent = '--';
        setMonthlyProgressError(message);
    }

    async function fetchMonthlyProgress(options = {}) {
        const requestSeq = ++monthlyProgressRequestSeq;
        if (monthlyProgressAbortController) {
            monthlyProgressAbortController.abort();
        }
        const controller = typeof AbortController === 'function' ? new AbortController() : null;
        monthlyProgressAbortController = controller;

        if (options.signal && controller) {
            if (options.signal.aborted) {
                controller.abort();
                return;
            }
            options.signal.addEventListener('abort', () => controller.abort(), { once: true });
        }

        try {
            const fetchOptions = controller ? { signal: controller.signal } : {};
            const data = await fetchJson('/api/monthly-progress', fetchOptions);
            if (requestSeq !== monthlyProgressRequestSeq) return;
            updateMonthlyProgress(data);
        } catch (error) {
            if (error && error.name === 'AbortError') return;
            if (requestSeq !== monthlyProgressRequestSeq) return;
            console.error("Error fetching monthly progress:", error);
            showMonthlyProgressError('月度目标加载失败');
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

        setMonthlyProgressError(null);

        const current = toFiniteNumber(data.current, 0);
        const target = toFiniteNumber(data.target, 0);
        const progress = Math.min(Math.max(toFiniteNumber(data.progress, 0), 0), 100);
        const remaining = Math.max(target - current, 0);

        // 更新显示
        currentEl.textContent = formatUsd(current, 0);
        currentEl.className = `text-l2 font-bold font-mono tabular-nums ${current >= 0 ? 'text-emerald-400' : 'text-red-400'}`;

        targetEl.textContent = formatUsd(target, 0);
        progressBar.style.width = `${progress}%`;
        progressBar.setAttribute('aria-valuenow', progress.toFixed(1));
        progressPct.textContent = formatPct(progress, 1);
        progressPct.className = progress >= 100 ? 'text-yellow-400 font-bold font-mono tabular-nums' : 'text-emerald-400 font-bold font-mono tabular-nums';
        remainingEl.textContent = formatUsd(remaining, 0);

        // 根据进度改变颜色
        if (progress >= 100) {
            progressBar.style.background = 'linear-gradient(90deg, #10b981, #34d399, #fbbf24)';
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
        const requestSeq = ++targetModalOpenSeq;
        targetInputDirty = false;
        if (modal) {
            if (typeof modal.showModal === 'function') {
                if (!modal.open) {
                    modal.showModal();
                }
            } else {
                modal.setAttribute('open', '');
                modal.open = true;
            }
        }
        // 获取当前目标值填入输入框
        fetchJson('/api/monthly-progress')
            .then(data => {
                if (!modal || !modal.open || requestSeq !== targetModalOpenSeq || targetInputDirty) {
                    return;
                }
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
        if (modal) {
            if (typeof modal.close === 'function') {
                if (modal.open) {
                    modal.close();
                    return;
                }
            } else {
                modal.removeAttribute('open');
                modal.open = false;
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
        if (isSavingTarget) return;

        const input = document.getElementById('targetInput');
        const target = parseFloat(input?.value);

        if (!Number.isFinite(target) || target <= 0) {
            showToast('请输入有效的目标金额', 'error');
            return;
        }

        const saveBtn = document.getElementById('btn-save-target-modal');
        const originalLabel = saveBtn ? saveBtn.textContent : '';
        isSavingTarget = true;
        if (saveBtn) {
            saveBtn.disabled = true;
            saveBtn.textContent = '保存中...';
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
                let detail = '';
                const payload = await res.json().catch(() => null);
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
                showToast(detail ? `保存失败: ${detail}` : `保存失败 (HTTP ${res.status})`, 'error');
            }
        } catch (error) {
            console.error("Error saving target:", error);
            showToast('保存失败，请检查网络或稍后重试', 'error');
        } finally {
            isSavingTarget = false;
            if (saveBtn) {
                saveBtn.disabled = false;
                saveBtn.textContent = originalLabel || '保存';
            }
        }
    }

    // Bind UI controls cleanly inside the module
    document.getElementById('btn-open-target-modal')?.addEventListener('click', openTargetModal);
    document.getElementById('btn-close-target-modal')?.addEventListener('click', closeTargetModal);
    document.getElementById('targetInput')?.addEventListener('input', () => {
        targetInputDirty = true;
    });
    const targetFormElement = targetModalElement?.querySelector('form');
    if (targetFormElement) {
        targetFormElement.addEventListener('submit', (event) => {
            event.preventDefault();
            saveTarget();
        });
    }
    document.getElementById('trade-list-mobile-toggle')?.addEventListener('click', toggleTradeLogMobile);
    document.getElementById('trade-page-prev')?.addEventListener('click', goToPrevTradePage);
    document.getElementById('trade-page-next')?.addEventListener('click', goToNextTradePage);
    document.getElementById('trade-page-select')?.addEventListener('change', jumpToTradePage);
    document.getElementById('trade-page-jump-btn')?.addEventListener('click', jumpToTradePage);

    function clearDashboardPollTimer() {
        if (dashboardPollTimer !== null) {
            clearTimeout(dashboardPollTimer);
            dashboardPollTimer = null;
        }
    }

    function scheduleDashboardPoll(delay = DASHBOARD_UPDATE_INTERVAL) {
        clearDashboardPollTimer();
        if (document.hidden || dashboardInFlight) return;
        dashboardPollTimer = setTimeout(() => {
            dashboardPollTimer = null;
            if (document.hidden || dashboardInFlight) return;
            fetchDashboardData();
        }, delay);
    }

    function handleDashboardVisibilityChange() {
        if (document.hidden) {
            clearDashboardPollTimer();
            return;
        }
        if (dashboardInFlight) {
            clearDashboardPollTimer();
            return;
        }
        const elapsed = Date.now() - lastDashboardFetchAt;
        if (lastDashboardFetchAt === 0 || elapsed >= DASHBOARD_UPDATE_INTERVAL) {
            clearDashboardPollTimer();
            fetchDashboardData();
        } else {
            scheduleDashboardPoll(Math.max(1000, DASHBOARD_UPDATE_INTERVAL - elapsed));
        }
    }

    watchDesktopViewport(() => {
        if (tradesLoadError && latestTrades.length === 0) {
            renderTradesError(tradesLoadError);
        } else {
            renderTable(latestTrades);
        }
    });

    document.addEventListener('visibilitychange', handleDashboardVisibilityChange);

    // 启动
    fetchDashboardData();

    // Theme Handling
    initThemeToggle({
        onChange: (dark, { isInit }) => {
            if (!isInit) {
                updateDashboardChartsTheme(dark);
            }
        }
    });
})(window);

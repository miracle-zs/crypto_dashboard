import { createDashboardCharts } from './index-dashboard/charts.js';
import { createTradesAndRanksPanel } from './index-dashboard/trades-and-ranks.js';
import { createMonthlyTargetController } from './index-dashboard/monthly-target.js';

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
        htmlToFragment,
        isDesktopViewport,
        watchDesktopViewport,
        createInlineErrorBox,
    } = global;

    if (global.lucide && typeof global.lucide.createIcons === 'function') {
        global.lucide.createIcons({ attrs: { 'stroke-width': 1.6 } });
    }

    const DASHBOARD_UPDATE_INTERVAL = 60000;
    let warnedConfig = false;
    let dashboardRequestSeq = 0;
    let dashboardAbortController = null;
    let dashboardInFlight = false;
    let dashboardPollTimer = null;
    let lastDashboardFetchAt = 0;

    function toFiniteNumber(value, fallback = 0) {
        if (typeof global.toFiniteNumber === 'function') {
            const parsed = global.toFiniteNumber(value);
            return parsed !== null ? parsed : fallback;
        }
        if (value === null || value === undefined || value === '') return fallback;
        const num = Number(value);
        return Number.isFinite(num) ? num : fallback;
    }

    const charts = createDashboardCharts({
        escapeHtml,
        formatUsd,
        toFiniteNumber,
    });

    const tradesAndRanks = createTradesAndRanksPanel({
        escapeHtml,
        fetchJson,
        showToast,
        toFiniteNumber,
        htmlToFragment,
        isDesktopViewport,
        createInlineErrorBox,
    });

    const monthlyTarget = createMonthlyTargetController({
        fetchJson,
        adminFetch,
        showToast,
        formatUsd,
        formatPct,
        toFiniteNumber,
        createInlineErrorBox,
    });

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

    function applyMood(stats) {
        const down = Boolean(stats && Number.isFinite(Number(stats.total_pnl)) && Number(stats.total_pnl) < 0);
        document.body.classList.toggle('mood-down', down);
    }

    function updateUI(stats, dailyStats, aggregates) {
        const safeStats = stats && typeof stats === 'object' ? stats : {};
        const tradeAggregates = aggregates && typeof aggregates === 'object' ? aggregates : {};
        const totalTrades = Math.max(0, toFiniteNumber(safeStats.total_trades, 0));
        tradesAndRanks.setTotalTrades(totalTrades);
        applyMood(safeStats);

        // 交易盈亏与账户余额是不同口径。
        const totalPnl = toFiniteNumber(safeStats.total_pnl, NaN);
        const pnlEl = document.getElementById('disp-pnl');
        if (pnlEl) {
            pnlEl.textContent = formatUsd(totalPnl);
            pnlEl.className = `text-l2 font-bold pulse-text font-mono tabular-nums mt-1 ${Number.isFinite(totalPnl) && totalPnl < 0 ? 'text-neg' : 'text-pos'}`;
        }

        // This fixed capital is the displayed ROI basis.
        const initialCapital = 24000;
        const roi = initialCapital > 0 && Number.isFinite(totalPnl) ? (totalPnl / initialCapital) * 100 : NaN;
        const roiEl = document.getElementById('disp-roi');
        if (roiEl) {
            roiEl.textContent = formatPct(roi, 2);
            roiEl.className = `text-l2 font-bold font-mono tabular-nums mt-1 ${Number.isFinite(roi) && roi < 0 ? 'text-neg' : 'text-pos'}`;
        }

        const feesEl = document.getElementById('disp-fees');
        if (feesEl) feesEl.textContent = formatUsd(safeStats.total_fees);
        const winsEl = document.getElementById('disp-wins');
        if (winsEl) winsEl.textContent = String(toFiniteNumber(safeStats.win_count, 0));
        const lossesEl = document.getElementById('disp-losses');
        if (lossesEl) lossesEl.textContent = String(toFiniteNumber(safeStats.loss_count, 0));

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
            rrEl.className = `text-l2 font-bold mt-1 font-mono tabular-nums ${Number.isFinite(rr) && rr >= 1.5 ? 'text-warn-tone' : 'text-muted'}`;
        }

        const pf = toFiniteNumber(safeStats.profit_factor, NaN);
        const pfEl = document.getElementById('metric-pf');
        if (pfEl) {
            pfEl.textContent = Number.isFinite(pf) ? pf.toFixed(2) : '--';
            pfEl.className = `text-l2 font-bold mt-1 font-mono tabular-nums ${Number.isFinite(pf) && pf >= 2 ? 'text-pos' : 'text-muted'}`;
        }

        const ev = toFiniteNumber(safeStats.expected_value, NaN);
        const evEl = document.getElementById('metric-ev');
        if (evEl) {
            evEl.textContent = formatUsd(ev, 0);
            evEl.className = `text-l3 font-bold mt-1 font-mono tabular-nums ${Number.isFinite(ev) && ev < 0 ? 'text-neg' : 'text-pos'}`;
        }

        const kelly = toFiniteNumber(safeStats.kelly_criterion, 0);
        const kellyEl = document.getElementById('metric-kelly');
        if (kellyEl) {
            kellyEl.textContent = kelly > 0 ? formatPct(kelly * 100, 1) : '0%';
            kellyEl.className = `text-l2 font-bold mt-2 font-mono tabular-nums ${kelly > 0.2 ? 'text-purple-tone' : 'text-muted'}`;
        }

        const sqn = toFiniteNumber(safeStats.sqn, NaN);
        const sqnEl = document.getElementById('metric-sqn');
        if (sqnEl) {
            sqnEl.textContent = Number.isFinite(sqn) ? sqn.toFixed(2) : '--';
            let sqnColor = 'text-muted';
            if (Number.isFinite(sqn)) {
                if (sqn > 1.6) sqnColor = 'text-blue-tone';
                if (sqn > 2.0) sqnColor = 'text-pos';
                if (sqn > 3.0) sqnColor = 'text-purple-tone';
            }
            sqnEl.className = `text-l2 font-bold mt-2 font-mono tabular-nums ${sqnColor}`;
        }

        const currentStreak = toFiniteNumber(safeStats.current_streak, 0);
        const streakEl = document.getElementById('metric-streak');
        if (streakEl) {
            if (totalTrades === 0 || currentStreak === 0) {
                streakEl.textContent = '--';
                streakEl.className = 'text-l3 font-bold text-muted mt-1 font-mono tabular-nums';
            } else {
                streakEl.textContent = currentStreak > 0 ? `+${currentStreak} W` : `${currentStreak} L`;
                streakEl.className = `text-l3 font-bold mt-1 font-mono tabular-nums ${currentStreak > 0 ? 'text-pos' : 'text-neg'}`;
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

        charts.renderEquityChart(Array.isArray(safeStats.equity_curve) ? safeStats.equity_curve : []);
        charts.renderDurationChart(Array.isArray(tradeAggregates.duration_points) ? tradeAggregates.duration_points : []);
        charts.renderHourlyChart(Array.isArray(tradeAggregates.hourly_pnl) ? tradeAggregates.hourly_pnl : []);
        charts.renderDailyTradesChart(Array.isArray(dailyStats) ? dailyStats : []);
        tradesAndRanks.updateTradePagination();
        tradesAndRanks.renderSymbolLeaderboard(tradeAggregates.symbol_rank || { winners: [], losers: [] });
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

    async function fetchDashboardData() {
        clearDashboardPollTimer();
        const requestSeq = ++dashboardRequestSeq;
        if (dashboardAbortController) {
            dashboardAbortController.abort();
        }
        dashboardAbortController = typeof AbortController === 'function' ? new AbortController() : null;
        dashboardInFlight = true;

        const fetchOptions = dashboardAbortController ? { signal: dashboardAbortController.signal } : {};
        const tradesPromise = tradesAndRanks.fetchTradesPage({ suppressOutOfRangeAlert: true, signal: fetchOptions.signal });

        try {
            const [statusRes, summaryRes, aggregatesRes, dailyStatsRes] = await Promise.allSettled([
                fetchJson('/api/status', fetchOptions),
                fetchJson('/api/summary', fetchOptions),
                fetchJson('/api/trades-aggregates', fetchOptions),
                fetchJson('/api/daily-stats', fetchOptions),
            ]);
            if (requestSeq !== dashboardRequestSeq) return;

            const coreResults = [statusRes, summaryRes, aggregatesRes, dailyStatsRes];
            if (coreResults.some((r) => r.status === 'rejected' && r.reason && r.reason.name === 'AbortError')) {
                return;
            }

            if (statusRes.status === 'fulfilled' && statusRes.value && statusRes.value.configured === false) {
                if (!warnedConfig) {
                    showToast('System Warning: API Keys not configured in .env file', 'warn');
                    warnedConfig = true;
                }
            }

            if (summaryRes.status === 'rejected') {
                console.error('Error fetching summary:', summaryRes.reason);
                if (typeof global.setConnectionStatus === 'function') {
                    global.setConnectionStatus('degraded', 'SYNC ERR');
                }
                setDashboardError('核心仪表盘数据加载失败，请稍后重试');
                showToast('仪表盘数据加载失败，请稍后重试', 'error');
            } else {
                const aggregatesData = aggregatesRes.status === 'fulfilled' ? aggregatesRes.value : {};
                const dailyStatsData = dailyStatsRes.status === 'fulfilled' ? dailyStatsRes.value : [];
                updateUI(summaryRes.value, dailyStatsData, aggregatesData);

                if (aggregatesRes.status === 'rejected' || dailyStatsRes.status === 'rejected') {
                    if (aggregatesRes.status === 'rejected') {
                        console.error('Error fetching trade aggregates:', aggregatesRes.reason);
                    }
                    if (dailyStatsRes.status === 'rejected') {
                        console.error('Error fetching daily stats:', dailyStatsRes.reason);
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
                monthlyTarget.fetchMonthlyProgress({ signal: fetchOptions.signal }),
                tradesPromise,
            ]);
            if (requestSeq !== dashboardRequestSeq) return;

            if (summaryRes.status === 'fulfilled') {
                lastDashboardFetchAt = Date.now();
                updateLastUpdated();
            }
        } catch (error) {
            if (error && error.name === 'AbortError') return;
            console.error('Error fetching data:', error);
            if (typeof global.setConnectionStatus === 'function') {
                global.setConnectionStatus('degraded', 'SYNC ERR');
            }
            setDashboardError('仪表盘数据加载失败，请稍后重试');
            showToast('仪表盘数据加载失败，请稍后重试', 'error');
        } finally {
            if (requestSeq === dashboardRequestSeq) {
                dashboardInFlight = false;
                scheduleDashboardPoll(DASHBOARD_UPDATE_INTERVAL);
            }
        }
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

    monthlyTarget.bindEvents();
    tradesAndRanks.bindEvents();
    watchDesktopViewport(() => tradesAndRanks.handleViewportChange());
    document.addEventListener('visibilitychange', handleDashboardVisibilityChange);

    fetchDashboardData();

    initThemeToggle({
        onChange: (dark, { isInit }) => {
            if (!isInit) {
                charts.updateDashboardChartsTheme(dark);
            }
        },
    });
})(window);

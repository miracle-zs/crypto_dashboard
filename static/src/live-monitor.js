import { computeEquityAnalytics, formatMinutes, formatSignedMoney, toFiniteNumber } from './live-monitor/metrics-engine.js';
import { createMonitorCharts } from './live-monitor/charts.js';
import { createPositionsPanel } from './live-monitor/positions-panel.js';
import { createReviewAndWatch } from './live-monitor/review-and-watch.js';

(function (global) {
    'use strict';

    const {
        escapeHtml,
        fetchJson,
        adminFetch,
        updateLastUpdated,
        setConnectionStatus,
        initThemeToggle,
        formatUsd,
        formatPct: sharedFormatPct,
        createIconsIn,
        htmlToFragment,
        isDesktopViewport,
        watchDesktopViewport,
        showConfirmDialog,
    } = global;

    if (global.lucide && typeof global.lucide.createIcons === 'function') {
        global.lucide.createIcons({ attrs: { 'stroke-width': 1.6 } });
    }

    const UPDATE_INTERVAL = 30000;
    const HIDDEN_UPDATE_INTERVAL = 120000;
    const MAX_SYSTEM_LOG_NODES = 200;
    const DD_LIMIT_PCT = 10;
    const EQUITY_DAILY_TARGET_KEY = 'monitorEquityDailyTarget';

    let balanceData = [];
    let latestCurrentBalance = null;
    let lastFetchTime = 0;
    let currentTimeRange = '1d';
    let currentView = 'equity';
    let lastRequestedTimeRange = '';
    let balanceRequestSeq = 0;
    let balanceAbortController = null;
    let maxDDWindow = null;
    let showMarkers = true;
    let secondaryPanelsInFlight = false;
    let chartRenderTimer = null;
    let updateTimer = null;
    let lastSuccessfulFetch = 0;
    let pollInFlight = false;

    function safeStorageGet(key) {
        try {
            return global.localStorage ? global.localStorage.getItem(key) : null;
        } catch (_err) {
            return null;
        }
    }

    function safeStorageSet(key, value) {
        try {
            if (global.localStorage) {
                global.localStorage.setItem(key, value);
            }
        } catch (_err) {
            // Ignore restricted storage contexts (e.g. private browsing / sandboxed iframes).
        }
    }

    const timeRangeButtons = document.querySelectorAll('.time-range-btn');
    const btnViewEquity = document.getElementById('btn-view-equity');
    const btnViewPercent = document.getElementById('btn-view-percent');
    const btnViewBalance = document.getElementById('btn-view-balance');
    const btnToggleMarkers = document.getElementById('btn-toggle-markers');
    const equityDailyTargetInput = document.getElementById('equity-daily-target');
    const mainContentEl = document.getElementById('main-content');
    const noonLossCheckTimeLabel = mainContentEl?.dataset?.noonLossCheckTime || '11:50';
    const noonReviewTimeLabel = mainContentEl?.dataset?.noonReviewTime || '23:02';

    function getDailyTargetValue() {
        const value = toFiniteNumber(equityDailyTargetInput?.value);
        return value === null || value < 0 ? 1000 : value;
    }

    function logToTerminal(message, type = 'info') {
        const logEl = document.getElementById('system-log');
        if (!logEl) return;
        const time = new Date().toLocaleTimeString();
        let color = 'text-cyan-tone';
        if (type === 'error') color = 'text-neg';
        if (type === 'warn') color = 'text-warn-tone';

        const entry = document.createElement('div');
        entry.className = `terminal-text ${color}`;
        entry.textContent = `${time} - ${message}`;
        logEl.appendChild(entry);
        while (logEl.childElementCount > MAX_SYSTEM_LOG_NODES && logEl.firstElementChild) {
            logEl.removeChild(logEl.firstElementChild);
        }
        logEl.scrollTop = logEl.scrollHeight;
    }

    const charts = createMonitorCharts({ getDailyTargetValue, sharedFormatPct });

    const positionsPanel = createPositionsPanel({
        escapeHtml,
        fetchJson,
        adminFetch,
        createIconsIn,
        htmlToFragment,
        isDesktopViewport,
        formatUsd,
        sharedFormatPct,
        logToTerminal,
        updateLeverage,
        noonLossCheckTimeLabel,
        noonReviewTimeLabel,
    });

    const reviewAndWatch = createReviewAndWatch({
        escapeHtml,
        fetchJson,
        adminFetch,
        htmlToFragment,
        isDesktopViewport,
        sharedFormatPct,
        showConfirmDialog,
        logToTerminal,
    });

    function renderChartNow() {
        charts.updateEquityChart({
            balanceData,
            currentView,
            currentTimeRange,
            showMarkers,
            maxDDWindow,
        });
    }

    function scheduleChartRender(delay = 150) {
        if (chartRenderTimer !== null) {
            clearTimeout(chartRenderTimer);
            chartRenderTimer = null;
        }
        charts.fadeChart();
        chartRenderTimer = setTimeout(() => {
            chartRenderTimer = null;
            renderChartNow();
        }, delay);
    }

    function updateLeverage(openData) {
        const data = openData || positionsPanel.getLatestData();
        const levEl = document.getElementById('disp-leverage');
        if (!levEl) return;

        const summary = data && data.summary ? data.summary : {};
        const totalNotional = summary.total_notional;
        if (totalNotional == null) {
            levEl.textContent = '--';
            return;
        }

        const currentEquity = latestCurrentBalance;
        if (!Number.isFinite(currentEquity) || currentEquity <= 0) {
            levEl.textContent = '--';
            return;
        }

        const leverage = totalNotional / currentEquity;
        levEl.textContent = `${leverage.toFixed(2)}x`;
        if (leverage > 5) levEl.className = 'text-l3 font-bold font-mono tabular-nums text-neg';
        else if (leverage > 3) levEl.className = 'text-l3 font-bold font-mono tabular-nums text-warn-tone';
        else levEl.className = 'text-l3 font-bold font-mono tabular-nums text-cyan-tone';
    }

    function resetBalanceDisplay() {
        maxDDWindow = null;
        latestCurrentBalance = null;
        document.body.classList.remove('mood-down');

        const balanceEl = document.getElementById('disp-balance');
        if (balanceEl) balanceEl.textContent = '--';

        const changeEl = document.getElementById('disp-change');
        if (changeEl) {
            changeEl.textContent = '--';
            changeEl.className = 'text-l3 font-bold font-mono tabular-nums text-muted';
        }

        const rangeLabelMap = { '1h': '1H', '1d': '1D', '1w': '1W', '1m': '1M', '1y': '1Y' };
        const changeLabelEl = document.getElementById('disp-change-label');
        if (changeLabelEl) changeLabelEl.textContent = `${rangeLabelMap[currentTimeRange] || '1D'} Change`;

        updateLeverage(positionsPanel.getLatestData());

        const ddLimitEl = document.getElementById('disp-dd-limit');
        if (ddLimitEl) ddLimitEl.textContent = sharedFormatPct(DD_LIMIT_PCT, 1);

        const ddEl = document.getElementById('disp-dd');
        if (ddEl) {
            ddEl.textContent = '--';
            ddEl.className = 'text-l1 font-bold font-mono tracking-tighter tabular-nums text-muted';
        }

        const statusEl = document.getElementById('disp-dd-status');
        if (statusEl) {
            statusEl.textContent = '--';
            statusEl.className = 'risk-pill risk-safe self-center';
        }

        const bar = document.getElementById('bar-dd');
        if (bar) {
            bar.style.width = '0%';
            bar.style.background = '';
            bar.style.boxShadow = '';
            bar.setAttribute('aria-valuenow', '0');
        }

        for (const id of [
            'disp-dd-amount', 'disp-dd-duration', 'disp-dd-recovery', 'disp-max-dd',
            'disp-velocity', 'disp-vol', 'disp-sharpe', 'disp-calmar', 'disp-winrate', 'disp-score',
        ]) {
            const el = document.getElementById(id);
            if (el) el.textContent = '--';
        }

        const healthRing = document.getElementById('health-ring');
        if (healthRing) {
            healthRing.style.strokeDashoffset = 2 * Math.PI * 56;
            healthRing.style.stroke = '#64748b';
        }
        const healthBandEl = document.getElementById('health-band-badge');
        if (healthBandEl) {
            healthBandEl.textContent = '--';
            healthBandEl.className = 'risk-pill risk-safe';
        }

        charts.updateVolatilityMeta([]);
        charts.updateVolatilityChart([]);
        renderChartNow();
    }

    function updateUI(metrics) {
        const { balances, drawdown, maxDD, ddMinutes, recoveryMinutes, velocity, hourlyVol, score, sharpe, calmar, winRate } = metrics;
        latestCurrentBalance = Number.isFinite(Number(balances.currentBalance))
            ? Number(balances.currentBalance)
            : null;

        document.getElementById('disp-balance').textContent = formatUsd(balances.currentBalance, 2);
        const totalChange = balances.currentBalance - balances.initialBalance;
        const changeEl = document.getElementById('disp-change');
        changeEl.textContent = formatSignedMoney(totalChange, 2, formatUsd);
        changeEl.className = `text-l3 font-bold font-mono tabular-nums ${totalChange >= 0 ? 'text-pos' : 'text-neg'}`;
        document.body.classList.toggle('mood-down', totalChange < 0);

        if (positionsPanel.getLatestData()) {
            updateLeverage(positionsPanel.getLatestData());
        }

        const rangeLabelMap = { '1h': '1H', '1d': '1D', '1w': '1W', '1m': '1M', '1y': '1Y' };
        document.getElementById('disp-change-label').textContent = `${rangeLabelMap[currentTimeRange] || '1D'} Change`;

        const ddLimitEl = document.getElementById('disp-dd-limit');
        if (ddLimitEl) ddLimitEl.textContent = sharedFormatPct(DD_LIMIT_PCT, 1);

        const ddRatio = DD_LIMIT_PCT > 0 ? drawdown / DD_LIMIT_PCT : 0;
        const ddEl = document.getElementById('disp-dd');
        if (ddEl) ddEl.textContent = sharedFormatPct(drawdown, 2);

        const statusEl = document.getElementById('disp-dd-status');
        let statusText = 'SAFE';
        let statusClass = 'risk-safe';
        let ddColor = 'text-pos';
        if (ddRatio >= 1) {
            statusText = 'STOP';
            statusClass = 'risk-danger';
            ddColor = 'text-neg';
        } else if (ddRatio >= 0.8) {
            statusText = 'DANGER';
            statusClass = 'risk-danger';
            ddColor = 'text-neg';
        } else if (ddRatio >= 0.5) {
            statusText = 'CAUTION';
            statusClass = 'risk-caution';
            ddColor = 'text-warn-tone';
        }

        if (ddEl) ddEl.className = `text-l1 font-bold font-mono tracking-tighter tabular-nums ${ddColor}`;
        if (statusEl) {
            statusEl.textContent = statusText;
            statusEl.className = `risk-pill ${statusClass} self-center`;
        }

        const bar = document.getElementById('bar-dd');
        if (bar) {
            const barPct = Math.min(Math.max(ddRatio * 100, 0), 100);
            bar.style.width = `${barPct}%`;
            bar.setAttribute('aria-valuenow', String(Math.round(barPct)));
            let barGradient = 'linear-gradient(90deg, #10b981, #059669)';
            let barGlow = '0 0 8px rgba(16, 185, 129, 0.4)';
            if (ddRatio >= 1) {
                barGradient = 'linear-gradient(90deg, #dc2626, #b91c1c)';
                barGlow = '0 0 10px rgba(220, 38, 38, 0.6)';
            } else if (ddRatio >= 0.8) {
                barGradient = 'linear-gradient(90deg, #f97316, #dc2626)';
                barGlow = '0 0 10px rgba(220, 38, 38, 0.45)';
            } else if (ddRatio >= 0.5) {
                barGradient = 'linear-gradient(90deg, #f59e0b, #f97316)';
                barGlow = '0 0 8px rgba(245, 158, 11, 0.4)';
            }
            bar.style.background = barGradient;
            bar.style.boxShadow = barGlow;
        }

        const ddAmountEl = document.getElementById('disp-dd-amount');
        if (ddAmountEl) {
            const ddAmount = Math.max(0, balances.peakBalance * (drawdown / 100));
            ddAmountEl.textContent = ddAmount > 0 ? formatUsd(-ddAmount, 2) : `-${formatUsd(0, 2)}`;
        }
        const ddDurationEl = document.getElementById('disp-dd-duration');
        if (ddDurationEl) ddDurationEl.textContent = formatMinutes(ddMinutes);
        const ddRecoveryEl = document.getElementById('disp-dd-recovery');
        if (ddRecoveryEl) ddRecoveryEl.textContent = formatMinutes(recoveryMinutes);
        const maxDdEl = document.getElementById('disp-max-dd');
        if (maxDdEl) maxDdEl.textContent = sharedFormatPct(maxDD, 2);

        document.getElementById('disp-velocity').textContent = formatUsd(velocity, 2);
        document.getElementById('disp-vol').textContent = sharedFormatPct(hourlyVol, 2);

        const sharpeEl = document.getElementById('disp-sharpe');
        if (sharpeEl) sharpeEl.textContent = sharpe.toFixed(2);
        const calmarEl = document.getElementById('disp-calmar');
        if (calmarEl) calmarEl.textContent = calmar.toFixed(2);
        const winrateEl = document.getElementById('disp-winrate');
        if (winrateEl) winrateEl.textContent = sharedFormatPct(winRate, 1);

        document.getElementById('disp-score').textContent = score.toFixed(0);
        const healthRing = document.getElementById('health-ring');
        const healthBandEl = document.getElementById('health-band-badge');
        const circumference = 2 * Math.PI * 56;
        healthRing.style.strokeDashoffset = circumference - (score / 100) * circumference;
        if (score > 80) {
            healthRing.style.stroke = '#10b981';
            if (healthBandEl) {
                healthBandEl.textContent = '健康';
                healthBandEl.className = 'risk-pill risk-safe';
            }
        } else if (score > 50) {
            healthRing.style.stroke = '#f59e0b';
            if (healthBandEl) {
                healthBandEl.textContent = '注意';
                healthBandEl.className = 'risk-pill risk-caution';
            }
        } else {
            healthRing.style.stroke = '#ef4444';
            if (healthBandEl) {
                healthBandEl.textContent = '警戒';
                healthBandEl.className = 'risk-pill risk-danger';
            }
        }
    }

    function analyzeAndDisplay() {
        if (balanceData.length === 0) return;
        const analytics = computeEquityAnalytics(balanceData);
        maxDDWindow = analytics.maxDDWindow;
        updateUI(analytics);
        charts.updateVolatilityMeta(analytics.volSeries);
        charts.updateVolatilityChart(analytics.volSeries);
        renderChartNow();
    }

    async function fetchBalance() {
        const requestSeq = ++balanceRequestSeq;
        const requestedRange = currentTimeRange;
        if (balanceAbortController) {
            balanceAbortController.abort();
        }
        balanceAbortController = typeof AbortController === 'function' ? new AbortController() : null;
        try {
            const fetchOptions = balanceAbortController ? { signal: balanceAbortController.signal } : {};
            const data = await fetchJson(`/api/balance-history?time_range=${requestedRange}`, fetchOptions);
            if (requestSeq !== balanceRequestSeq) return { ok: false, aborted: true };
            if (data && data.length > 0) {
                const latestTime = data[data.length - 1].time;
                if (lastRequestedTimeRange !== requestedRange || latestTime > lastFetchTime) {
                    lastFetchTime = latestTime;
                    lastRequestedTimeRange = requestedRange;
                    balanceData = data;
                    logToTerminal(`接收到 ${data.length} 条最新余额数据`);
                    analyzeAndDisplay();
                }
            } else {
                if (lastRequestedTimeRange !== requestedRange) {
                    lastRequestedTimeRange = requestedRange;
                    lastFetchTime = 0;
                    balanceData = [];
                    resetBalanceDisplay();
                }
                logToTerminal('未获取到余额数据', 'warn');
            }
            return { ok: true, aborted: false };
        } catch (error) {
            if (error && error.name === 'AbortError') return { ok: false, aborted: true };
            console.error('Fetch balance error:', error);
            logToTerminal(`余额获取失败: ${error.message}`, 'error');
            return { ok: false, aborted: false };
        }
    }

    async function ensureSecondaryPanels() {
        const loadState = reviewAndWatch.getLoadState();
        if ((loadState.watchNotesLoaded && loadState.reviewHistoryLoaded) || secondaryPanelsInFlight) {
            return;
        }
        secondaryPanelsInFlight = true;
        try {
            const tasks = [];
            if (!loadState.watchNotesLoaded) {
                tasks.push(reviewAndWatch.fetchWatchNotes());
            }
            if (!loadState.reviewHistoryLoaded) {
                tasks.push(reviewAndWatch.fetchNoonReviewHistory());
            }
            await Promise.allSettled(tasks);
        } finally {
            secondaryPanelsInFlight = false;
        }
    }

    async function fetchData() {
        const [balanceResult, positionsOk] = await Promise.all([
            fetchBalance(),
            positionsPanel.fetchOpenPositions(),
        ]);
        const coreOk = Boolean(balanceResult.ok && positionsOk);
        const coreAborted = Boolean(balanceResult.aborted);
        if (typeof requestIdleCallback === 'function') {
            requestIdleCallback(() => { ensureSecondaryPanels(); }, { timeout: 2000 });
        } else {
            setTimeout(() => { ensureSecondaryPanels(); }, 0);
        }
        if (coreOk) updateLastUpdated();
        return { coreOk, coreAborted };
    }

    function updateMarkerToggle() {
        if (!btnToggleMarkers) return;
        btnToggleMarkers.textContent = showMarkers ? '标记:开' : '标记:关';
        btnToggleMarkers.setAttribute('aria-pressed', String(showMarkers));
    }

    function switchView(view) {
        currentView = view;
        btnViewEquity.setAttribute('aria-pressed', String(view === 'equity'));
        btnViewPercent.setAttribute('aria-pressed', String(view === 'percent'));
        btnViewBalance.setAttribute('aria-pressed', String(view === 'balance'));

        scheduleChartRender(150);
    }

    function clearUpdateTimer() {
        if (updateTimer !== null) {
            clearTimeout(updateTimer);
            updateTimer = null;
        }
    }

    function getPollingInterval() {
        return document.visibilityState === 'hidden' ? HIDDEN_UPDATE_INTERVAL : UPDATE_INTERVAL;
    }

    function scheduleNextFetch(delay = getPollingInterval()) {
        clearUpdateTimer();
        updateTimer = setTimeout(() => {
            updateTimer = null;
            runPollCycle();
        }, delay);
    }

    async function runPollCycle() {
        if (pollInFlight) return;
        pollInFlight = true;
        clearUpdateTimer();
        try {
            const { coreOk, coreAborted } = await fetchData();
            if (coreOk) {
                lastSuccessfulFetch = Date.now();
                setConnectionStatus?.('online');
            } else if (!coreAborted) {
                setConnectionStatus?.('degraded', 'SYNC ERR');
            }
        } catch (error) {
            console.error('Polling cycle error:', error);
            logToTerminal(`轮询异常: ${error.message}`, 'error');
            setConnectionStatus?.('degraded', 'SYNC ERR');
        } finally {
            pollInFlight = false;
            scheduleNextFetch(getPollingInterval());
        }
    }

    function handleVisibilityChange() {
        if (document.visibilityState === 'visible') {
            const elapsed = Date.now() - lastSuccessfulFetch;
            if (lastSuccessfulFetch === 0 || elapsed >= UPDATE_INTERVAL) {
                runPollCycle();
            } else {
                scheduleNextFetch(Math.max(1000, UPDATE_INTERVAL - elapsed));
            }
        } else {
            scheduleNextFetch(HIDDEN_UPDATE_INTERVAL);
        }
    }

    if (equityDailyTargetInput) {
        const savedTarget = safeStorageGet(EQUITY_DAILY_TARGET_KEY);
        const parsed = toFiniteNumber(savedTarget);
        if (parsed !== null && parsed >= 0) {
            equityDailyTargetInput.value = String(parsed);
        }
        let lastAppliedTarget = getDailyTargetValue();
        const applyTargetChanged = () => {
            const nextTarget = getDailyTargetValue();
            safeStorageSet(EQUITY_DAILY_TARGET_KEY, String(nextTarget));
            if (nextTarget === lastAppliedTarget) return;
            lastAppliedTarget = nextTarget;
            scheduleChartRender(120);
        };
        equityDailyTargetInput.addEventListener('change', applyTargetChanged);
        equityDailyTargetInput.addEventListener('keydown', (event) => {
            if (event.key === 'Enter') {
                event.preventDefault();
                applyTargetChanged();
            }
        });
    }

    initThemeToggle({ onChange: (dark) => charts.updateChartsTheme(dark) });

    timeRangeButtons.forEach((button) => {
        const isInitActive = button.dataset.range === currentTimeRange;
        button.setAttribute('aria-pressed', String(isInitActive));

        button.addEventListener('click', () => {
            currentTimeRange = button.dataset.range;
            timeRangeButtons.forEach((btn) => {
                btn.setAttribute('aria-pressed', String(btn === button));
            });
            fetchBalance().then(({ ok, aborted }) => {
                if (ok) {
                    updateLastUpdated();
                    setConnectionStatus?.('online');
                } else if (!aborted) {
                    setConnectionStatus?.('degraded', 'SYNC ERR');
                }
            });
        });
    });

    btnViewEquity?.addEventListener('click', () => switchView('equity'));
    btnViewPercent?.addEventListener('click', () => switchView('percent'));
    btnViewBalance?.addEventListener('click', () => switchView('balance'));

    if (btnToggleMarkers) {
        btnToggleMarkers.addEventListener('click', () => {
            showMarkers = !showMarkers;
            updateMarkerToggle();
            scheduleChartRender(150);
        });
        updateMarkerToggle();
    }

    positionsPanel.bindEvents();
    reviewAndWatch.bindEvents();

    watchDesktopViewport(() => {
        positionsPanel.rerender();
        reviewAndWatch.renderIfHasRows();
    });

    document.addEventListener('visibilitychange', handleVisibilityChange);

    logToTerminal('监控系统初始化...');
    runPollCycle();
})(window);

import { computeEquityAnalytics, formatMinutes, formatSignedMoney } from './live-monitor/metrics-engine.js';
import { createMonitorCharts } from './live-monitor/charts.js';
import { createPositionsPanel } from './live-monitor/positions-panel.js';
import { createReviewAndWatch } from './live-monitor/review-and-watch.js';

(function (global) {
    'use strict';

    const {
        escapeHtml,
        adminFetch,
        updateLastUpdated,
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
    let secondaryPanelsLoaded = false;
    let updateTimer = null;
    let lastSuccessfulFetch = 0;
    let pollInFlight = false;

    const timeRangeButtons = document.querySelectorAll('.time-range-btn');
    const btnViewEquity = document.getElementById('btn-view-equity');
    const btnViewPercent = document.getElementById('btn-view-percent');
    const btnViewBalance = document.getElementById('btn-view-balance');
    const btnToggleMarkers = document.getElementById('btn-toggle-markers');
    const equityDailyTargetInput = document.getElementById('equity-daily-target');
    const mainContentEl = document.getElementById('main-content');
    const monitorConfig = global.MONITOR_CONFIG || {};
    const noonLossCheckTimeLabel = mainContentEl?.dataset?.noonLossCheckTime || monitorConfig.noonLossCheckTimeLabel || '11:50';
    const noonReviewTimeLabel = mainContentEl?.dataset?.noonReviewTime || monitorConfig.noonReviewTimeLabel || '23:02';

    function getDailyTargetValue() {
        const value = Number(equityDailyTargetInput?.value);
        return !Number.isFinite(value) || value < 0 ? 1000 : value;
    }

    function logToTerminal(message, type = 'info') {
        const logEl = document.getElementById('system-log');
        if (!logEl) return;
        const time = new Date().toLocaleTimeString();
        let color = 'text-cyan-400';
        if (type === 'error') color = 'text-red-400';
        if (type === 'warn') color = 'text-yellow-400';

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
    global.toggleLongTerm = positionsPanel.toggleLongTerm;

    const reviewAndWatch = createReviewAndWatch({
        escapeHtml,
        adminFetch,
        createIconsIn,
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
        if (leverage > 5) levEl.className = 'text-l3 font-bold text-red-500';
        else if (leverage > 3) levEl.className = 'text-l3 font-bold text-amber-400';
        else levEl.className = 'text-l3 font-bold text-cyan-400';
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
            changeEl.className = 'text-l3 font-bold text-gray-400';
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
            ddEl.className = 'text-l1 font-bold tracking-tighter text-gray-400';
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
        changeEl.className = `text-l3 font-bold ${totalChange >= 0 ? 'text-green-400' : 'text-red-400'}`;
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
        let ddColor = 'text-emerald-400';
        if (ddRatio >= 1) {
            statusText = 'STOP';
            statusClass = 'risk-danger';
            ddColor = 'text-red-400';
        } else if (ddRatio >= 0.8) {
            statusText = 'DANGER';
            statusClass = 'risk-danger';
            ddColor = 'text-red-400';
        } else if (ddRatio >= 0.5) {
            statusText = 'CAUTION';
            statusClass = 'risk-caution';
            ddColor = 'text-amber-400';
        }

        if (ddEl) ddEl.className = `text-l1 font-bold tracking-tighter ${ddColor}`;
        if (statusEl) {
            statusEl.textContent = statusText;
            statusEl.className = `risk-pill ${statusClass} self-center`;
        }

        const bar = document.getElementById('bar-dd');
        if (bar) {
            const barPct = Math.min(Math.max(ddRatio * 100, 0), 100);
            bar.style.width = `${barPct}%`;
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
        const circumference = 2 * Math.PI * 56;
        healthRing.style.strokeDashoffset = circumference - (score / 100) * circumference;
        if (score > 80) healthRing.style.stroke = '#10b981';
        else if (score > 50) healthRing.style.stroke = '#f59e0b';
        else healthRing.style.stroke = '#ef4444';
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
            const response = await fetch(`/api/balance-history?time_range=${requestedRange}`, fetchOptions);
            if (!response.ok) throw new Error(`HTTP error! status: ${response.status}`);

            const data = await response.json();
            if (requestSeq !== balanceRequestSeq) return false;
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
            return true;
        } catch (error) {
            if (error && error.name === 'AbortError') return false;
            console.error('Fetch balance error:', error);
            logToTerminal(`余额获取失败: ${error.message}`, 'error');
            return false;
        }
    }

    function ensureSecondaryPanels() {
        if (secondaryPanelsLoaded) return;
        secondaryPanelsLoaded = true;
        Promise.allSettled([reviewAndWatch.fetchWatchNotes(), reviewAndWatch.fetchNoonReviewHistory()]);
    }

    async function fetchData() {
        const [balanceOk, positionsOk] = await Promise.all([
            fetchBalance(),
            positionsPanel.fetchOpenPositions(),
        ]);
        const coreOk = Boolean(balanceOk && positionsOk);
        if (typeof requestIdleCallback === 'function') {
            requestIdleCallback(() => ensureSecondaryPanels(), { timeout: 2000 });
        } else {
            setTimeout(ensureSecondaryPanels, 0);
        }
        if (coreOk) updateLastUpdated();
        return coreOk;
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

        charts.fadeChart();
        setTimeout(renderChartNow, 150);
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
            const coreOk = await fetchData();
            if (coreOk) lastSuccessfulFetch = Date.now();
        } catch (error) {
            console.error('Polling cycle error:', error);
            logToTerminal(`轮询异常: ${error.message}`, 'error');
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
        const savedTarget = localStorage.getItem(EQUITY_DAILY_TARGET_KEY);
        if (savedTarget !== null && savedTarget !== '') {
            const parsed = Number(savedTarget);
            if (Number.isFinite(parsed) && parsed >= 0) {
                equityDailyTargetInput.value = String(parsed);
            }
        }
        const onTargetChanged = () => {
            localStorage.setItem(EQUITY_DAILY_TARGET_KEY, String(getDailyTargetValue()));
            charts.fadeChart();
            setTimeout(renderChartNow, 120);
        };
        equityDailyTargetInput.addEventListener('change', onTargetChanged);
        equityDailyTargetInput.addEventListener('keyup', (event) => {
            if (event.key === 'Enter') onTargetChanged();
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
            fetchBalance().then((ok) => {
                if (ok) updateLastUpdated();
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
            charts.fadeChart();
            setTimeout(renderChartNow, 150);
        });
        updateMarkerToggle();
    }

    positionsPanel.bindEvents();
    reviewAndWatch.bindEvents();

    watchDesktopViewport(() => {
        const latestPositions = positionsPanel.getLatestData();
        if (latestPositions) positionsPanel.renderOpenPositions(latestPositions);
        reviewAndWatch.renderIfHasRows();
    });

    document.addEventListener('visibilitychange', handleVisibilityChange);

    logToTerminal('监控系统初始化...');
    runPollCycle();
})(window);

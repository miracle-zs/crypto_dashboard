import { createLeaderboardFormatters } from './leaderboard/formatters.js';
import { createCoreBoardsRenderer } from './leaderboard/core-boards.js';
import { createMetricsPanelsRenderer } from './leaderboard/metrics-panels.js';

(function (global) {
    'use strict';

    const {
        escapeHtml: globalEscapeHtml,
        fetchJson,
        initThemeToggle,
        isDesktopViewport,
        watchDesktopViewport,
        setupTablistKeyboard,
    } = global;

    const escapeHtml = typeof globalEscapeHtml === 'function'
        ? globalEscapeHtml
        : (v) => String(v ?? '');

    const els = {
        btnRefresh: document.getElementById('btn-refresh'),
        statusText: document.getElementById('status-text'),
        lastUpdated: document.getElementById('last-updated'),
        metricTop: document.getElementById('metric-top'),
        metricDate: document.getElementById('metric-date'),
        metricTime: document.getElementById('metric-time'),
        gainersTitle: document.getElementById('gainers-title'),
        losersTitle: document.getElementById('losers-title'),
        tableBody: document.getElementById('leaderboard-body'),
        cards: document.getElementById('leaderboard-cards'),
        losersTableBody: document.getElementById('losers-body'),
        losersCards: document.getElementById('losers-cards'),
        reboundPanels: {
            7: {
                summary: document.getElementById('rebound-7-summary'),
                window: document.getElementById('rebound-7-window'),
                body: document.getElementById('rebound-7-body'),
                cards: document.getElementById('rebound-7-cards'),
            },
            30: {
                summary: document.getElementById('rebound-30-summary'),
                window: document.getElementById('rebound-30-window'),
                body: document.getElementById('rebound-30-body'),
                cards: document.getElementById('rebound-30-cards'),
            },
            60: {
                summary: document.getElementById('rebound-60-summary'),
                window: document.getElementById('rebound-60-window'),
                body: document.getElementById('rebound-60-body'),
                cards: document.getElementById('rebound-60-cards'),
            },
            365: {
                summary: document.getElementById('rebound-365-summary'),
                window: document.getElementById('rebound-365-window'),
                body: document.getElementById('rebound-365-body'),
                cards: document.getElementById('rebound-365-cards'),
            },
        },
        losersHitSummary: document.getElementById('losers-hit-summary'),
        losersHitSymbols: document.getElementById('losers-hit-symbols'),
        metric2Summary: document.getElementById('metric2-summary'),
        metric2HitSymbols: document.getElementById('metric2-hit-symbols'),
        metric2SampleNote: document.getElementById('metric2-sample-note'),
        metric2ContinuationPool: document.getElementById('metric2-continuation-pool'),
        metric2Body: document.getElementById('metric2-body'),
        metric2Cards: document.getElementById('metric2-cards'),
        metric3Summary: document.getElementById('metric3-summary'),
        metric3SampleNote: document.getElementById('metric3-sample-note'),
        metric3DistLabel: document.getElementById('metric3-dist-label'),
        metric3DistNeg: document.getElementById('metric3-dist-neg'),
        metric3DistMid: document.getElementById('metric3-dist-mid'),
        metric3DistPos: document.getElementById('metric3-dist-pos'),
        metric3Body: document.getElementById('metric3-body'),
        metric3Cards: document.getElementById('metric3-cards'),
        metricsHistoryBody: document.getElementById('metrics-history-body'),
        metricsHistoryCards: document.getElementById('metrics-history-cards'),
        metricsHistoryChartWrap: document.getElementById('metrics-history-chart-wrap'),
        metricsHistoryChart: document.getElementById('metrics-history-chart'),
        metricsHistoryLegend: document.getElementById('metrics-history-legend'),
        snapshotDateSelect: document.getElementById('snapshot-date'),
        btnMobileGainers: document.getElementById('btn-mobile-gainers'),
        btnMobileLosers: document.getElementById('btn-mobile-losers'),
        panelGainers: document.getElementById('panel-gainers'),
        panelLosers: document.getElementById('panel-losers'),
        metricTabButtons: Array.from(document.querySelectorAll('[data-metric-tab]')),
        metricTabPanels: {
            m2: document.getElementById('metric-panel-m2'),
            m3: document.getElementById('metric-panel-m3'),
            history: document.getElementById('metric-panel-history'),
        },
        reboundTabButtons: Array.from(document.querySelectorAll('[data-rebound-tab]')),
        reboundTabPanels: {
            7: document.getElementById('rebound-panel-7'),
            30: document.getElementById('rebound-panel-30'),
            60: document.getElementById('rebound-panel-60'),
            365: document.getElementById('rebound-panel-365'),
        },
        leaderboardRoot: document.querySelector('.leaderboard-main'),
    };

    if (typeof initThemeToggle === 'function') {
        initThemeToggle();
    }

    if (global.lucide && typeof global.lucide.createIcons === 'function' && els.leaderboardRoot) {
        global.lucide.createIcons({ nodes: [els.leaderboardRoot], attrs: { 'stroke-width': 1.6 } });
    }

    const watchedSymbols = new Set();

    function syncWatchedButtons(symbol) {
        const normalized = String(symbol || '').trim().toUpperCase();
        if (!normalized || typeof document.querySelectorAll !== 'function') return;
        const watched = watchedSymbols.has(normalized);
        document.querySelectorAll('button[data-action="quick-watch"]').forEach((btn) => {
            if (String(btn.dataset?.symbol || '').toUpperCase() !== normalized) return;
            btn.classList.toggle('is-watched', watched);
            btn.setAttribute('aria-pressed', String(watched));
            btn.title = watched ? '已在明日观察' : '加入明日观察';
            btn.textContent = watched ? '已观察' : '+观察';
        });
    }

    const formatters = createLeaderboardFormatters({ escapeHtml, global });
    const coreBoards = createCoreBoardsRenderer({
        escapeHtml,
        isDesktopViewport,
        formatters,
        els,
        isWatched: (sym) => watchedSymbols.has(String(sym || '').trim().toUpperCase()),
    });
    const metricsPanels = createMetricsPanelsRenderer({
        escapeHtml,
        isDesktopViewport,
        formatters,
        els,
    });

    const { applyPanelVisibility, renderEmptyMessage, renderSectionError } = formatters;

    let cachedRows = null;
    let cachedLosersRows = null;
    let cachedMetric2 = undefined;
    let cachedMetric3 = undefined;
    let cachedMetricsHistory = undefined;
    let cachedMetricsHistoryError = null;
    const cachedReboundRows = {};
    const cachedReboundStates = {};

    const DEFAULT_REQUEST_TIMEOUT_MS = 15000;
    const reboundWindows = [7, 30, 60, 365];
    const reboundRequestSeq = { 7: 0, 30: 0, 60: 0, 365: 0 };
    const reboundAbortControllers = { 7: null, 30: null, 60: null, 365: null };
    let leaderboardAbortController = null;
    let metricsHistoryAbortController = null;
    let snapshotDatesAbortController = null;
    let leaderboardRequestSeq = 0;
    let metricsHistoryRequestSeq = 0;
    let pendingReboundHandle = null;
    let pendingReboundIsIdle = false;
    let manualRefreshInFlight = false;
    let activeReboundWindow = 7;
    let currentReboundDate = '';
    let leaderboardLoadStarted = false;

    async function requestJson(url, options = {}) {
        if (typeof fetchJson === 'function') {
            return fetchJson(url, options);
        }
        const timeoutMs = Number.isFinite(options.timeoutMs) ? options.timeoutMs : DEFAULT_REQUEST_TIMEOUT_MS;
        const controller = typeof AbortController === 'function' ? new AbortController() : null;
        const parentSignal = options.signal;
        let onParentAbort = null;
        let timeoutId = null;

        if (controller && parentSignal) {
            if (parentSignal.aborted) {
                controller.abort(parentSignal.reason);
            } else {
                onParentAbort = () => controller.abort(parentSignal.reason);
                parentSignal.addEventListener('abort', onParentAbort, { once: true });
            }
        }
        if (controller && timeoutMs > 0) {
            timeoutId = setTimeout(() => controller.abort(new Error('Request timeout')), timeoutMs);
        }

        try {
            const fetchOptions = { ...options };
            delete fetchOptions.timeoutMs;
            if (controller) {
                fetchOptions.signal = controller.signal;
            }
            const response = await fetch(url, fetchOptions);
            if (!response.ok) throw new Error(`HTTP ${response.status}`);
            return await response.json();
        } finally {
            if (timeoutId !== null) clearTimeout(timeoutId);
            if (parentSignal && onParentAbort) {
                parentSignal.removeEventListener('abort', onParentAbort);
            }
        }
    }

    function normalizeReboundWindow(windowKey) {
        const parsed = Number(windowKey);
        return reboundWindows.includes(parsed) ? parsed : 7;
    }

    function setMobileBoard(board) {
        const showGainers = board !== 'losers';
        if (els.panelGainers) els.panelGainers.classList.toggle('mobile-board-hidden', !showGainers);
        if (els.panelLosers) els.panelLosers.classList.toggle('mobile-board-hidden', showGainers);
        if (els.btnMobileGainers) {
            els.btnMobileGainers.classList.toggle('active', showGainers);
            els.btnMobileGainers.setAttribute('aria-selected', String(showGainers));
        }
        if (els.btnMobileLosers) {
            els.btnMobileLosers.classList.toggle('active', !showGainers);
            els.btnMobileLosers.setAttribute('aria-selected', String(!showGainers));
        }
    }

    function setMetricTab(tabKey) {
        els.metricTabButtons.forEach((btn) => {
            const isActive = btn.dataset.metricTab === tabKey;
            btn.classList.toggle('active', isActive);
            btn.setAttribute('aria-selected', String(isActive));
            btn.setAttribute('tabindex', isActive ? '0' : '-1');
        });

        Object.entries(els.metricTabPanels).forEach(([key, panel]) => {
            applyPanelVisibility(panel, key === tabKey);
        });
    }

    function setReboundTab(windowKey, options = {}) {
        const { loadIfNeeded = true } = options;
        const targetWindow = normalizeReboundWindow(windowKey);
        const targetKey = String(targetWindow);
        activeReboundWindow = targetWindow;
        els.reboundTabButtons.forEach((btn) => {
            const isActive = btn.dataset.reboundTab === targetKey;
            btn.setAttribute('aria-selected', String(isActive));
            btn.setAttribute('tabindex', isActive ? '0' : '-1');
        });

        Object.entries(els.reboundTabPanels).forEach(([key, panel]) => {
            applyPanelVisibility(panel, key === targetKey);
        });

        if (loadIfNeeded && leaderboardLoadStarted) {
            ensureReboundWindowLoaded(targetWindow, currentReboundDate);
        }
    }

    function renderRowsState(rows) {
        cachedRows = coreBoards.renderRows(rows);
    }

    function renderLosersState(rows) {
        cachedLosersRows = coreBoards.renderLosersRows(rows);
    }

    function renderMetric2State(metric) {
        cachedMetric2 = metric;
        metricsPanels.renderMetric2(metric);
    }

    function renderMetric3State(metric) {
        cachedMetric3 = metric;
        metricsPanels.renderMetric3(metric);
    }

    function renderMetricsHistoryErrorState(message) {
        cachedMetricsHistoryError = message;
        metricsPanels.renderMetricsHistoryError(message, loadMetricsHistory);
    }

    function renderMetricsHistoryState(rows) {
        cachedMetricsHistoryError = null;
        cachedMetricsHistory = metricsPanels.renderMetricsHistory(rows);
    }

    function renderReboundRowsState(windowDays, rows, selectedDate = currentReboundDate) {
        const rendered = coreBoards.renderReboundRows(windowDays, rows);
        cachedReboundRows[windowDays] = rendered;
        cachedReboundStates[windowDays] = {
            kind: rendered.length === 0 ? 'empty' : 'rows',
            message: rendered.length === 0 ? `暂无 ${windowDays}D 反弹榜数据` : '',
            rows: rendered,
            selectedDate,
            fetching: false,
        };
    }

    function setReboundIdle(windowDays, selectedDate = currentReboundDate) {
        const panel = els.reboundPanels[windowDays];
        if (!panel?.summary || !panel?.window || !panel?.body || !panel?.cards) return;
        const idleMsg = `点击标签后加载 ${windowDays}D 反弹快照`;
        delete cachedReboundRows[windowDays];
        cachedReboundStates[windowDays] = {
            kind: 'idle',
            message: idleMsg,
            selectedDate,
            fetching: false,
        };
        panel.summary.textContent = 'Top -- · --';
        panel.window.textContent = 'Window -- UTC → snapshot';
        panel.body.innerHTML = '';
        panel.cards.innerHTML = '';
        renderEmptyMessage(panel.body, panel.cards, 8, idleMsg);
    }

    function setReboundLoading(windowDays, selectedDate = currentReboundDate, fetching = false) {
        const panel = els.reboundPanels[windowDays];
        if (!panel?.summary || !panel?.window || !panel?.body || !panel?.cards) return;
        const loadingMsg = `正在加载 ${windowDays}D 反弹快照...`;
        delete cachedReboundRows[windowDays];
        cachedReboundStates[windowDays] = {
            kind: 'loading',
            message: loadingMsg,
            selectedDate,
            fetching,
        };
        panel.summary.textContent = '加载中...';
        panel.window.textContent = '正在加载反弹快照...';
        panel.body.innerHTML = '';
        panel.cards.innerHTML = '';
        renderEmptyMessage(panel.body, panel.cards, 8, loadingMsg);
    }

    function isReboundWindowReadyForDate(windowDays, selectedDate) {
        const state = cachedReboundStates[windowDays];
        if (!state || state.selectedDate !== selectedDate) return false;
        if (state.kind === 'rows' || state.kind === 'empty') return true;
        return state.kind === 'loading' && Boolean(state.fetching);
    }

    function ensureReboundWindowLoaded(windowDays, selectedDate) {
        const normalized = normalizeReboundWindow(windowDays);
        if (isReboundWindowReadyForDate(normalized, selectedDate)) {
            return Promise.resolve();
        }
        return loadReboundSnapshot(normalized, selectedDate);
    }

    function cancelScheduledRebound() {
        if (pendingReboundHandle === null) return;
        if (pendingReboundIsIdle && typeof global.cancelIdleCallback === 'function') {
            global.cancelIdleCallback(pendingReboundHandle);
        } else {
            clearTimeout(pendingReboundHandle);
        }
        pendingReboundHandle = null;
        pendingReboundIsIdle = false;
    }

    function abortPendingReboundRequests() {
        reboundWindows.forEach((windowDays) => {
            reboundRequestSeq[windowDays] += 1;
            if (reboundAbortControllers[windowDays]) {
                reboundAbortControllers[windowDays].abort();
                reboundAbortControllers[windowDays] = null;
            }
        });
    }

    function scheduleReboundSnapshots(requestSeq, selectedDate) {
        cancelScheduledRebound();
        const dispatch = () => {
            pendingReboundHandle = null;
            pendingReboundIsIdle = false;
            if (requestSeq !== leaderboardRequestSeq) return;
            ensureReboundWindowLoaded(activeReboundWindow, selectedDate);
        };
        if (typeof global.requestIdleCallback === 'function') {
            pendingReboundIsIdle = true;
            pendingReboundHandle = global.requestIdleCallback(dispatch, { timeout: 1500 });
        } else {
            pendingReboundIsIdle = false;
            pendingReboundHandle = setTimeout(dispatch, 0);
        }
    }

    function setRefreshButtonLoading(loading) {
        const btnRefresh = els.btnRefresh;
        if (!btnRefresh) return;
        btnRefresh.disabled = loading;
        btnRefresh.setAttribute('aria-busy', String(loading));
        const icon = btnRefresh.querySelector('svg, [data-lucide]');
        let labelEl = btnRefresh.querySelector('.refresh-btn-label');
        if (!labelEl) {
            Array.from(btnRefresh.childNodes).forEach((node) => {
                if (node.nodeType === 3) {
                    node.remove();
                }
            });
            labelEl = document.createElement('span');
            labelEl.className = 'refresh-btn-label';
            btnRefresh.appendChild(labelEl);
        }
        if (icon) {
            icon.classList.toggle('animate-spin', loading);
        }
        labelEl.textContent = loading ? '刷新中...' : '刷新';
    }

    async function loadMetricsHistory() {
        const requestSeq = ++metricsHistoryRequestSeq;
        if (metricsHistoryAbortController) {
            metricsHistoryAbortController.abort();
        }
        metricsHistoryAbortController = typeof AbortController === 'function' ? new AbortController() : null;

        try {
            const options = metricsHistoryAbortController ? { signal: metricsHistoryAbortController.signal } : {};
            const data = await requestJson('/api/leaderboard/metrics-history?limit=30&include_details=false', options);
            if (requestSeq !== metricsHistoryRequestSeq) return;
            renderMetricsHistoryState(Array.isArray(data.rows) ? data.rows : []);
        } catch (err) {
            if (err && err.name === 'AbortError' && requestSeq !== metricsHistoryRequestSeq) return;
            if (requestSeq !== metricsHistoryRequestSeq) return;
            renderMetricsHistoryErrorState(`历史指标加载失败: ${err && err.message ? err.message : '请求失败'}`);
        }
    }

    async function loadReboundSnapshot(windowDays, selectedDate) {
        const panel = els.reboundPanels[windowDays];
        if (!panel?.summary || !panel?.window || !panel?.body || !panel?.cards) return;

        const requestSeq = ++reboundRequestSeq[windowDays];
        if (reboundAbortControllers[windowDays]) {
            reboundAbortControllers[windowDays].abort();
        }
        reboundAbortControllers[windowDays] = typeof AbortController === 'function' ? new AbortController() : null;

        setReboundLoading(windowDays, selectedDate, true);

        const windowEndpoint = `${windowDays}d`;
        const endpoint = selectedDate
            ? `/api/rebound-${windowEndpoint}?date=${encodeURIComponent(selectedDate)}`
            : `/api/rebound-${windowEndpoint}`;

        try {
            const options = reboundAbortControllers[windowDays]
                ? { signal: reboundAbortControllers[windowDays].signal }
                : {};
            const data = await requestJson(endpoint, options);
            if (requestSeq !== reboundRequestSeq[windowDays]) return;
            if (!data.ok) {
                delete cachedReboundRows[windowDays];
                const emptyMsg = data.message || `暂无${windowDays}D反弹快照`;
                cachedReboundStates[windowDays] = {
                    kind: 'empty',
                    message: emptyMsg,
                    selectedDate,
                    fetching: false,
                };
                panel.summary.textContent = 'Top -- · --';
                panel.window.textContent = emptyMsg;
                panel.body.innerHTML = '';
                panel.cards.innerHTML = '';
                renderEmptyMessage(panel.body, panel.cards, 8, emptyMsg);
                return;
            }

            const topCountRaw = data.top_count ?? data.top ?? (Array.isArray(data.rows) ? data.rows.length : 0);
            const topCount = Number(topCountRaw || 0);
            panel.summary.textContent = `Top ${topCount} · ${data.snapshot_date || '--'} ${(data.snapshot_time || '').split(' ').slice(1).join(' ') || '--'}`;
            panel.window.textContent = `Window ${data.window_start_utc || '--'} UTC → snapshot`;
            renderReboundRowsState(windowDays, Array.isArray(data.rows) ? data.rows : [], selectedDate);
        } catch (err) {
            if (err && err.name === 'AbortError' && requestSeq !== reboundRequestSeq[windowDays]) return;
            if (requestSeq !== reboundRequestSeq[windowDays]) return;
            delete cachedReboundRows[windowDays];
            const errMsg = `加载失败: ${err && err.message ? err.message : err}`;
            cachedReboundStates[windowDays] = {
                kind: 'error',
                message: errMsg,
                selectedDate,
                fetching: false,
            };
            panel.summary.textContent = 'Top -- · --';
            panel.window.textContent = errMsg;
            renderSectionError(panel.body, panel.cards, 8, errMsg, () => loadReboundSnapshot(windowDays, selectedDate));
        }
    }

    async function loadSnapshotDates() {
        if (snapshotDatesAbortController) {
            snapshotDatesAbortController.abort();
        }
        snapshotDatesAbortController = typeof AbortController === 'function' ? new AbortController() : null;
        const prevSelection = els.snapshotDateSelect ? els.snapshotDateSelect.value : '';

        try {
            const options = snapshotDatesAbortController ? { signal: snapshotDatesAbortController.signal } : {};
            const payload = await requestJson('/api/leaderboard/dates?limit=120', options);
            const dates = Array.isArray(payload.dates) ? payload.dates : [];
            els.snapshotDateSelect.innerHTML = '<option value="">最新快照 (LATEST)</option>';
            const fragment = document.createDocumentFragment();
            dates.forEach((d) => {
                const opt = document.createElement('option');
                opt.value = d;
                opt.textContent = d;
                fragment.appendChild(opt);
            });
            els.snapshotDateSelect.appendChild(fragment);
            if (prevSelection && dates.includes(prevSelection)) {
                els.snapshotDateSelect.value = prevSelection;
            } else {
                els.snapshotDateSelect.value = '';
            }
        } catch (err) {
            if (err && err.name === 'AbortError') return;
            els.statusText.textContent = `加载日期列表失败: ${err && err.message ? err.message : err}`;
        }
    }

    function clearLeaderboardDisplay() {
        els.metricTop.textContent = '--';
        els.metricDate.textContent = '--';
        els.metricTime.textContent = '--';
        if (els.gainersTitle) els.gainersTitle.textContent = 'GAINERS TOP N';
        if (els.losersTitle) els.losersTitle.textContent = 'LOSERS TOP N';
        renderRowsState([]);
        renderLosersState([]);
        coreBoards.renderLosersReversal(null);
        renderMetric2State(null);
        renderMetric3State(null);
    }

    async function loadLeaderboard() {
        leaderboardLoadStarted = true;
        cancelScheduledRebound();
        abortPendingReboundRequests();
        if (leaderboardAbortController) {
            leaderboardAbortController.abort();
        }
        leaderboardAbortController = typeof AbortController === 'function' ? new AbortController() : null;

        const requestSeq = ++leaderboardRequestSeq;
        if (!manualRefreshInFlight) {
            setRefreshButtonLoading(true);
        }
        els.statusText.textContent = '正在读取快照...';
        const selectedDate = els.snapshotDateSelect ? els.snapshotDateSelect.value : '';
        currentReboundDate = selectedDate;
        reboundWindows.forEach((win) => {
            if (win === activeReboundWindow) {
                setReboundLoading(win, selectedDate, false);
            } else {
                setReboundIdle(win, selectedDate);
            }
        });
        try {
            const endpoint = selectedDate
                ? `/api/leaderboard?date=${encodeURIComponent(selectedDate)}`
                : '/api/leaderboard';
            const options = leaderboardAbortController ? { signal: leaderboardAbortController.signal } : {};
            const data = await requestJson(endpoint, options);
            if (requestSeq !== leaderboardRequestSeq) return;

            if (!data.ok) {
                els.statusText.textContent = `加载失败: ${data.message || data.reason || 'unknown'}`;
                clearLeaderboardDisplay();
                scheduleReboundSnapshots(requestSeq, selectedDate);
                return;
            }

            if (els.metricTop) {
                els.metricTop.textContent = (data.top !== null && data.top !== undefined && data.top !== '') ? data.top : '--';
            }
            if (els.metricDate) {
                els.metricDate.textContent = data.snapshot_date || '--';
            }
            if (els.metricTime) {
                els.metricTime.textContent = (data.snapshot_time || '').split(' ').slice(1).join(' ') || '--';
            }
            const gainersTopCount = Number(data.gainers_top_count ?? data.top ?? 0);
            const losersTopCount = Number(data.losers_top_count ?? (data.losers_rows || []).length ?? 0);
            if (els.gainersTitle) els.gainersTitle.textContent = `GAINERS TOP ${gainersTopCount || 'N'}`;
            if (els.losersTitle) els.losersTitle.textContent = `LOSERS TOP ${losersTopCount || 'N'}`;
            els.statusText.textContent = `快照日期: ${data.snapshot_date || '--'} · 计算区间: ${data.window_start_utc || '--'} UTC 至快照时刻`;
            if (els.lastUpdated) {
                els.lastUpdated.textContent = data.snapshot_time || '--';
            }

            renderRowsState(data.rows || []);
            renderLosersState(data.losers_rows || []);
            coreBoards.renderLosersReversal(data.losers_reversal || null);
            const metric2Data = data.next_day_drop_metric || null;
            if (metric2Data && !metric2Data.continuation_pool) {
                metric2Data.continuation_pool = data.continuation_pool || null;
            }
            renderMetric2State(metric2Data);
            renderMetric3State(data.change_48h_metric || data.short_48h_metric || data.hold_48h_metric || null);
            // 反弹榜为次要区块：主表渲染完成后再懒加载，加快首屏。
            scheduleReboundSnapshots(requestSeq, selectedDate);
        } catch (err) {
            if (err && err.name === 'AbortError' && requestSeq !== leaderboardRequestSeq) return;
            if (requestSeq !== leaderboardRequestSeq) return;
            els.statusText.textContent = `请求异常: ${err && err.message ? err.message : err}`;
            clearLeaderboardDisplay();
            scheduleReboundSnapshots(requestSeq, selectedDate);
        } finally {
            if (requestSeq === leaderboardRequestSeq && !manualRefreshInFlight) {
                setRefreshButtonLoading(false);
            }
        }
    }

    function syncBoardTablistAria() {
        const isSideBySide = typeof global.matchMedia === 'function'
            ? global.matchMedia('(min-width: 1280px)').matches
            : Number(global.innerWidth || 0) >= 1280;
        const pairs = [
            [els.panelGainers, 'btn-mobile-gainers'],
            [els.panelLosers, 'btn-mobile-losers'],
        ];
        pairs.forEach(([panel, labelledBy]) => {
            if (!panel) return;
            if (isSideBySide) {
                panel.removeAttribute('role');
                panel.removeAttribute('aria-labelledby');
            } else {
                panel.setAttribute('role', 'tabpanel');
                panel.setAttribute('aria-labelledby', labelledBy);
            }
        });
    }

    els.btnRefresh?.addEventListener('click', async () => {
        if (manualRefreshInFlight) return;
        manualRefreshInFlight = true;
        setRefreshButtonLoading(true);
        try {
            await loadSnapshotDates();
            await Promise.all([loadLeaderboard(), loadMetricsHistory()]);
        } finally {
            manualRefreshInFlight = false;
            setRefreshButtonLoading(false);
        }
    });
    els.metricsHistoryLegend?.addEventListener('click', (event) => {
        const btn = event.target?.closest?.('button[data-history-series]');
        if (!btn) return;
        metricsPanels.toggleHistorySeries(btn.dataset.historySeries, btn);
    });

    els.leaderboardRoot?.addEventListener('click', async (event) => {
        const btn = event.target?.closest?.('button[data-action="quick-watch"]');
        if (!btn || btn.disabled || typeof global.quickAddWatchNote !== 'function') return;
        const res = await global.quickAddWatchNote(btn.dataset.symbol, btn);
        if (res.ok && res.symbol) {
            watchedSymbols.add(res.symbol);
            syncWatchedButtons(res.symbol);
        }
    });

    els.snapshotDateSelect?.addEventListener('change', loadLeaderboard);
    els.btnMobileGainers?.addEventListener('click', () => setMobileBoard('gainers'));
    els.btnMobileLosers?.addEventListener('click', () => setMobileBoard('losers'));
    els.metricTabButtons.forEach((btn) => {
        btn.addEventListener('click', () => setMetricTab(btn.dataset.metricTab || 'm2'));
    });
    els.reboundTabButtons.forEach((btn) => {
        btn.addEventListener('click', () => setReboundTab(btn.dataset.reboundTab || '7'));
    });

    Object.entries(els.reboundTabPanels).forEach(([key, panel]) => {
        panel?.addEventListener('beforematch', () => setReboundTab(key));
    });
    Object.entries(els.metricTabPanels).forEach(([key, panel]) => {
        panel?.addEventListener('beforematch', () => setMetricTab(key));
    });

    if (typeof setupTablistKeyboard === 'function') {
        setupTablistKeyboard(els.btnMobileGainers?.parentElement, (tab) => {
            setMobileBoard(tab === els.btnMobileLosers ? 'losers' : 'gainers');
        });
        setupTablistKeyboard(els.reboundTabButtons[0]?.parentElement, (tab) => {
            setReboundTab(tab.dataset.reboundTab || '7');
        });
        setupTablistKeyboard(els.metricTabButtons[0]?.parentElement, (tab) => {
            setMetricTab(tab.dataset.metricTab || 'm2');
        });
    }

    if (typeof watchDesktopViewport === 'function') {
        watchDesktopViewport(() => {
            if (cachedRows !== null) renderRowsState(cachedRows);
            if (cachedLosersRows !== null) renderLosersState(cachedLosersRows);
            if (cachedMetric2 !== undefined) renderMetric2State(cachedMetric2);
            if (cachedMetric3 !== undefined) renderMetric3State(cachedMetric3);
            if (cachedMetricsHistoryError) {
                renderMetricsHistoryErrorState(cachedMetricsHistoryError);
            } else if (cachedMetricsHistory !== undefined) {
                renderMetricsHistoryState(cachedMetricsHistory);
            }
            reboundWindows.forEach((win) => {
                const state = cachedReboundStates[win];
                const panel = els.reboundPanels[win];
                if (!state || !panel?.body || !panel?.cards) return;
                if (state.kind === 'rows') {
                    renderReboundRowsState(win, state.rows, state.selectedDate);
                } else if (state.kind === 'error') {
                    renderSectionError(
                        panel.body,
                        panel.cards,
                        8,
                        state.message,
                        () => loadReboundSnapshot(win, state.selectedDate)
                    );
                } else {
                    renderEmptyMessage(panel.body, panel.cards, 8, state.message);
                }
            });
        });
    }

    if (typeof global.matchMedia === 'function') {
        const xlMq = global.matchMedia('(min-width: 1280px)');
        if (typeof xlMq.addEventListener === 'function') {
            xlMq.addEventListener('change', syncBoardTablistAria);
        } else if (typeof xlMq.addListener === 'function') {
            xlMq.addListener(syncBoardTablistAria);
        }
    } else if (typeof global.addEventListener === 'function') {
        global.addEventListener('resize', syncBoardTablistAria);
    }

    syncBoardTablistAria();
    setMobileBoard('gainers');
    setReboundTab('7', { loadIfNeeded: false });
    setMetricTab('m2');

    (async () => {
        if (typeof global.fetchWatchNoteSymbols === 'function') {
            global.fetchWatchNoteSymbols().then((syms) => {
                syms.forEach((s) => {
                    watchedSymbols.add(s);
                    syncWatchedButtons(s);
                });
            }).catch(() => {});
        }
        await Promise.all([loadSnapshotDates(), loadLeaderboard(), loadMetricsHistory()]);
    })();
})(window);

import { createCrashRiskRenderer } from './crash-risk/renderer.js';

(function () {
    const crashRiskRoot = document.querySelector('.crash-risk-main');
    if (window.lucide && typeof window.lucide.createIcons === 'function') {
        window.lucide.createIcons(
            crashRiskRoot ? { nodes: [crashRiskRoot], attrs: { 'stroke-width': 1.6 } } : { attrs: { 'stroke-width': 1.6 } }
        );
    }
    if (typeof window.initThemeToggle === 'function') {
        window.initThemeToggle();
    }

    const els = {
        asOf: document.getElementById('crash-risk-as-of'),
        source: document.getElementById('crash-risk-source'),
        window: document.getElementById('crash-risk-window'),
        refreshBtn: document.getElementById('refresh-btn'),
        refreshState: document.getElementById('crash-risk-refresh-state'),
        summaryTotal: document.getElementById('summary-total'),
        summaryUnknown: document.getElementById('summary-unknown'),
        summaryHigh: document.getElementById('summary-high'),
        summaryWarning: document.getElementById('summary-warning'),
        summaryWatch: document.getElementById('summary-watch'),
        tableBody: document.getElementById('crash-risk-body'),
        cards: document.getElementById('crash-risk-cards'),
        tableShell: document.querySelector('.table-shell'),
        emptyState: document.getElementById('crash-risk-empty'),
        emptyStateTitle: document.getElementById('crash-risk-empty-title'),
        emptyStateBody: document.getElementById('crash-risk-empty-body'),
        detailRank: document.getElementById('crash-risk-detail-rank'),
        detailTitle: document.getElementById('crash-risk-detail-title'),
        detailWatchBtn: document.getElementById('crash-risk-watch-btn'),
        detailStage: document.getElementById('crash-risk-detail-stage'),
        detailScore: document.getElementById('crash-risk-detail-score'),
        detailDriversCount: document.getElementById('crash-risk-detail-drivers-count'),
        detailSourcePill: document.getElementById('crash-risk-detail-source-pill'),
        detailDrivers: document.getElementById('crash-risk-detail-drivers'),
        detailComponents: document.getElementById('crash-risk-detail-components'),
        detailSource: document.getElementById('crash-risk-detail-source'),
        detailAsOf: document.getElementById('crash-risk-detail-asof'),
    };

    const state = {
        payload: null,
        selectedSymbol: null,
        loading: false,
    };
    let crashRiskRequestSeq = 0;
    let crashRiskAbortController = null;

    function isDesktopViewport() {
        return typeof window.isDesktopViewport === 'function'
            ? window.isDesktopViewport()
            : window.innerWidth >= 768;
    }

    const watchedSymbols = new Set();

    function syncWatchedButtons(symbol) {
        const normalized = String(symbol || '').trim().toUpperCase();
        if (!normalized) return;
        const watched = watchedSymbols.has(normalized);
        if (typeof document.querySelectorAll === 'function') {
            document.querySelectorAll('button[data-action="quick-watch"]').forEach((btn) => {
                if (String(btn.dataset?.symbol || '').toUpperCase() !== normalized) return;
                btn.classList.toggle('is-watched', watched);
                btn.setAttribute('aria-pressed', String(watched));
                btn.title = watched ? '已在明日观察' : '加入明日观察';
                const span = btn.querySelector?.('span');
                if (span) {
                    span.textContent = watched ? '已观察' : '观察';
                } else {
                    btn.textContent = watched ? '已观察' : '+观察';
                }
            });
        }
    }

    async function handleQuickWatch(symbol, triggerBtn) {
        if (typeof window.quickAddWatchNote !== 'function') return;
        const res = await window.quickAddWatchNote(symbol, triggerBtn);
        if (res.ok && res.symbol) {
            watchedSymbols.add(res.symbol);
            syncWatchedButtons(res.symbol);
            if (state.payload) {
                renderer.renderRows(state.payload);
            }
        }
    }

    const renderer = createCrashRiskRenderer({
        els,
        state,
        escapeHtml: (val) => (typeof window.escapeHtml === 'function' ? window.escapeHtml(val) : String(val ?? '')),
        toFiniteNumber: window.toFiniteNumber,
        isDesktopViewport,
        onSelectRow: selectCrashRiskRow,
        isWatched: (sym) => watchedSymbols.has(String(sym || '').trim().toUpperCase()),
        onQuickWatch: handleQuickWatch,
    });

    function selectCrashRiskRow(row, rank, payload, options = {}) {
        state.selectedSymbol = row.symbol || null;
        renderer.highlightSelectedRow();
        renderer.renderDetail(row, rank, payload);
        if (options.scrollIntoView && window.innerWidth < 1180) {
            const detailShell = document.querySelector('.detail-shell');
            if (detailShell && typeof detailShell.scrollIntoView === 'function') {
                const prefersReducedMotion = typeof window.matchMedia === 'function'
                    && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
                detailShell.scrollIntoView({
                    behavior: prefersReducedMotion ? 'auto' : 'smooth',
                    block: 'start',
                });
            }
        }
    }

    async function extractResponseError(response) {
        let detail = '';
        const payload = await response.json().catch(() => null);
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
        const error = new Error(detail ? `HTTP ${response.status}: ${detail}` : `HTTP ${response.status}`);
        error.status = response.status;
        return error;
    }

    async function fetchCrashRisk(url, options = {}) {
        const isAdminRequest = options.method === 'POST' || options.admin;
        if (!isAdminRequest && typeof window.fetchJson === 'function') {
            return window.fetchJson(url, {
                credentials: 'same-origin',
                timeoutMs: 15000,
                ...options,
                method: options.method || 'GET',
            });
        }

        const timeoutMs = Number.isFinite(options.timeoutMs)
            ? options.timeoutMs
            : (isAdminRequest ? 90000 : 15000);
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
            const fetchFn = isAdminRequest && typeof window.adminFetch === 'function'
                ? window.adminFetch
                : fetch;
            const requestOptions = {
                credentials: 'same-origin',
                ...options,
                method: options.method || 'GET',
            };
            delete requestOptions.timeoutMs;
            if (controller) {
                requestOptions.signal = controller.signal;
            }
            const response = await fetchFn(url, requestOptions);
            if (!response.ok) {
                throw await extractResponseError(response);
            }
            return await response.json();
        } finally {
            if (timeoutId !== null) clearTimeout(timeoutId);
            if (parentSignal && onParentAbort) {
                parentSignal.removeEventListener('abort', onParentAbort);
            }
        }
    }

    async function loadCrashRisk(url = '/api/crash-risk', options = {}) {
        const requestSeq = ++crashRiskRequestSeq;
        if (crashRiskAbortController) {
            crashRiskAbortController.abort();
        }
        crashRiskAbortController = typeof AbortController === 'function' ? new AbortController() : null;

        const isRefresh = options.method === 'POST';
        renderer.setLoading(true);
        renderer.setRefreshState(isRefresh ? '刷新中' : '加载中', 'warn');
        try {
            const requestOptions = crashRiskAbortController
                ? { ...options, signal: crashRiskAbortController.signal }
                : { ...options };
            const payload = await fetchCrashRisk(url, requestOptions);
            if (requestSeq !== crashRiskRequestSeq) return state.payload;

            state.payload = payload;
            renderer.renderSnapshotSummary(payload);
            renderer.renderSummary(payload);
            renderer.renderRows(payload);
            if (typeof window.updateLastUpdated === 'function') {
                window.updateLastUpdated(payload?.as_of || '--');
            }
            const rows = Array.isArray(payload?.rows) ? payload.rows : [];
            const hasScoredRow = rows.some((row) => row && row.risk_score !== null && row.risk_score !== undefined);
            if (payload?.status === 'partial') {
                renderer.setRefreshState(hasScoredRow ? '部分数据不足（已保存）' : '数据不足（未保存）', 'warn');
            } else if (rows.length === 0) {
                renderer.setRefreshState('无数据', 'neutral');
            } else {
                renderer.setRefreshState(isRefresh ? '已刷新' : '已就绪', 'watch');
            }
            return payload;
        } catch (error) {
            if (error && error.name === 'AbortError' && requestSeq !== crashRiskRequestSeq) {
                return state.payload;
            }
            if (requestSeq !== crashRiskRequestSeq) return state.payload;

            console.error('Failed to load crash risk data', error);
            const errMsg = error && error.message ? error.message : '请求失败';
            renderer.setRefreshState(isRefresh ? '刷新失败' : '加载失败', 'high');
            if (typeof window.showToast === 'function') {
                window.showToast(errMsg, 'error');
            }

            if (state.payload) {
                return state.payload;
            }

            state.payload = null;
            state.selectedSymbol = null;
            renderer.renderSnapshotSummary(null);
            renderer.renderSummary(null);
            if (els.tableShell) {
                els.tableShell.classList.add('hidden');
            }
            if (els.emptyState) {
                els.emptyState.classList.remove('hidden');
                renderer.setEmptyState('error', errMsg);
            }
            renderer.clearNode(els.tableBody);
            renderer.clearNode(els.cards);
            renderer.renderDetail(null, 0, null);
            throw error;
        } finally {
            if (requestSeq === crashRiskRequestSeq) {
                renderer.setLoading(false);
            }
        }
    }

    async function refreshCrashRisk() {
        return loadCrashRisk('/api/crash-risk/refresh', { method: 'POST' });
    }

    if (els.refreshBtn) {
        els.refreshBtn.addEventListener('click', () => {
            refreshCrashRisk().catch(() => {});
        });
    }

    if (els.detailWatchBtn) {
        els.detailWatchBtn.addEventListener('click', () => {
            const sym = els.detailWatchBtn.dataset?.symbol;
            if (sym) handleQuickWatch(sym, els.detailWatchBtn);
        });
    }

    if (typeof window.watchDesktopViewport === 'function') {
        window.watchDesktopViewport(() => {
            if (state.payload) {
                renderer.renderRows(state.payload);
            }
        });
    }

    renderer.setEmptyState('empty');
    if (typeof window.fetchWatchNoteSymbols === 'function') {
        window.fetchWatchNoteSymbols().then((syms) => {
            syms.forEach((s) => watchedSymbols.add(s));
            if (state.payload) {
                renderer.renderRows(state.payload);
            }
        }).catch(() => {});
    }
    loadCrashRisk().catch(() => {});
})();

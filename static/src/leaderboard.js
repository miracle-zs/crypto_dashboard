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

    const btnRefresh = document.getElementById('btn-refresh');
    const statusText = document.getElementById('status-text');
    const lastUpdated = document.getElementById('last-updated');
    const metricTop = document.getElementById('metric-top');
    const metricDate = document.getElementById('metric-date');
    const metricTime = document.getElementById('metric-time');
    const gainersTitle = document.getElementById('gainers-title');
    const losersTitle = document.getElementById('losers-title');
    const tableBody = document.getElementById('leaderboard-body');
    const cards = document.getElementById('leaderboard-cards');
    const losersTableBody = document.getElementById('losers-body');
    const losersCards = document.getElementById('losers-cards');
    const reboundPanels = {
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
    };
    const losersHitSummary = document.getElementById('losers-hit-summary');
    const losersHitSymbols = document.getElementById('losers-hit-symbols');
    const metric2Summary = document.getElementById('metric2-summary');
    const metric2HitSymbols = document.getElementById('metric2-hit-symbols');
    const metric2SampleNote = document.getElementById('metric2-sample-note');
    const metric2ContinuationPool = document.getElementById('metric2-continuation-pool');
    const metric2Body = document.getElementById('metric2-body');
    const metric2Cards = document.getElementById('metric2-cards');
    const metric3Summary = document.getElementById('metric3-summary');
    const metric3SampleNote = document.getElementById('metric3-sample-note');
    const metric3DistLabel = document.getElementById('metric3-dist-label');
    const metric3DistNeg = document.getElementById('metric3-dist-neg');
    const metric3DistMid = document.getElementById('metric3-dist-mid');
    const metric3DistPos = document.getElementById('metric3-dist-pos');
    const metric3Body = document.getElementById('metric3-body');
    const metric3Cards = document.getElementById('metric3-cards');
    const metricsHistoryBody = document.getElementById('metrics-history-body');
    const metricsHistoryCards = document.getElementById('metrics-history-cards');
    const snapshotDateSelect = document.getElementById('snapshot-date');
    const btnMobileGainers = document.getElementById('btn-mobile-gainers');
    const btnMobileLosers = document.getElementById('btn-mobile-losers');
    const panelGainers = document.getElementById('panel-gainers');
    const panelLosers = document.getElementById('panel-losers');
    const metricTabButtons = Array.from(document.querySelectorAll('[data-metric-tab]'));
    const metricTabPanels = {
        m2: document.getElementById('metric-panel-m2'),
        m3: document.getElementById('metric-panel-m3'),
        history: document.getElementById('metric-panel-history'),
    };
    const reboundTabButtons = Array.from(document.querySelectorAll('[data-rebound-tab]'));
    const reboundTabPanels = {
        7: document.getElementById('rebound-panel-7'),
        30: document.getElementById('rebound-panel-30'),
        60: document.getElementById('rebound-panel-60'),
        365: document.getElementById('rebound-panel-365'),
    };
    const leaderboardRoot = document.querySelector('.leaderboard-main');

    if (typeof initThemeToggle === 'function') {
        initThemeToggle();
    }

    if (global.lucide && typeof global.lucide.createIcons === 'function' && leaderboardRoot) {
        global.lucide.createIcons({ nodes: [leaderboardRoot], attrs: { 'stroke-width': 1.6 } });
    }

    let cachedRows = null;
    let cachedLosersRows = null;
    let cachedMetric2 = undefined;
    let cachedMetric3 = undefined;
    let cachedMetricsHistory = undefined;
    let cachedMetricsHistoryError = null;
    const cachedReboundRows = {};
    const cachedReboundStates = {};

    const DEFAULT_REQUEST_TIMEOUT_MS = 15000;
    let leaderboardAbortController = null;
    let metricsHistoryAbortController = null;
    let snapshotDatesAbortController = null;
    const reboundAbortControllers = { 7: null, 30: null, 60: null, 365: null };
    let metricsHistoryRequestSeq = 0;
    let pendingReboundHandle = null;
    let pendingReboundIsIdle = false;
    let manualRefreshInFlight = false;
    let activeReboundWindow = 7;
    let currentReboundDate = '';
    let leaderboardLoadStarted = false;

    function parseFiniteNumber(value) {
        if (typeof global.toFiniteNumber === 'function') {
            return global.toFiniteNumber(value);
        }
        if (value === null || value === undefined || value === '') return null;
        const num = Number(value);
        return Number.isFinite(num) ? num : null;
    }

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

    function renderEmptyMessage(tableTarget, cardTarget, colspan, message) {
        const safeMessage = escapeHtml(message);
        if (tableTarget) {
            tableTarget.innerHTML = `<tr><td class="px-4 py-6 text-center text-slate-500" colspan="${colspan}">${safeMessage}</td></tr>`;
        }
        if (cardTarget) {
            cardTarget.innerHTML = `<div class="text-center text-xs text-slate-500 py-4">${safeMessage}</div>`;
        }
    }

    function formatVolume(value) {
        const num = parseFiniteNumber(value);
        if (num === null) return '--';
        if (num >= 1_000_000_000) return `${(num / 1_000_000_000).toFixed(2)}B`;
        if (num >= 1_000_000) return `${(num / 1_000_000).toFixed(1)}M`;
        if (num >= 1_000) return `${(num / 1_000).toFixed(1)}K`;
        return num.toFixed(0);
    }

    function formatChange(value) {
        const num = parseFiniteNumber(value);
        if (num === null) return '--';
        return `${num >= 0 ? '+' : ''}${num.toFixed(2)}%`;
    }

    function formatPrice(value) {
        const num = parseFiniteNumber(value);
        if (num === null || num <= 0) return '--';
        if (num >= 1000) return num.toLocaleString(undefined, { maximumFractionDigits: 2 });
        if (num >= 1) return num.toFixed(4);
        return num.toFixed(6);
    }

    function formatPercent(value) {
        const num = parseFiniteNumber(value);
        if (num === null) return '--';
        return `${num.toFixed(2)}%`;
    }

    function formatChangeOrDash(value) {
        return formatChange(value);
    }

    function getDrawdownClass(value) {
        const num = parseFiniteNumber(value);
        if (num === null) return 'rank-flat';
        if (num < 0) return 'rank-down';
        if (num > 0) return 'rank-up';
        return 'rank-flat';
    }

    function setMobileBoard(board) {
        const showGainers = board !== 'losers';
        if (panelGainers) panelGainers.classList.toggle('mobile-board-hidden', !showGainers);
        if (panelLosers) panelLosers.classList.toggle('mobile-board-hidden', showGainers);
        if (btnMobileGainers) {
            btnMobileGainers.classList.toggle('active', showGainers);
            btnMobileGainers.setAttribute('aria-selected', String(showGainers));
        }
        if (btnMobileLosers) {
            btnMobileLosers.classList.toggle('active', !showGainers);
            btnMobileLosers.setAttribute('aria-selected', String(!showGainers));
        }
    }

    function applyPanelVisibility(panel, isActive) {
        if (!panel) return;
        if (isActive) {
            panel.removeAttribute('hidden');
        } else {
            panel.setAttribute('hidden', 'until-found');
        }
    }

    function setMetricTab(tabKey) {
        metricTabButtons.forEach((btn) => {
            const isActive = btn.dataset.metricTab === tabKey;
            btn.classList.toggle('active', isActive);
            btn.setAttribute('aria-selected', String(isActive));
            btn.setAttribute('tabindex', isActive ? '0' : '-1');
        });

        Object.entries(metricTabPanels).forEach(([key, panel]) => {
            applyPanelVisibility(panel, key === tabKey);
        });
    }

    function setReboundTab(windowKey, options = {}) {
        const { loadIfNeeded = true } = options;
        const targetWindow = normalizeReboundWindow(windowKey);
        const targetKey = String(targetWindow);
        activeReboundWindow = targetWindow;
        reboundTabButtons.forEach((btn) => {
            const isActive = btn.dataset.reboundTab === targetKey;
            btn.setAttribute('aria-selected', String(isActive));
            btn.setAttribute('tabindex', isActive ? '0' : '-1');
        });

        Object.entries(reboundTabPanels).forEach(([key, panel]) => {
            applyPanelVisibility(panel, key === targetKey);
        });

        if (loadIfNeeded && leaderboardLoadStarted) {
            ensureReboundWindowLoaded(targetWindow, currentReboundDate);
        }
    }

    function renderLosersReversal(stats) {
        if (!losersHitSummary || !losersHitSymbols) return;

        const hits = Number(stats?.hits || 0);
        const baseCount = Number(stats?.base_count || 0);
        const prevDate = stats?.prev_snapshot_date || '--';
        const symbols = Array.isArray(stats?.symbols) ? stats.symbols.filter(Boolean) : [];

        if (baseCount <= 0) {
            losersHitSummary.textContent = '命中 --/-- · 概率 --';
            losersHitSymbols.textContent = '命中 symbols: --（缺少前一日涨幅榜快照）';
            return;
        }

        losersHitSummary.textContent = `命中 ${hits}/${baseCount} · 概率 ${formatPercent(stats?.probability_pct)}`;
        losersHitSymbols.textContent = `对比 ${prevDate} 涨幅榜 · 命中 symbols: ${symbols.length ? symbols.join(', ') : '--'}`;
    }

    function renderMetric2(metric) {
        if (
            !metric2Summary || !metric2HitSymbols || !metric2SampleNote
            || !metric2ContinuationPool || !metric2Body || !metric2Cards
        ) return;

        cachedMetric2 = metric;
        metric2Body.innerHTML = '';
        metric2Cards.innerHTML = '';

        const baseDate = metric?.base_snapshot_date || '--';
        const sampleSize = Number(metric?.sample_size || 0);
        const evaluatedCount = Number(metric?.evaluated_count || 0);
        const hits = Number(metric?.hits || 0);
        const thresholdPct = parseFiniteNumber(metric?.threshold_pct);
        const details = Array.isArray(metric?.details) ? metric.details : [];
        const hitSymbols = Array.isArray(metric?.hit_symbols) ? metric.hit_symbols : [];

        if (evaluatedCount <= 0) {
            metric2Summary.textContent = '命中 --/-- · 概率 --';
            metric2HitSymbols.textContent = '命中 symbols: --';
            metric2SampleNote.textContent = sampleSize > 0
                ? `基于 ${baseDate} 涨幅榜Top${sampleSize} · 当前快照缺少有效次日涨跌幅`
                : '样本信息: 缺少前一日涨幅榜快照';
            metric2ContinuationPool.textContent = '延续上涨池: --';
            renderEmptyMessage(metric2Body, metric2Cards, 5, '暂无次日跌破 -10% 统计数据');
            return;
        }

        metric2Summary.textContent = `命中 ${hits}/${evaluatedCount} · 概率 ${formatPercent(metric?.probability_pct)}`;
        metric2HitSymbols.textContent = `命中 symbols: ${
            hitSymbols.length
                ? hitSymbols.map((item) => `${item.symbol}(${formatChangeOrDash(item.next_change_pct)})`).join(', ')
                : '--'
        }`;
        metric2SampleNote.textContent = `基于 ${baseDate} 涨幅榜Top${sampleSize} · 有效样本 ${evaluatedCount} · 阈值 ${formatChangeOrDash(thresholdPct)}`;
        const continuationRows = Array.isArray(metric?.continuation_pool?.rows)
            ? metric.continuation_pool.rows
            : [];
        const continuationPreview = continuationRows.slice(0, 8).map((item) => {
            const symbol = item?.symbol || '--';
            const pct = formatChangeOrDash(item?.next_change_pct);
            const rankTag = item?.today_gainer_rank ? `#${item.today_gainer_rank}` : '-';
            return `${symbol}(${pct},今日榜位${rankTag})`;
        });
        const stillUpCount = Number(metric?.continuation_pool?.still_up_count || continuationRows.length || 0);
        const stillInTopCount = Number(metric?.continuation_pool?.still_in_gainers_top_count || 0);
        metric2ContinuationPool.textContent = continuationRows.length > 0
            ? `延续上涨池: ${stillUpCount} 个（仍在今日涨幅榜 ${stillInTopCount} 个） · ${continuationPreview.join(', ')}`
            : '延续上涨池: 0 个';

        if (details.length === 0) {
            renderEmptyMessage(metric2Body, metric2Cards, 5, '暂无明细数据');
            return;
        }

        const desktop = isDesktopViewport();
        const fragment = document.createDocumentFragment();

        details.forEach((item) => {
            const hitBadge = item.is_hit
                ? '<span class="metric-hit-badge">YES</span>'
                : '<span class="metric-miss-badge">NO</span>';
            const nextChangeNum = parseFiniteNumber(item.next_change_pct);
            const nextChangeClass = (nextChangeNum !== null && thresholdPct !== null && nextChangeNum <= thresholdPct)
                ? 'rank-down'
                : 'rank-flat';
            const safePrevRank = escapeHtml(item.prev_rank || '--');
            const safeSymbol = escapeHtml(item.symbol || '--');
            const safePrevChange = formatChangeOrDash(item.prev_change_pct);
            const safeNextChange = formatChangeOrDash(item.next_change_pct);

            if (desktop) {
                const tr = document.createElement('tr');
                tr.innerHTML = `
                    <td class="px-4 py-3 font-mono">${safePrevRank}</td>
                    <td class="px-4 py-3 font-semibold">${safeSymbol}</td>
                    <td class="px-4 py-3 text-right font-mono">${safePrevChange}</td>
                    <td class="px-4 py-3 text-right font-mono ${nextChangeClass}">${safeNextChange}</td>
                    <td class="px-4 py-3">${hitBadge}</td>
                `;
                fragment.appendChild(tr);
            } else {
                const card = document.createElement('div');
                card.className = 'mobile-row';
                card.innerHTML = `
                    <div class="flex justify-between items-center mb-2">
                        <span class="font-mono text-xs">昨排 #${safePrevRank}</span>
                        ${hitBadge}
                    </div>
                    <div class="font-bold">${safeSymbol}</div>
                    <div class="mt-1 text-xs text-slate-500">昨日涨幅: ${safePrevChange}</div>
                    <div class="mt-1 text-xs ${nextChangeClass}">次日涨跌: ${safeNextChange}</div>
                `;
                fragment.appendChild(card);
            }
        });

        if (desktop) {
            metric2Body.appendChild(fragment);
        } else {
            metric2Cards.appendChild(fragment);
        }
    }

    function renderMetric3(metric) {
        if (
            !metric3Summary || !metric3SampleNote || !metric3DistLabel
            || !metric3DistNeg || !metric3DistMid || !metric3DistPos
            || !metric3Body || !metric3Cards
        ) {
            return;
        }

        cachedMetric3 = metric;
        metric3Body.innerHTML = '';
        metric3Cards.innerHTML = '';

        const baseDate = metric?.base_snapshot_date || '--';
        const sampleSize = Number(metric?.sample_size || 0);
        const evaluatedCount = Number(metric?.evaluated_count || 0);
        const details = Array.isArray(metric?.details) ? metric.details : [];

        if (evaluatedCount <= 0) {
            metric3Summary.textContent = '下跌占比 -- · <-10%占比 -- · >+10%占比 --';
            metric3SampleNote.textContent = sampleSize > 0
                ? `基于 ${baseDate} 涨幅榜Top${sampleSize} · 当前快照缺少48h有效样本`
                : '样本信息: 缺少两天前涨幅榜快照';
            metric3DistLabel.textContent = '--';
            metric3DistNeg.style.width = '0%';
            metric3DistMid.style.width = '0%';
            metric3DistPos.style.width = '0%';
            renderEmptyMessage(metric3Body, metric3Cards, 5, '暂无 48H 涨跌统计数据');
            return;
        }

        metric3SampleNote.textContent = `基于 ${baseDate} 涨幅榜Top${sampleSize} · 有效样本 ${evaluatedCount}`;

        const changes = details
            .map((item) => parseFiniteNumber(item.change_pct) ?? parseFiniteNumber(item.return_pct))
            .filter((val) => val !== null);
        const downCount = changes.filter((val) => val < 0).length;
        const negCount = changes.filter((val) => val < -10).length;
        const midCount = changes.filter((val) => val >= -10 && val <= 10).length;
        const posCount = changes.filter((val) => val > 10).length;
        const downPct = evaluatedCount > 0 ? (downCount * 100.0 / evaluatedCount) : 0;
        const negPct = evaluatedCount > 0 ? (negCount * 100.0 / evaluatedCount) : 0;
        const midPct = evaluatedCount > 0 ? (midCount * 100.0 / evaluatedCount) : 0;
        const posPct = evaluatedCount > 0 ? (posCount * 100.0 / evaluatedCount) : 0;

        metric3Summary.textContent = `下跌占比 ${formatPercent(downPct)} · <-10%占比 ${formatPercent(negPct)} · >+10%占比 ${formatPercent(posPct)}`;

        metric3DistNeg.style.width = `${negPct.toFixed(2)}%`;
        metric3DistMid.style.width = `${midPct.toFixed(2)}%`;
        metric3DistPos.style.width = `${posPct.toFixed(2)}%`;
        metric3DistLabel.textContent = `<-10% ${negCount} · -10~+10% ${midCount} · >+10% ${posCount}`;

        if (details.length === 0) {
            renderEmptyMessage(metric3Body, metric3Cards, 5, '暂无 48H 明细数据');
            return;
        }

        const sortedDetails = [...details].sort((a, b) => {
            const ar = parseFiniteNumber(a?.change_pct) ?? parseFiniteNumber(a?.return_pct);
            const br = parseFiniteNumber(b?.change_pct) ?? parseFiniteNumber(b?.return_pct);
            if (ar !== null && br !== null) return ar - br;
            if (ar !== null) return -1;
            if (br !== null) return 1;
            const arank = parseFiniteNumber(a?.prev_rank) ?? 9999;
            const brank = parseFiniteNumber(b?.prev_rank) ?? 9999;
            return arank - brank;
        });

        const desktop = isDesktopViewport();
        const fragment = document.createDocumentFragment();

        sortedDetails.forEach((item) => {
            const chgNum = parseFiniteNumber(item.change_pct) ?? parseFiniteNumber(item.return_pct);
            const retClass = chgNum === null
                ? 'rank-flat'
                : (chgNum < 0 ? 'rank-down' : (chgNum > 0 ? 'rank-up' : 'rank-flat'));
            const safePrevRank = escapeHtml(item.prev_rank || '--');
            const safeSymbol = escapeHtml(item.symbol || '--');
            const safeEntryPrice = formatPrice(item.entry_price);
            const safeCurrentPrice = formatPrice(item.current_price);
            const safeChange = formatChangeOrDash(item.change_pct ?? item.return_pct);

            if (desktop) {
                const tr = document.createElement('tr');
                tr.innerHTML = `
                    <td class="px-4 py-3 font-mono">${safePrevRank}</td>
                    <td class="px-4 py-3 font-semibold">${safeSymbol}</td>
                    <td class="px-4 py-3 text-right font-mono">${safeEntryPrice}</td>
                    <td class="px-4 py-3 text-right font-mono">${safeCurrentPrice}</td>
                    <td class="px-4 py-3 text-right font-mono ${retClass}">${safeChange}</td>
                `;
                fragment.appendChild(tr);
            } else {
                const card = document.createElement('div');
                card.className = 'mobile-row';
                card.innerHTML = `
                    <div class="flex justify-between items-center mb-2">
                        <span class="font-mono text-xs">昨排 #${safePrevRank}</span>
                        <span class="${retClass} font-bold">${safeChange}</span>
                    </div>
                    <div class="font-bold">${safeSymbol}</div>
                    <div class="mt-1 text-xs text-slate-500">进场价: ${safeEntryPrice}</div>
                    <div class="mt-1 text-xs text-slate-500">48h价: ${safeCurrentPrice}</div>
                    <div class="mt-1 text-xs ${retClass}">48h涨跌幅: ${safeChange}</div>
                `;
                fragment.appendChild(card);
            }
        });

        if (desktop) {
            metric3Body.appendChild(fragment);
        } else {
            metric3Cards.appendChild(fragment);
        }
    }

    function renderSectionError(tableTarget, cardTarget, colspan, message, onRetry) {
        const safeMessage = escapeHtml(message);
        const errorBoxHtml = `<div class="inline-error-box rounded-lg px-4 py-3 flex items-center justify-between gap-3 text-xs"><span>${safeMessage}</span><button type="button" class="btn-retry px-3 py-1 rounded font-mono text-xs">Retry</button></div>`;
        if (tableTarget) {
            tableTarget.innerHTML = `<tr><td class="px-4 py-6" colspan="${colspan}">${errorBoxHtml}</td></tr>`;
            tableTarget.querySelector('.btn-retry')?.addEventListener('click', onRetry);
        }
        if (cardTarget) {
            cardTarget.innerHTML = errorBoxHtml;
            cardTarget.querySelector('.btn-retry')?.addEventListener('click', onRetry);
        }
    }

    function renderMetricsHistoryError(message) {
        if (!metricsHistoryBody && !metricsHistoryCards) return;
        cachedMetricsHistoryError = message;
        renderSectionError(metricsHistoryBody, metricsHistoryCards, 6, message, loadMetricsHistory);
    }

    function renderMetricsHistory(rows) {
        if (!metricsHistoryBody || !metricsHistoryCards) return;

        cachedMetricsHistoryError = null;
        cachedMetricsHistory = Array.isArray(rows) ? rows : [];
        metricsHistoryBody.innerHTML = '';
        metricsHistoryCards.innerHTML = '';

        if (cachedMetricsHistory.length === 0) {
            renderEmptyMessage(metricsHistoryBody, metricsHistoryCards, 6, '暂无历史指标数据');
            return;
        }

        const desktop = isDesktopViewport();
        const fragment = document.createDocumentFragment();

        cachedMetricsHistory.forEach((item) => {
            const safeSnapshotDate = escapeHtml(item.snapshot_date || '--');
            const m1 = formatPercent(item.m1_prob_pct);
            const m2 = formatPercent(item.m2_prob_pct);
            const m3Neg = formatPercent(item.m3_lt_neg10_pct);
            const m3Pos = formatPercent(item.m3_gt_pos10_pct);
            const evalCount = Number(item.m3_eval_count || 0);

            if (desktop) {
                const tr = document.createElement('tr');
                tr.innerHTML = `
                    <td class="px-4 py-3 font-mono">${safeSnapshotDate}</td>
                    <td class="px-4 py-3 text-right font-mono">${m1}</td>
                    <td class="px-4 py-3 text-right font-mono">${m2}</td>
                    <td class="px-4 py-3 text-right font-mono">${m3Neg}</td>
                    <td class="px-4 py-3 text-right font-mono">${m3Pos}</td>
                    <td class="px-4 py-3 text-right font-mono">${evalCount}</td>
                `;
                fragment.appendChild(tr);
            } else {
                const card = document.createElement('div');
                card.className = 'mobile-row';
                card.innerHTML = `
                    <div class="flex justify-between items-center mb-2">
                        <span class="font-mono text-xs">${safeSnapshotDate}</span>
                        <span class="text-xs text-slate-500">样本 ${evalCount}</span>
                    </div>
                    <div class="mt-1 text-xs text-slate-500">M1 进跌幅榜: ${m1}</div>
                    <div class="mt-1 text-xs text-slate-500">M2 次日&lt;-10%: ${m2}</div>
                    <div class="mt-1 text-xs text-slate-500">M3 &lt;-10%: ${m3Neg}</div>
                    <div class="mt-1 text-xs text-slate-500">M3 &gt;+10%: ${m3Pos}</div>
                `;
                fragment.appendChild(card);
            }
        });

        if (desktop) {
            metricsHistoryBody.appendChild(fragment);
        } else {
            metricsHistoryCards.appendChild(fragment);
        }
    }

    async function loadMetricsHistory() {
        const requestSeq = ++metricsHistoryRequestSeq;
        if (metricsHistoryAbortController) {
            metricsHistoryAbortController.abort();
        }
        metricsHistoryAbortController = typeof AbortController === 'function' ? new AbortController() : null;

        try {
            const options = metricsHistoryAbortController ? { signal: metricsHistoryAbortController.signal } : {};
            const data = await requestJson('/api/leaderboard/metrics-history?limit=30', options);
            if (requestSeq !== metricsHistoryRequestSeq) return;
            renderMetricsHistory(Array.isArray(data.rows) ? data.rows : []);
        } catch (err) {
            if (err && err.name === 'AbortError' && requestSeq !== metricsHistoryRequestSeq) return;
            if (requestSeq !== metricsHistoryRequestSeq) return;
            const errMsg = `历史指标加载失败: ${err && err.message ? err.message : '请求失败'}`;
            renderMetricsHistoryError(errMsg);
        }
    }

    function renderRows(rows) {
        if (!tableBody || !cards) return;
        cachedRows = Array.isArray(rows) ? rows : [];
        tableBody.innerHTML = '';
        cards.innerHTML = '';

        if (cachedRows.length === 0) {
            renderEmptyMessage(tableBody, cards, 7, '暂无涨幅榜数据');
            return;
        }

        const desktop = isDesktopViewport();
        const fragment = document.createDocumentFragment();

        cachedRows.forEach((row, idx) => {
            const held = row.is_held ? '<span class="held-badge">已持仓</span>' : '';
            const dd7Class = getDrawdownClass(row.drawdown_from_7d_high_pct);
            const ddWindowClass = getDrawdownClass(row.drawdown_from_window_high_pct);
            const safeSymbol = escapeHtml(row.symbol || '--');
            const safeChange = formatChange(row.change);
            const changeNum = parseFiniteNumber(row.change);
            const changeClass = changeNum === null
                ? 'rank-flat'
                : (changeNum < 0 ? 'rank-down' : 'rank-up');

            if (desktop) {
                const tr = document.createElement('tr');
                tr.innerHTML = `
                    <td class="px-2.5 py-2.5 font-mono whitespace-nowrap">${idx + 1}</td>
                    <td class="px-2.5 py-2.5 font-semibold whitespace-nowrap">${safeSymbol} ${held}</td>
                    <td class="px-2.5 py-2.5 text-right font-mono whitespace-nowrap">${formatPrice(row.last_price ?? row.price)}</td>
                    <td class="px-2.5 py-2.5 text-right ${changeClass} font-bold whitespace-nowrap">${safeChange}</td>
                    <td class="px-2.5 py-2.5 text-right font-mono whitespace-nowrap ${dd7Class}">${formatPercent(row.drawdown_from_7d_high_pct)}</td>
                    <td class="px-2.5 py-2.5 text-right font-mono whitespace-nowrap ${ddWindowClass}">${formatPercent(row.drawdown_from_window_high_pct)}</td>
                    <td class="px-2.5 py-2.5 text-right font-mono whitespace-nowrap">${formatVolume(row.volume)}</td>
                `;
                fragment.appendChild(tr);
            } else {
                const card = document.createElement('div');
                card.className = 'mobile-row';
                card.innerHTML = `
                    <div class="flex justify-between items-center mb-2">
                        <span class="font-mono text-xs">#${idx + 1}</span>
                        <span class="${changeClass} font-bold">${safeChange}</span>
                    </div>
                    <div class="font-bold">${safeSymbol} ${held}</div>
                    <div class="mobile-core">
                        <div>
                            <div class="k">Price</div>
                            <div class="v">${formatPrice(row.last_price ?? row.price)}</div>
                        </div>
                        <div>
                            <div class="k">Change</div>
                            <div class="v ${changeClass}">${safeChange}</div>
                        </div>
                        <div>
                            <div class="k">24h Vol</div>
                            <div class="v">${formatVolume(row.volume)}</div>
                        </div>
                    </div>
                    <details class="mobile-more">
                        <summary>展开详情</summary>
                        <div class="mt-1 text-xs ${dd7Class}">距7日高点: ${formatPercent(row.drawdown_from_7d_high_pct)}</div>
                        <div class="mt-1 text-xs ${ddWindowClass}">距统计窗口高点: ${formatPercent(row.drawdown_from_window_high_pct)}</div>
                    </details>
                `;
                fragment.appendChild(card);
            }
        });

        if (desktop) {
            tableBody.appendChild(fragment);
        } else {
            cards.appendChild(fragment);
        }
    }

    function renderLosersRows(rows) {
        if (!losersTableBody || !losersCards) return;
        cachedLosersRows = Array.isArray(rows) ? rows : [];
        losersTableBody.innerHTML = '';
        losersCards.innerHTML = '';

        if (cachedLosersRows.length === 0) {
            renderEmptyMessage(losersTableBody, losersCards, 6, '暂无跌幅榜数据');
            return;
        }

        const desktop = isDesktopViewport();
        const fragment = document.createDocumentFragment();

        cachedLosersRows.forEach((row, idx) => {
            const held = row.is_held ? '<span class="held-badge">已持仓</span>' : '';
            const safeSymbol = escapeHtml(row.symbol || '--');
            const safePrevRank = escapeHtml(row.prev_gainer_rank || '--');
            const reversal = row.was_prev_gainer_top
                ? `<span class="reversal-badge">昨涨#${safePrevRank}</span>`
                : '<span class="text-xs text-slate-400">--</span>';
            const reversalText = row.was_prev_gainer_top
                ? `是 (昨涨#${safePrevRank})`
                : '否';
            const safeChange = formatChange(row.change);
            const changeNum = parseFiniteNumber(row.change);
            const changeClass = changeNum === null
                ? 'rank-flat'
                : (changeNum > 0 ? 'rank-up' : 'rank-down');

            if (desktop) {
                const tr = document.createElement('tr');
                tr.innerHTML = `
                    <td class="px-2.5 py-2.5 font-mono whitespace-nowrap">${idx + 1}</td>
                    <td class="px-2.5 py-2.5 font-semibold whitespace-nowrap">${safeSymbol} ${held}</td>
                    <td class="px-2.5 py-2.5 text-right font-mono whitespace-nowrap">${formatPrice(row.last_price ?? row.price)}</td>
                    <td class="px-2.5 py-2.5 text-right ${changeClass} font-bold whitespace-nowrap">${safeChange}</td>
                    <td class="px-2.5 py-2.5 text-right font-mono whitespace-nowrap">${formatVolume(row.volume)}</td>
                    <td class="px-2.5 py-2.5 whitespace-nowrap">${reversal}</td>
                `;
                fragment.appendChild(tr);
            } else {
                const card = document.createElement('div');
                card.className = 'mobile-row';
                card.innerHTML = `
                    <div class="flex justify-between items-center mb-2">
                        <span class="font-mono text-xs">#${idx + 1}</span>
                        <span class="${changeClass} font-bold">${safeChange}</span>
                    </div>
                    <div class="font-bold">${safeSymbol} ${held}</div>
                    <div class="mobile-core">
                        <div>
                            <div class="k">Price</div>
                            <div class="v">${formatPrice(row.last_price ?? row.price)}</div>
                        </div>
                        <div>
                            <div class="k">Change</div>
                            <div class="v ${changeClass}">${safeChange}</div>
                        </div>
                        <div>
                            <div class="k">24h Vol</div>
                            <div class="v">${formatVolume(row.volume)}</div>
                        </div>
                    </div>
                    <details class="mobile-more">
                        <summary>展开详情</summary>
                        <div class="mt-1 text-xs text-slate-500">昨涨幅榜Top10: ${reversalText}</div>
                    </details>
                `;
                fragment.appendChild(card);
            }
        });

        if (desktop) {
            losersTableBody.appendChild(fragment);
        } else {
            losersCards.appendChild(fragment);
        }
    }

    function renderReboundRows(windowDays, rows, selectedDate = currentReboundDate) {
        const panel = reboundPanels[windowDays];
        if (!panel?.body || !panel?.cards) return;

        const reboundRows = Array.isArray(rows) ? rows : [];
        cachedReboundRows[windowDays] = reboundRows;
        cachedReboundStates[windowDays] = {
            kind: reboundRows.length === 0 ? 'empty' : 'rows',
            message: reboundRows.length === 0 ? `暂无 ${windowDays}D 反弹榜数据` : '',
            rows: reboundRows,
            selectedDate,
            fetching: false,
        };

        const reboundBody = panel.body;
        const reboundCards = panel.cards;
        const lowField = `low_${windowDays}d`;
        const lowAtField = `low_${windowDays}d_at_utc`;
        const reboundField = `rebound_${windowDays}d_pct`;

        reboundBody.innerHTML = '';
        reboundCards.innerHTML = '';

        if (reboundRows.length === 0) {
            renderEmptyMessage(reboundBody, reboundCards, 8, `暂无 ${windowDays}D 反弹榜数据`);
            return;
        }

        const desktop = isDesktopViewport();
        const fragment = document.createDocumentFragment();

        reboundRows.forEach((row, idx) => {
            const isSevenDay = Number(windowDays) === 7;
            const lowValue = row[lowField] ?? (isSevenDay ? row.low_14d : undefined);
            const lowAtValue = row[lowAtField] ?? (isSevenDay ? row.low_14d_at_utc : undefined);
            const reboundRaw = row[reboundField] ?? (isSevenDay ? row.rebound_14d_pct : undefined);
            const reboundPct = parseFiniteNumber(reboundRaw);
            const reboundClass = reboundPct === null
                ? 'rank-flat'
                : (reboundPct >= 0 ? 'rank-up' : 'rank-down');
            const dd7Class = getDrawdownClass(row.drawdown_from_7d_high_pct);
            const ddWindowClass = getDrawdownClass(row.drawdown_from_window_high_pct);
            const held = row.is_held ? '<span class="held-badge">已持仓</span>' : '';
            const safeRank = escapeHtml(row.rank || idx + 1);
            const safeSymbol = escapeHtml(row.symbol || '--');
            const safeLowAt = escapeHtml(lowAtValue || '--');

            if (desktop) {
                const tr = document.createElement('tr');
                tr.innerHTML = `
                    <td class="px-4 py-3 font-mono">${safeRank}</td>
                    <td class="px-4 py-3 font-semibold">${safeSymbol} ${held}</td>
                    <td class="px-4 py-3 text-right font-mono">${formatPrice(lowValue)}</td>
                    <td class="px-4 py-3 text-right font-mono">${formatPrice(row.current_price)}</td>
                    <td class="px-4 py-3 text-right ${reboundClass} font-bold">${formatChangeOrDash(reboundRaw)}</td>
                    <td class="px-4 py-3 text-right font-mono ${dd7Class}">${formatPercent(row.drawdown_from_7d_high_pct)}</td>
                    <td class="px-4 py-3 text-right font-mono ${ddWindowClass}">${formatPercent(row.drawdown_from_window_high_pct)}</td>
                    <td class="px-4 py-3 text-right font-mono">${safeLowAt}</td>
                `;
                fragment.appendChild(tr);
            } else {
                const card = document.createElement('div');
                card.className = 'mobile-row';
                card.innerHTML = `
                    <div class="flex justify-between items-center mb-2">
                        <span class="font-mono text-xs">#${safeRank}</span>
                        <span class="${reboundClass} font-bold">${formatChangeOrDash(reboundRaw)}</span>
                    </div>
                    <div class="font-bold">${safeSymbol} ${held}</div>
                    <div class="mobile-core">
                        <div>
                            <div class="k">${windowDays}D Low</div>
                            <div class="v">${formatPrice(lowValue)}</div>
                        </div>
                        <div>
                            <div class="k">Current</div>
                            <div class="v">${formatPrice(row.current_price)}</div>
                        </div>
                        <div>
                            <div class="k">Rebound</div>
                            <div class="v ${reboundClass}">${formatChangeOrDash(reboundRaw)}</div>
                        </div>
                    </div>
                    <details class="mobile-more">
                        <summary>展开详情</summary>
                        <div class="mt-2 text-xs text-slate-500">低点日期(UTC): ${safeLowAt}</div>
                        <div class="mt-1 text-xs ${dd7Class}">距7日高点: ${formatPercent(row.drawdown_from_7d_high_pct)}</div>
                        <div class="mt-1 text-xs ${ddWindowClass}">距统计窗口高点: ${formatPercent(row.drawdown_from_window_high_pct)}</div>
                    </details>
                `;
                fragment.appendChild(card);
            }
        });

        if (desktop) {
            reboundBody.appendChild(fragment);
        } else {
            reboundCards.appendChild(fragment);
        }
    }

    function setReboundIdle(windowDays, selectedDate = currentReboundDate) {
        const panel = reboundPanels[windowDays];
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
        const panel = reboundPanels[windowDays];
        if (!panel?.summary || !panel?.window || !panel?.body || !panel?.cards) return;
        const loadingMsg = `正在加载 ${windowDays}D 反弹快照...`;
        delete cachedReboundRows[windowDays];
        cachedReboundStates[windowDays] = {
            kind: 'loading',
            message: loadingMsg,
            selectedDate,
            fetching,
        };
        panel.summary.textContent = 'Loading...';
        panel.window.textContent = '正在加载反弹快照...';
        panel.body.innerHTML = '';
        panel.cards.innerHTML = '';
        renderEmptyMessage(panel.body, panel.cards, 8, loadingMsg);
    }

    let leaderboardRequestSeq = 0;
    const reboundWindows = [7, 30, 60, 365];
    const reboundRequestSeq = { 7: 0, 30: 0, 60: 0, 365: 0 };

    function normalizeReboundWindow(windowKey) {
        const parsed = Number(windowKey);
        return reboundWindows.includes(parsed) ? parsed : 7;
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
        labelEl.textContent = loading ? '刷新中...' : 'REFRESH';
    }

    async function loadReboundSnapshot(windowDays, selectedDate) {
        const panel = reboundPanels[windowDays];
        if (!panel?.summary || !panel?.window || !panel?.body || !panel?.cards) return;

        const requestSeq = ++reboundRequestSeq[windowDays];
        if (reboundAbortControllers[windowDays]) {
            reboundAbortControllers[windowDays].abort();
        }
        reboundAbortControllers[windowDays] = typeof AbortController === 'function' ? new AbortController() : null;

        const reboundSummary = panel.summary;
        const reboundWindow = panel.window;
        const reboundBody = panel.body;
        const reboundCards = panel.cards;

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
                reboundSummary.textContent = 'Top -- · --';
                reboundWindow.textContent = emptyMsg;
                reboundBody.innerHTML = '';
                reboundCards.innerHTML = '';
                renderEmptyMessage(reboundBody, reboundCards, 8, emptyMsg);
                return;
            }

            const topCountRaw = data.top_count ?? data.top ?? (Array.isArray(data.rows) ? data.rows.length : 0);
            const topCount = Number(topCountRaw || 0);
            reboundSummary.textContent = `Top ${topCount} · ${data.snapshot_date || '--'} ${(data.snapshot_time || '').split(' ').slice(1).join(' ') || '--'}`;
            reboundWindow.textContent = `Window ${data.window_start_utc || '--'} UTC → snapshot`;
            renderReboundRows(windowDays, Array.isArray(data.rows) ? data.rows : [], selectedDate);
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
            reboundSummary.textContent = 'Top -- · --';
            reboundWindow.textContent = errMsg;
            renderSectionError(reboundBody, reboundCards, 8, errMsg, () => loadReboundSnapshot(windowDays, selectedDate));
        }
    }

    async function loadSnapshotDates() {
        if (snapshotDatesAbortController) {
            snapshotDatesAbortController.abort();
        }
        snapshotDatesAbortController = typeof AbortController === 'function' ? new AbortController() : null;
        const prevSelection = snapshotDateSelect ? snapshotDateSelect.value : '';

        try {
            const options = snapshotDatesAbortController ? { signal: snapshotDatesAbortController.signal } : {};
            const payload = await requestJson('/api/leaderboard/dates?limit=120', options);
            const dates = Array.isArray(payload.dates) ? payload.dates : [];
            snapshotDateSelect.innerHTML = '<option value="">LATEST</option>';
            const fragment = document.createDocumentFragment();
            dates.forEach((d) => {
                const opt = document.createElement('option');
                opt.value = d;
                opt.textContent = d;
                fragment.appendChild(opt);
            });
            snapshotDateSelect.appendChild(fragment);
            if (prevSelection && dates.includes(prevSelection)) {
                snapshotDateSelect.value = prevSelection;
            } else {
                snapshotDateSelect.value = '';
            }
        } catch (err) {
            if (err && err.name === 'AbortError') return;
            statusText.textContent = `加载日期列表失败: ${err && err.message ? err.message : err}`;
        }
    }

    function clearLeaderboardDisplay() {
        metricTop.textContent = '--';
        metricDate.textContent = '--';
        metricTime.textContent = '--';
        if (gainersTitle) gainersTitle.textContent = 'GAINERS TOP N';
        if (losersTitle) losersTitle.textContent = 'LOSERS TOP N';
        renderRows([]);
        renderLosersRows([]);
        renderLosersReversal(null);
        renderMetric2(null);
        renderMetric3(null);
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
        statusText.textContent = '正在读取快照...';
        const selectedDate = snapshotDateSelect ? snapshotDateSelect.value : '';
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
                statusText.textContent = `加载失败: ${data.message || data.reason || 'unknown'}`;
                clearLeaderboardDisplay();
                scheduleReboundSnapshots(requestSeq, selectedDate);
                return;
            }

            if (metricTop) {
                metricTop.textContent = (data.top !== null && data.top !== undefined && data.top !== '') ? data.top : '--';
            }
            if (metricDate) {
                metricDate.textContent = data.snapshot_date || '--';
            }
            if (metricTime) {
                metricTime.textContent = (data.snapshot_time || '').split(' ').slice(1).join(' ') || '--';
            }
            const gainersTopCount = Number(data.gainers_top_count ?? data.top ?? 0);
            const losersTopCount = Number(data.losers_top_count ?? (data.losers_rows || []).length ?? 0);
            if (gainersTitle) gainersTitle.textContent = `GAINERS TOP ${gainersTopCount || 'N'}`;
            if (losersTitle) losersTitle.textContent = `LOSERS TOP ${losersTopCount || 'N'}`;
            statusText.textContent = `快照日期: ${data.snapshot_date || '--'} · 计算区间: ${data.window_start_utc || '--'} UTC 至快照时刻`;
            if (lastUpdated) {
                lastUpdated.textContent = data.snapshot_time || '--';
            }

            const rows = data.rows || [];
            const losersRows = data.losers_rows || [];
            renderRows(rows);
            renderLosersRows(losersRows);
            renderLosersReversal(data.losers_reversal || null);
            const metric2Data = data.next_day_drop_metric || null;
            if (metric2Data && !metric2Data.continuation_pool) {
                metric2Data.continuation_pool = data.continuation_pool || null;
            }
            renderMetric2(metric2Data);
            renderMetric3(data.change_48h_metric || data.short_48h_metric || data.hold_48h_metric || null);
            // 反弹榜为次要区块：主表渲染完成后再懒加载，加快首屏。
            scheduleReboundSnapshots(requestSeq, selectedDate);
        } catch (err) {
            if (err && err.name === 'AbortError' && requestSeq !== leaderboardRequestSeq) return;
            if (requestSeq !== leaderboardRequestSeq) return;
            statusText.textContent = `请求异常: ${err && err.message ? err.message : err}`;
            clearLeaderboardDisplay();
            scheduleReboundSnapshots(requestSeq, selectedDate);
        } finally {
            if (requestSeq === leaderboardRequestSeq && !manualRefreshInFlight) {
                setRefreshButtonLoading(false);
            }
        }
    }

    btnRefresh?.addEventListener('click', async () => {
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
    snapshotDateSelect?.addEventListener('change', loadLeaderboard);
    btnMobileGainers?.addEventListener('click', () => setMobileBoard('gainers'));
    btnMobileLosers?.addEventListener('click', () => setMobileBoard('losers'));
    metricTabButtons.forEach((btn) => {
        btn.addEventListener('click', () => setMetricTab(btn.dataset.metricTab || 'm2'));
    });
    reboundTabButtons.forEach((btn) => {
        btn.addEventListener('click', () => setReboundTab(btn.dataset.reboundTab || '7'));
    });

    Object.entries(reboundTabPanels).forEach(([key, panel]) => {
        panel?.addEventListener('beforematch', () => setReboundTab(key));
    });
    Object.entries(metricTabPanels).forEach(([key, panel]) => {
        panel?.addEventListener('beforematch', () => setMetricTab(key));
    });

    if (typeof setupTablistKeyboard === 'function') {
        setupTablistKeyboard(btnMobileGainers?.parentElement, (tab) => {
            setMobileBoard(tab === btnMobileLosers ? 'losers' : 'gainers');
        });
        setupTablistKeyboard(reboundTabButtons[0]?.parentElement, (tab) => {
            setReboundTab(tab.dataset.reboundTab || '7');
        });
        setupTablistKeyboard(metricTabButtons[0]?.parentElement, (tab) => {
            setMetricTab(tab.dataset.metricTab || 'm2');
        });
    }

    if (typeof watchDesktopViewport === 'function') {
        watchDesktopViewport(() => {
            if (cachedRows !== null) renderRows(cachedRows);
            if (cachedLosersRows !== null) renderLosersRows(cachedLosersRows);
            if (cachedMetric2 !== undefined) renderMetric2(cachedMetric2);
            if (cachedMetric3 !== undefined) renderMetric3(cachedMetric3);
            if (cachedMetricsHistoryError) {
                renderMetricsHistoryError(cachedMetricsHistoryError);
            } else if (cachedMetricsHistory !== undefined) {
                renderMetricsHistory(cachedMetricsHistory);
            }
            reboundWindows.forEach((win) => {
                const state = cachedReboundStates[win];
                const panel = reboundPanels[win];
                if (!state || !panel?.body || !panel?.cards) return;
                if (state.kind === 'rows') {
                    renderReboundRows(win, state.rows, state.selectedDate);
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

    function syncBoardTablistAria() {
        const isSideBySide = typeof global.matchMedia === 'function'
            ? global.matchMedia('(min-width: 1280px)').matches
            : Number(global.innerWidth || 0) >= 1280;
        const pairs = [
            [panelGainers, 'btn-mobile-gainers'],
            [panelLosers, 'btn-mobile-losers'],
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
        await loadSnapshotDates();
        await Promise.all([loadLeaderboard(), loadMetricsHistory()]);
    })();
})(window);

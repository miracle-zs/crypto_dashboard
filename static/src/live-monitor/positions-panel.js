import { adminFetchJson, formatNumber, formatSignedMoney, toFiniteNumber } from './metrics-engine.js';

const OPEN_POSITIONS_MOBILE_COLLAPSE_LIMIT = 6;

export function createPositionsPanel({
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
    onRiskSummaryUpdate,
    noonLossCheckTimeLabel,
    noonReviewTimeLabel,
}) {
    let openPositionsRequestSeq = 0;
    let openPositionsAbortController = null;
    let latestOpenPositionsData = null;
    let latestOpenPositionsVersion = null;
    let openPositionsMobileExpanded = false;
    let openPositionsErrorMessage = null;
    let activeFilter = 'all';
    let sortKey = 'entry_time';
    let sortDirection = 'descending';

    function isPositionStale(pos) {
        return !pos?.is_long_term && (toFiniteNumber(pos?.holding_minutes) ?? 0) > 2880;
    }

    function isPositionLosing(pos) {
        const upnl = toFiniteNumber(pos?.unrealized_pnl);
        return upnl !== null && upnl < 0;
    }

    function getSortMetric(pos, key) {
        if (key === 'entry_time') {
            return Date.parse(String(pos?.entry_time || '').replace(' ', 'T')) || 0;
        }
        const val = toFiniteNumber(pos?.[key]);
        return val === null ? Number.NEGATIVE_INFINITY : val;
    }

    function filterPositions(positions) {
        if (activeFilter === 'losing') {
            return positions.filter(isPositionLosing);
        }
        if (activeFilter === 'stale') {
            return positions.filter(isPositionStale);
        }
        if (activeFilter === 'exclude_lt') {
            return positions.filter((p) => p?.is_long_term !== true);
        }
        return positions;
    }

    function sortPositionsList(positions) {
        const factor = sortDirection === 'ascending' ? 1 : -1;
        return [...positions].sort((a, b) => {
            const diff = getSortMetric(a, sortKey) - getSortMetric(b, sortKey);
            if (diff !== 0) return factor * diff;
            return getSortMetric(b, 'entry_time') - getSortMetric(a, 'entry_time');
        });
    }

    function updateFilterCountsAndButtons(positions) {
        const counts = {
            all: positions.length,
            losing: positions.filter(isPositionLosing).length,
            stale: positions.filter(isPositionStale).length,
            exclude_lt: positions.filter((p) => p?.is_long_term !== true).length,
        };
        const filterBar = document.getElementById('positions-filter-bar');
        if (filterBar) {
            filterBar.querySelectorAll('button[data-pos-filter]').forEach((btn) => {
                const mode = btn.dataset.posFilter;
                btn.setAttribute('aria-pressed', String(mode === activeFilter));
                const countSpan = btn.querySelector('[data-filter-count]');
                if (countSpan && Object.prototype.hasOwnProperty.call(counts, mode)) {
                    countSpan.textContent = String(counts[mode]);
                }
            });
        }
        return counts;
    }

    function syncSortControls() {
        const table = document.getElementById('open-positions-table');
        if (table && table.tHead && table.tHead.rows[0]) {
            Array.from(table.tHead.rows[0].cells).forEach((th) => {
                if (th.dataset.sortKey === sortKey) {
                    th.setAttribute('aria-sort', sortDirection);
                } else {
                    th.removeAttribute('aria-sort');
                }
            });
        }
        const mobileSort = document.getElementById('open-positions-mobile-sort');
        if (mobileSort) {
            const composed = `${sortKey}:${sortDirection}`;
            const hasOption = Array.from(mobileSort.options || []).some((opt) => opt.value === composed);
            if (hasOption) {
                mobileSort.value = composed;
            }
        }
    }

    function announceSort(label, count) {
        const statusEl = document.getElementById('open-positions-sort-status');
        if (!statusEl) return;
        const dirText = sortDirection === 'ascending' ? '升序' : '降序';
        statusEl.textContent = `已按 ${label} ${dirText}排列，共 ${count} 条持仓`;
    }

    function reorderDesktopRowsInPlace() {
        const tbody = document.getElementById('open-positions-body');
        if (!tbody) return false;
        const rows = Array.from(tbody.querySelectorAll('tr[data-pos-uid]'));
        if (rows.length <= 1) return false;
        const factor = sortDirection === 'ascending' ? 1 : -1;
        const attrName = `data-sort-${sortKey.replace(/_/g, '-')}`;
        const ordered = rows.sort((a, b) => {
            const av = Number(a.getAttribute(attrName));
            const bv = Number(b.getAttribute(attrName));
            const aNum = Number.isFinite(av) ? av : Number.NEGATIVE_INFINITY;
            const bNum = Number.isFinite(bv) ? bv : Number.NEGATIVE_INFINITY;
            return factor * (aNum - bNum);
        });
        const moveNode = typeof tbody.moveBefore === 'function'
            ? (row) => tbody.moveBefore(row, null)
            : (row) => tbody.appendChild(row);
        ordered.forEach(moveNode);
        return true;
    }

    function buildPositionViewModel(pos, profitAlertThresholdPct) {
        const safeSymbol = escapeHtml(pos.symbol || '--');
        const safeSide = escapeHtml(pos.side || '--');
        const safeEntryTime = escapeHtml(pos.entry_time || '--');
        const safeHoldingTime = escapeHtml(pos.holding_time || '--');
        const sideClass = pos.side === 'LONG'
            ? 'badge-pos'
            : 'badge-neg';
        const pnlVal = toFiniteNumber(pos.unrealized_pnl);
        const pnlClass = pnlVal === null
            ? 'text-muted'
            : (pnlVal >= 0 ? 'text-pos' : 'text-neg');
        const pnlPctVal = toFiniteNumber(pos.unrealized_pnl_pct);
        const pnlPctClass = pnlPctVal === null
            ? 'text-muted'
            : (pnlPctVal >= 0 ? 'text-pos' : 'text-neg');
        const isProfitAlertHit = pnlPctVal !== null && pnlPctVal >= profitAlertThresholdPct;
        const isProfitAlerted = pos.profit_alerted === true;
        const profitAlertBadge = isProfitAlertHit
            ? `<span class="badge-warn">≥${profitAlertThresholdPct.toFixed(0)}%</span>`
            : '';
        const notifiedBadge = isProfitAlerted
            ? '<span class="badge-pos">已提醒</span>'
            : '';
        const isStale = (pos.holding_minutes || 0) > 2880;
        const isLongTerm = pos.is_long_term === true;
        const incompleteBadge = pos.is_incomplete
            ? '<span class="badge-warn">明细不完整</span>'
            : '';
        const priceBadge = pos.price_stale
            ? `<span class="badge-warn" title="${escapeHtml(pos.price_as_of || '行情时间未知')}">${pos.mark_price == null ? '行情缺失' : '行情过期'}</span>`
            : '';
        const rowStateClass = isLongTerm ? 'row-long-term' : '';
        const holdingStyle = isStale && !isLongTerm ? 'text-warn-tone font-bold font-mono' : 'text-xs font-mono text-ink';
        const holdingIcon = isLongTerm
            ? '<i data-lucide="timer" aria-hidden="true" class="w-3 h-3 inline mr-1 text-cyan-tone"></i>'
            : (isStale ? '<i data-lucide="alert-triangle" aria-hidden="true" class="w-3 h-3 inline mr-1 text-warn-tone"></i>' : '');
        const safeOrderId = Number(pos.order_id) || 0;

        return {
            pos,
            safeSymbol,
            safeSide,
            safeEntryTime,
            safeHoldingTime,
            sideClass,
            pnlClass,
            pnlPctClass,
            profitAlertBadge,
            notifiedBadge,
            isLongTerm,
            incompleteBadge,
            priceBadge,
            rowStateClass,
            holdingStyle,
            holdingIcon,
            safeOrderId,
        };
    }

    function renderOpenPositionsError(errorMessage) {
        const tbody = document.getElementById('open-positions-body');
        const mobileContainer = document.getElementById('open-positions-mobile');
        const mobileToggleWrap = document.getElementById('open-positions-mobile-toggle-wrap');
        const emptyEl = document.getElementById('open-positions-empty');
        const safeMsg = escapeHtml(errorMessage || '请求失败');

        if (emptyEl) emptyEl.classList.add('hidden');
        if (mobileToggleWrap) mobileToggleWrap.classList.add('hidden');

        if (tbody) {
            tbody.replaceChildren(htmlToFragment(`
                <tr>
                    <td colspan="10" class="px-6 py-6">
                        <div class="inline-error-box flex flex-wrap items-center justify-between gap-3 p-4 rounded-lg">
                            <span class="text-xs font-mono">实时持仓加载失败：${safeMsg}</span>
                            <button type="button" data-action="retry-open-positions" class="btn-retry px-3 py-1.5 rounded text-xs font-bold">重试</button>
                        </div>
                    </td>
                </tr>
            `));
        }
        if (mobileContainer) {
            mobileContainer.replaceChildren(htmlToFragment(`
                <div class="inline-error-box flex flex-wrap items-center justify-between gap-3 p-4 rounded-lg">
                    <span class="text-xs font-mono">实时持仓加载失败：${safeMsg}</span>
                    <button type="button" data-action="retry-open-positions" class="btn-retry px-3 py-1.5 rounded text-xs font-bold">重试</button>
                </div>
            `));
        }
    }

    function renderOpenPositions(openData) {
        openPositionsErrorMessage = null;
        const tbody = document.getElementById('open-positions-body');
        const mobileContainer = document.getElementById('open-positions-mobile');
        const mobileToggleWrap = document.getElementById('open-positions-mobile-toggle-wrap');
        const mobileToggleBtn = document.getElementById('open-positions-mobile-toggle');
        const emptyEl = document.getElementById('open-positions-empty');
        const isMobile = !isDesktopViewport();
        const summary = openData && openData.summary ? openData.summary : {};
        const positions = openData && openData.positions ? openData.positions : [];
        const profitAlertThresholdPct = toFiniteNumber(summary.profit_alert_threshold_pct) || 20;
        const priceStatus = document.getElementById('open-price-status');
        if (priceStatus) {
            priceStatus.textContent = openData?.stale ? '· 行情过期或缺失' : '';
            priceStatus.title = openData?.price_as_of ? `最早行情时间：${openData.price_as_of}` : '';
        }

        const filterCounts = updateFilterCountsAndButtons(positions);
        syncSortControls();

        if (!positions.length) {
            if (tbody) tbody.replaceChildren();
            if (mobileContainer) mobileContainer.replaceChildren();
            if (emptyEl) emptyEl.classList.remove('hidden');
            if (mobileToggleWrap) mobileToggleWrap.classList.add('hidden');
        } else if (emptyEl) {
            emptyEl.classList.add('hidden');
        }

        const filteredPositions = filterPositions(positions);
        const sortedPositions = sortPositionsList(filteredPositions);
        const hasMoreOnMobile = sortedPositions.length > OPEN_POSITIONS_MOBILE_COLLAPSE_LIMIT;

        if (positions.length > 0 && sortedPositions.length === 0) {
            if (mobileToggleWrap) mobileToggleWrap.classList.add('hidden');
            if (!isMobile && tbody) {
                if (mobileContainer) mobileContainer.replaceChildren();
                tbody.replaceChildren(htmlToFragment(`
                    <tr>
                        <td colspan="10" class="px-6 py-8 text-center text-xs text-muted">
                            <span>当前筛选条件下无匹配持仓</span>
                            <button type="button" data-action="reset-pos-filter" class="ml-3 btn-secondary px-2.5 py-1 text-xs">显示全部 (${positions.length})</button>
                        </td>
                    </tr>
                `));
            } else if (isMobile && mobileContainer) {
                if (tbody) tbody.replaceChildren();
                mobileContainer.replaceChildren(htmlToFragment(`
                    <div class="surface-inset p-5 text-center text-xs text-muted space-y-2.5">
                        <div>当前筛选条件下无匹配持仓</div>
                        <button type="button" data-action="reset-pos-filter" class="btn-secondary px-3 py-1.5 text-xs">显示全部 (${positions.length})</button>
                    </div>
                `));
            }
        } else if (sortedPositions.length > 0) {
            if (!isMobile) {
                if (mobileContainer) mobileContainer.replaceChildren();
                if (tbody) {
                    const desktopRows = sortedPositions.map((rawPos) => {
                        const m = buildPositionViewModel(rawPos, profitAlertThresholdPct);
                        const pos = m.pos;
                        const uid = `${m.safeSymbol}-${m.safeOrderId}-${m.safeSide}`;
                        return `
                            <tr class="table-row table-row-hover transition-colors border-b border-rule ${m.rowStateClass}"
                                data-pos-uid="${uid}"
                                data-sort-entry-time="${getSortMetric(pos, 'entry_time')}"
                                data-sort-holding-minutes="${getSortMetric(pos, 'holding_minutes')}"
                                data-sort-notional="${getSortMetric(pos, 'notional')}"
                                data-sort-unrealized-pnl="${getSortMetric(pos, 'unrealized_pnl')}"
                                data-sort-unrealized-pnl-pct="${getSortMetric(pos, 'unrealized_pnl_pct')}">
                                <td class="px-4 py-3.5 font-bold font-mono text-cyan-tone whitespace-nowrap">
                                    ${m.safeSymbol}
                                    ${m.incompleteBadge}
                                    ${m.priceBadge}
                                    ${m.isLongTerm ? '<span class="badge-cyan ml-1">LT</span>' : ''}
                                    ${m.notifiedBadge}
                                </td>
                                <td class="px-4 py-3.5 whitespace-nowrap">
                                    <span class="${m.sideClass}">${m.safeSide}</span>
                                </td>
                                <td class="px-4 py-3.5 text-xs font-mono text-ink whitespace-nowrap">${m.safeEntryTime}</td>
                                <td class="px-4 py-3.5 whitespace-nowrap ${m.holdingStyle}">
                                    ${m.holdingIcon}${m.safeHoldingTime}
                                </td>
                                <td class="px-4 py-3.5 text-right font-mono text-ink whitespace-nowrap">${formatNumber(pos.entry_price, 3)}</td>
                                <td class="px-4 py-3.5 text-right font-mono text-ink whitespace-nowrap">${formatNumber(pos.mark_price, 3)}</td>
                                <td class="px-4 py-3.5 text-right font-mono text-ink whitespace-nowrap">${formatUsd(pos.notional, 0)}</td>
                                <td class="px-4 py-3.5 text-right font-mono font-bold whitespace-nowrap ${m.pnlClass}">${formatSignedMoney(pos.unrealized_pnl, 0, formatUsd)}</td>
                                <td class="px-4 py-3.5 text-right font-mono whitespace-nowrap ${m.pnlPctClass}">
                                    <span>${sharedFormatPct(pos.unrealized_pnl_pct, 2)}</span>
                                    ${m.profitAlertBadge}
                                </td>
                                <td class="px-4 py-3.5 text-center">
                                    <label class="touch-check-label">
                                        <input type="checkbox"
                                               data-action="toggle-long-term"
                                               data-symbol="${m.safeSymbol}"
                                               data-order-id="${m.safeOrderId}"
                                               aria-label="标记${m.safeSymbol}为长期持仓"
                                               ${m.isLongTerm ? 'checked' : ''}
                                               class="w-4 h-4 cursor-pointer">
                                    </label>
                                </td>
                            </tr>
                        `;
                    });
                    tbody.replaceChildren(htmlToFragment(desktopRows.join('')));
                    createIconsIn(tbody);
                }
                if (mobileToggleWrap) mobileToggleWrap.classList.add('hidden');
            } else {
                if (tbody) tbody.replaceChildren();
                if (mobileContainer) {
                    const mobileVisiblePositions = !openPositionsMobileExpanded
                        ? sortedPositions.slice(0, OPEN_POSITIONS_MOBILE_COLLAPSE_LIMIT)
                        : sortedPositions;
                    const mobileCards = mobileVisiblePositions.map((rawPos) => {
                        const m = buildPositionViewModel(rawPos, profitAlertThresholdPct);
                        const pos = m.pos;
                        return `
                            <div class="mobile-row ${m.rowStateClass}">
                                <div class="flex justify-between items-start mb-3">
                                    <div>
                                        <div class="font-bold font-mono text-ink flex items-center gap-2 flex-wrap">
                                            ${m.safeSymbol}
                                            ${m.incompleteBadge}
                                            ${m.priceBadge}
                                            ${m.isLongTerm ? '<span class="badge-cyan">LT</span>' : ''}
                                            ${m.notifiedBadge}
                                        </div>
                                        <div class="text-xs font-mono text-muted mt-1">${m.safeEntryTime}</div>
                                    </div>
                                    <div class="flex flex-col items-end gap-1">
                                        <span class="${m.sideClass}">${m.safeSide}</span>
                                        <div class="flex items-center gap-1">
                                            <span class="${m.pnlPctClass} text-xs font-bold font-mono">${sharedFormatPct(pos.unrealized_pnl_pct, 2)}</span>
                                            ${m.profitAlertBadge}
                                        </div>
                                    </div>
                                </div>

                                <div class="space-y-2 text-xs">
                                    <div class="flex justify-between">
                                        <span class="text-muted">未实现盈亏 (uPnL)</span>
                                        <span class="${m.pnlClass} font-mono font-bold">${formatSignedMoney(pos.unrealized_pnl, 0, formatUsd)}</span>
                                    </div>
                                    <div class="flex justify-between">
                                        <span class="text-muted">名义敞口</span>
                                        <span class="text-ink font-mono">${formatUsd(pos.notional, 0)}</span>
                                    </div>
                                    <div class="flex justify-between">
                                        <span class="text-muted">开仓 → 标记价</span>
                                        <span class="text-muted font-mono">${formatNumber(pos.entry_price, 3)} → ${formatNumber(pos.mark_price, 3)}</span>
                                    </div>
                                    <div class="flex justify-between items-center">
                                        <span class="text-muted">持仓时长</span>
                                        <span class="${m.holdingStyle} font-mono">${m.holdingIcon}${m.safeHoldingTime}</span>
                                    </div>
                                    <div class="flex justify-between items-center pt-2 border-t border-rule">
                                        <span class="text-muted">长期持仓</span>
                                        <label class="touch-check-label">
                                            <input type="checkbox"
                                                   data-action="toggle-long-term"
                                                   data-symbol="${m.safeSymbol}"
                                                   data-order-id="${m.safeOrderId}"
                                                   aria-label="标记${m.safeSymbol}为长期持仓"
                                                   ${m.isLongTerm ? 'checked' : ''}
                                                   class="w-4 h-4 cursor-pointer">
                                        </label>
                                    </div>
                                </div>
                            </div>
                        `;
                    });
                    mobileContainer.replaceChildren(htmlToFragment(mobileCards.join('')));
                    createIconsIn(mobileContainer);
                }
                if (mobileToggleWrap && mobileToggleBtn) {
                    if (hasMoreOnMobile) {
                        mobileToggleWrap.classList.remove('hidden');
                        mobileToggleBtn.textContent = openPositionsMobileExpanded
                            ? '收起'
                            : `展开全部 (${sortedPositions.length})`;
                    } else {
                        mobileToggleWrap.classList.add('hidden');
                    }
                }
            }
        }

        const totalNotional = summary.total_notional;
        const totalUpnl = summary.total_unrealized_pnl;
        const netExposure = summary.net_exposure;

        updateLeverage(openData);

        const totalNotionalEl = document.getElementById('open-total-notional');
        const longNotionalEl = document.getElementById('open-long-notional');
        const shortNotionalEl = document.getElementById('open-short-notional');
        const totalUpnlEl = document.getElementById('open-total-upnl');
        const netExposureEl = document.getElementById('open-net-exposure');
        const totalCountEl = document.getElementById('open-total-count');
        const symbolCountEl = document.getElementById('open-symbol-count');
        const longCountEl = document.getElementById('open-long-count');
        const shortCountEl = document.getElementById('open-short-count');
        const avgHoldEl = document.getElementById('open-avg-hold');
        const top1El = document.getElementById('open-conc-top1');
        const top3El = document.getElementById('open-conc-top3');
        const hhiEl = document.getElementById('open-conc-hhi');
        const listEl = document.getElementById('open-concentration-list');

        if (totalNotionalEl) totalNotionalEl.textContent = formatUsd(totalNotional, 0);
        if (longNotionalEl) longNotionalEl.textContent = formatUsd(summary.long_notional, 0);
        if (shortNotionalEl) shortNotionalEl.textContent = formatUsd(summary.short_notional, 0);
        if (totalUpnlEl) {
            totalUpnlEl.textContent = formatSignedMoney(totalUpnl, 0, formatUsd);
            const totalUpnlNum = toFiniteNumber(totalUpnl);
            totalUpnlEl.className = `text-l3 font-bold font-mono tabular-nums ${
                totalUpnlNum === null
                    ? 'text-muted'
                    : (totalUpnlNum >= 0 ? 'text-pos' : 'text-neg')
            }`;
        }
        if (netExposureEl) netExposureEl.textContent = formatSignedMoney(netExposure, 0, formatUsd);

        const uniqueSymbolCount = new Set(positions.map((p) => p.symbol)).size;
        if (totalCountEl) totalCountEl.textContent = String(positions.length);

        const symbolCountLabelEl = document.getElementById('open-symbol-count-label');
        if (symbolCountEl) {
            symbolCountEl.textContent = String(uniqueSymbolCount);
            if (uniqueSymbolCount > 5) {
                symbolCountEl.className = 'text-warn-tone font-mono font-bold pulse-text';
                if (symbolCountLabelEl) symbolCountLabelEl.textContent = '币种(!)';
            } else {
                symbolCountEl.className = 'text-ink font-mono font-bold';
                if (symbolCountLabelEl) symbolCountLabelEl.textContent = '币种';
            }
        }

        if (longCountEl) longCountEl.textContent = String(summary.long_count || 0);
        if (shortCountEl) shortCountEl.textContent = String(summary.short_count || 0);
        if (avgHoldEl) avgHoldEl.textContent = summary.avg_holding_time || '--';
        if (top1El) top1El.textContent = sharedFormatPct(summary.concentration_top1 == null ? null : summary.concentration_top1 * 100, 1);
        if (top3El) top3El.textContent = sharedFormatPct(summary.concentration_top3 == null ? null : summary.concentration_top3 * 100, 1);
        if (hhiEl) hhiEl.textContent = formatNumber(summary.concentration_hhi, 3);

        if (listEl) {
            if (!positions.length) {
                listEl.innerHTML = '<div class="text-xs text-muted">暂无仓位</div>';
            } else if (totalNotional == null) {
                listEl.innerHTML = '<div class="text-xs text-muted">行情不完整</div>';
            } else {
                const symbolTotals = {};
                positions.forEach((pos) => {
                    const symbol = pos.symbol || '--';
                    symbolTotals[symbol] = (symbolTotals[symbol] || 0) + (pos.notional || 0);
                });
                const topSymbols = Object.entries(symbolTotals)
                    .sort((a, b) => b[1] - a[1])
                    .slice(0, 5);

                listEl.innerHTML = topSymbols.map(([symbol, value]) => {
                    const safeSymbol = escapeHtml(symbol);
                    const share = totalNotional > 0 ? (value / totalNotional) : 0;
                    const pct = (share * 100).toFixed(1);
                    return `
                        <div class="space-y-1">
                            <div class="flex items-center justify-between text-xs">
                                <span class="text-ink font-mono font-bold">${safeSymbol}</span>
                                <span class="text-muted font-mono">${pct}%</span>
                            </div>
                            <div class="h-1.5 progress-track rounded-full overflow-hidden">
                                <div class="h-full bg-amber-400" style="width: ${pct}%"></div>
                            </div>
                        </div>
                    `;
                }).join('');
            }
        }

        const staleEl = document.getElementById('proto-stale');
        const lossEl = document.getElementById('proto-loss');
        const capEl = document.getElementById('proto-cap');
        const dailyLossCountEl = document.getElementById('daily-recent-loss-count');
        const dailyStopLossTotalEl = document.getElementById('daily-stop-loss-total');
        const dailyStopLossPctEl = document.getElementById('daily-stop-loss-pct');
        const dailyStopLossSnapshotTimeEl = document.getElementById('daily-stop-loss-snapshot-time');
        const dailyStopLossNoteEl = document.getElementById('daily-stop-loss-note');
        const dailyReviewNoteEl = document.getElementById('daily-review-note');

        const recentLossCount = toFiniteNumber(summary.recent_loss_count) ?? 0;
        const stopLossTotal = toFiniteNumber(summary.recent_loss_total_if_stop_now) ?? 0;
        const stopLossPct = toFiniteNumber(summary.recent_loss_pct_of_balance) ?? 0;
        const noonSnapshotReady = summary.recent_loss_snapshot_ready === true;
        const noonSnapshotTime = summary.recent_loss_snapshot_time || '--';
        const noonReviewReady = summary.noon_review_snapshot_ready === true;
        const noonReviewNotCutCount = toFiniteNumber(summary.noon_review_not_cut_count) ?? 0;
        const noonReviewDeltaPnl = toFiniteNumber(summary.noon_review_delta_loss_total) ?? 0;

        if (dailyLossCountEl) {
            dailyLossCountEl.textContent = String(recentLossCount);
            dailyLossCountEl.className = `text-xs font-mono ${
                !noonSnapshotReady ? 'text-muted' : (recentLossCount > 0 ? 'text-neg font-bold' : 'text-pos')
            }`;
        }

        if (dailyStopLossTotalEl) {
            dailyStopLossTotalEl.textContent = `${stopLossTotal.toFixed(2)} U`;
            dailyStopLossTotalEl.className = `text-xs font-mono ${
                !noonSnapshotReady ? 'text-muted' : (stopLossTotal > 0 ? 'text-neg font-bold' : 'text-pos')
            }`;
        }

        if (dailyStopLossPctEl) {
            dailyStopLossPctEl.textContent = `${stopLossPct.toFixed(2)}%`;
            dailyStopLossPctEl.className = `text-xs font-mono ${
                !noonSnapshotReady ? 'text-muted' : (stopLossPct > 0 ? 'text-neg font-bold' : 'text-pos')
            }`;
        }

        if (dailyStopLossSnapshotTimeEl) {
            dailyStopLossSnapshotTimeEl.textContent = noonSnapshotReady
                ? noonSnapshotTime
                : `等待 ${noonLossCheckTimeLabel} 快照`;
            dailyStopLossSnapshotTimeEl.className = `text-xs font-mono ${noonSnapshotReady ? 'text-ink' : 'text-muted'}`;
        }

        if (dailyStopLossNoteEl) {
            if (!noonSnapshotReady) {
                dailyStopLossNoteEl.textContent = `今日午间快照未生成（${noonLossCheckTimeLabel} 自动记录）`;
                dailyStopLossNoteEl.className = 'text-xs text-muted mt-1';
            } else if (recentLossCount > 0) {
                dailyStopLossNoteEl.textContent = `建议全部止损，预计总亏损 ${stopLossTotal.toFixed(2)} U（占余额 ${stopLossPct.toFixed(2)}%）`;
                dailyStopLossNoteEl.className = 'text-xs text-neg mt-1';
            } else {
                dailyStopLossNoteEl.textContent = '午间快照正常：无浮亏仓位触发';
                dailyStopLossNoteEl.className = 'text-xs text-pos mt-1';
            }
        }

        if (dailyReviewNoteEl) {
            if (!noonReviewReady) {
                dailyReviewNoteEl.textContent = `夜间复盘未生成（${noonReviewTimeLabel} 自动记录），请看左侧对比表。`;
                dailyReviewNoteEl.className = 'text-xs text-muted mt-1';
            } else if (!noonSnapshotReady) {
                dailyReviewNoteEl.textContent = '今日无午间快照，左侧对比表仅供历史参考。';
                dailyReviewNoteEl.className = 'text-xs text-muted mt-1';
            } else if (noonReviewNotCutCount <= 0) {
                dailyReviewNoteEl.textContent = '今日复盘：午间风险币已处理或离场，详见左侧对比表。';
                dailyReviewNoteEl.className = 'text-xs text-pos mt-1';
            } else if (noonReviewDeltaPnl > 0) {
                dailyReviewNoteEl.textContent = `今日复盘：不砍更差，PnL 低了 ${noonReviewDeltaPnl.toFixed(2)} U（看左侧明细）。`;
                dailyReviewNoteEl.className = 'text-xs text-pos mt-1';
            } else if (noonReviewDeltaPnl < 0) {
                dailyReviewNoteEl.textContent = `今日复盘：不砍更好，PnL 高出 ${Math.abs(noonReviewDeltaPnl).toFixed(2)} U（看左侧明细）。`;
                dailyReviewNoteEl.className = 'text-xs text-neg mt-1';
            } else {
                dailyReviewNoteEl.textContent = '今日复盘：两种处理结果接近，详见左侧对比表。';
                dailyReviewNoteEl.className = 'text-xs text-ink mt-1';
            }
        }

        const hasStale = positions.some((p) => !p.is_long_term && (p.holding_minutes || 0) > 2880);
        if (staleEl) {
            if (hasStale) {
                staleEl.textContent = 'WARNING';
                staleEl.className = 'badge-neg animate-pulse';
            } else {
                staleEl.textContent = 'PASS';
                staleEl.className = 'badge-pos';
            }
        }

        if (lossEl) {
            if (!noonSnapshotReady) {
                lossEl.textContent = `WAIT ${noonLossCheckTimeLabel}`;
                lossEl.className = 'badge-neutral';
            } else if (recentLossCount > 0) {
                lossEl.textContent = `${recentLossCount} FAILED`;
                lossEl.className = 'badge-neg animate-pulse';
            } else {
                lossEl.textContent = 'PASS';
                lossEl.className = 'badge-pos';
            }
        }

        if (capEl) {
            if (uniqueSymbolCount > 5) {
                capEl.textContent = `RISK: ${uniqueSymbolCount}`;
                capEl.className = 'badge-warn animate-pulse';
            } else {
                capEl.textContent = 'PASS';
                capEl.className = 'badge-pos';
            }
        }

        if (typeof onRiskSummaryUpdate === 'function') {
            onRiskSummaryUpdate({
                totalUpnl: toFiniteNumber(totalUpnl),
                losingCount: filterCounts.losing,
                staleCount: filterCounts.stale,
                uniqueSymbolCount,
                noonSnapshotReady,
                recentLossCount,
            });
        }
    }

    async function fetchOpenPositions({ forceFull = false } = {}) {
        const requestSeq = ++openPositionsRequestSeq;
        if (openPositionsAbortController) {
            openPositionsAbortController.abort();
        }
        openPositionsAbortController = typeof AbortController === 'function' ? new AbortController() : null;

        try {
            const params = new URLSearchParams();
            if (!forceFull && latestOpenPositionsVersion !== null) {
                params.set('since_version', String(latestOpenPositionsVersion));
            }
            const suffix = params.toString() ? `?${params.toString()}` : '';
            const fetchOptions = openPositionsAbortController ? { signal: openPositionsAbortController.signal } : {};
            const data = await fetchJson(`/api/open-positions${suffix}`, fetchOptions);
            if (requestSeq !== openPositionsRequestSeq) return false;

            if (typeof data.version === 'number') {
                latestOpenPositionsVersion = data.version;
            }
            if (data.incremental === true && data.changed === false) {
                return true;
            }
            if (data.incremental === true && data.changed === true) {
                latestOpenPositionsData = {
                    as_of: data.as_of,
                    price_as_of: data.price_as_of,
                    stale: data.stale,
                    positions: data.positions || [],
                    summary: data.summary || {},
                };
                renderOpenPositions(latestOpenPositionsData);
                return true;
            }
            latestOpenPositionsData = data;
            renderOpenPositions(data);
            return true;
        } catch (error) {
            if (error && error.name === 'AbortError') return false;
            console.error('Open positions fetch error:', error);
            logToTerminal(`持仓获取失败: ${error.message}`, 'warn');
            if (!latestOpenPositionsData) {
                openPositionsErrorMessage = error.message || '请求失败';
                renderOpenPositionsError(openPositionsErrorMessage);
            }
            return false;
        }
    }

    async function toggleLongTerm(symbol, orderId, isLongTerm, checkboxEl = null) {
        const targetValue = Boolean(isLongTerm);
        if (checkboxEl) checkboxEl.disabled = true;
        try {
            await adminFetchJson(adminFetch, '/api/positions/set-long-term', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    symbol,
                    order_id: Number(orderId) || 0,
                    is_long_term: targetValue,
                }),
            });
            const status = targetValue ? '长期' : '普通';
            logToTerminal(`${symbol} 已标记为${status}持仓`);
            window.showToast(`${symbol} 已标记为${status}持仓`, 'success');
            await fetchOpenPositions({ forceFull: true });
        } catch (error) {
            if (checkboxEl) {
                checkboxEl.checked = !targetValue;
            }
            if (latestOpenPositionsData) {
                renderOpenPositions(latestOpenPositionsData);
            } else {
                await fetchOpenPositions({ forceFull: true });
            }
            logToTerminal(`设置失败: ${error.message}`, 'error');
            window.showToast(`设置失败: ${error.message}`, 'error');
        } finally {
            if (checkboxEl && checkboxEl.isConnected) {
                checkboxEl.disabled = false;
            }
        }
    }

    function setFilter(mode, options = {}) {
        const nextMode = ['all', 'losing', 'stale', 'exclude_lt'].includes(mode) ? mode : 'all';
        activeFilter = nextMode;
        openPositionsMobileExpanded = false;
        if (latestOpenPositionsData) {
            renderOpenPositions(latestOpenPositionsData);
        } else {
            updateFilterCountsAndButtons([]);
        }
        if (options.scrollIntoView) {
            const section = document.getElementById('open-positions-section');
            if (section && typeof section.scrollIntoView === 'function') {
                const prefersReducedMotion = typeof window !== 'undefined'
                    && typeof window.matchMedia === 'function'
                    && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
                section.scrollIntoView({
                    behavior: prefersReducedMotion ? 'auto' : 'smooth',
                    block: 'start',
                });
            }
        }
    }

    function applySort(nextKey, nextDir, labelText = null) {
        sortKey = nextKey;
        sortDirection = nextDir === 'ascending' ? 'ascending' : 'descending';
        syncSortControls();
        const visibleCount = latestOpenPositionsData
            ? filterPositions(latestOpenPositionsData.positions || []).length
            : 0;
        if (isDesktopViewport() && reorderDesktopRowsInPlace()) {
            announceSort(labelText || nextKey, visibleCount);
            return;
        }
        if (latestOpenPositionsData) {
            renderOpenPositions(latestOpenPositionsData);
        }
        announceSort(labelText || nextKey, visibleCount);
    }

    function sortByHeaderButton(button) {
        if (!button) return;
        const th = button.closest('th');
        const nextKey = th?.dataset?.sortKey;
        if (!nextKey) return;
        const currentDir = th.getAttribute('aria-sort');
        const nextDir = currentDir === 'ascending' ? 'descending' : 'ascending';
        const label = (button.textContent || nextKey).trim();
        applySort(nextKey, nextDir, label);
    }

    function bindEvents() {
        const openPositionsMobileToggleBtn = document.getElementById('open-positions-mobile-toggle');
        if (openPositionsMobileToggleBtn) {
            openPositionsMobileToggleBtn.addEventListener('click', () => {
                openPositionsMobileExpanded = !openPositionsMobileExpanded;
                renderOpenPositions(latestOpenPositionsData || { positions: [], summary: {} });
            });
        }

        document.getElementById('positions-filter-bar')?.addEventListener('click', (event) => {
            const btn = event.target.closest('button[data-pos-filter]');
            if (!btn) return;
            setFilter(btn.dataset.posFilter);
        });

        const tableEl = document.getElementById('open-positions-table');
        if (tableEl) {
            tableEl.addEventListener('command', (event) => {
                if (event.command === '--sort') {
                    sortByHeaderButton(event.source);
                }
            });
            const supportsInvoker = typeof HTMLButtonElement !== 'undefined'
                && 'commandForElement' in HTMLButtonElement.prototype;
            if (!supportsInvoker && tableEl.tHead) {
                tableEl.tHead.querySelectorAll('button[command="--sort"]').forEach((btn) => {
                    btn.addEventListener('click', () => sortByHeaderButton(btn));
                });
            }
        }

        document.getElementById('open-positions-mobile-sort')?.addEventListener('change', (event) => {
            const raw = String(event.target.value || '');
            const [key, dir] = raw.split(':');
            if (!key) return;
            const selectedOption = event.target.options?.[event.target.selectedIndex];
            applySort(key, dir || 'descending', selectedOption?.textContent?.trim() || key);
        });

        const handleLongTermChange = (event) => {
            const target = event.target;
            if (!target || target.dataset.action !== 'toggle-long-term') return;
            const symbol = target.dataset.symbol;
            const orderId = Number(target.dataset.orderId) || 0;
            toggleLongTerm(symbol, orderId, target.checked, target);
        };

        const handleBodyClick = async (event) => {
            const resetBtn = event.target.closest('button[data-action="reset-pos-filter"]');
            if (resetBtn) {
                setFilter('all');
                return;
            }
            const btn = event.target.closest('button[data-action="retry-open-positions"]');
            if (!btn || btn.disabled) return;
            btn.disabled = true;
            btn.textContent = '重试中...';
            try {
                await fetchOpenPositions({ forceFull: true });
            } finally {
                if (btn.isConnected) {
                    btn.disabled = false;
                    btn.textContent = '重试';
                }
            }
        };

        document.getElementById('open-positions-body')?.addEventListener('change', handleLongTermChange);
        document.getElementById('open-positions-mobile')?.addEventListener('change', handleLongTermChange);
        document.getElementById('open-positions-body')?.addEventListener('click', handleBodyClick);
        document.getElementById('open-positions-mobile')?.addEventListener('click', handleBodyClick);
    }

    return {
        fetchOpenPositions,
        renderOpenPositions,
        rerender: () => {
            if (latestOpenPositionsData) {
                renderOpenPositions(latestOpenPositionsData);
            } else if (openPositionsErrorMessage) {
                renderOpenPositionsError(openPositionsErrorMessage);
            }
        },
        setFilter,
        applySort,
        getFilterState: () => ({ activeFilter, sortKey, sortDirection }),
        toggleLongTerm,
        getLatestData: () => latestOpenPositionsData,
        bindEvents,
    };
}

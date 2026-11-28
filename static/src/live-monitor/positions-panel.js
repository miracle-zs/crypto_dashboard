import { formatNumber, formatSignedMoney } from './metrics-engine.js';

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
    noonLossCheckTimeLabel,
    noonReviewTimeLabel,
}) {
    let openPositionsRequestSeq = 0;
    let openPositionsAbortController = null;
    let latestOpenPositionsData = null;
    let latestOpenPositionsVersion = null;
    let openPositionsMobileExpanded = false;
    let openPositionsErrorMessage = null;

    function toFiniteNumber(val, fallback = 0) {
        if (val === null || val === undefined || val === '') return fallback;
        const num = Number(val);
        return Number.isFinite(num) ? num : fallback;
    }

    function extractErrorDetail(payload, status) {
        let detail = '';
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
        if (status === 401 && !detail) {
            return '管理员认证已取消或无效';
        }
        return detail || `HTTP ${status}`;
    }

    function buildPositionViewModel(pos, profitAlertThresholdPct) {
        const safeSymbol = escapeHtml(pos.symbol || '--');
        const safeSide = escapeHtml(pos.side || '--');
        const safeEntryTime = escapeHtml(pos.entry_time || '--');
        const safeHoldingTime = escapeHtml(pos.holding_time || '--');
        const sideClass = pos.side === 'LONG'
            ? 'text-emerald-400 border-emerald-500/30'
            : 'text-rose-400 border-rose-500/30';
        const rawPnl = pos.unrealized_pnl;
        const hasPnl = rawPnl !== null && rawPnl !== undefined && rawPnl !== '' && Number.isFinite(Number(rawPnl));
        const pnlVal = hasPnl ? Number(rawPnl) : null;
        const pnlClass = !hasPnl
            ? 'text-gray-400'
            : (pnlVal >= 0 ? 'text-emerald-400' : 'text-rose-400');
        const rawPnlPct = pos.unrealized_pnl_pct;
        const hasPnlPct = rawPnlPct !== null && rawPnlPct !== undefined && rawPnlPct !== '' && Number.isFinite(Number(rawPnlPct));
        const pnlPctVal = hasPnlPct ? Number(rawPnlPct) : NaN;
        const pnlPctClass = !hasPnlPct
            ? 'text-gray-400'
            : (pnlPctVal >= 0 ? 'text-emerald-400' : 'text-rose-400');
        const isProfitAlertHit = Number.isFinite(pnlPctVal) && pnlPctVal >= profitAlertThresholdPct;
        const isProfitAlerted = pos.profit_alerted === true;
        const profitAlertBadge = isProfitAlertHit
            ? `<span class="text-[11px] bg-amber-900/30 text-amber-300 px-1 rounded">≥${profitAlertThresholdPct.toFixed(0)}%</span>`
            : '';
        const notifiedBadge = isProfitAlerted
            ? '<span class="text-[11px] bg-emerald-900/30 text-emerald-300 px-1 rounded">已提醒</span>'
            : '';
        const isStale = (pos.holding_minutes || 0) > 2880;
        const isLongTerm = pos.is_long_term === true;
        const incompleteBadge = pos.is_incomplete
            ? '<span class="text-[11px] bg-amber-900/30 text-amber-300 px-1 rounded">明细不完整</span>'
            : '';
        const priceBadge = pos.price_stale
            ? `<span class="text-[11px] bg-amber-900/30 text-amber-300 px-1 rounded" title="${escapeHtml(pos.price_as_of || '行情时间未知')}">${pos.mark_price == null ? '行情缺失' : '行情过期'}</span>`
            : '';
        const rowStateClass = isLongTerm ? 'row-long-term' : '';
        const holdingStyle = isStale && !isLongTerm ? 'text-orange-400 font-bold' : 'text-xs font-mono';
        const holdingIcon = isLongTerm
            ? '<i data-lucide="timer" aria-hidden="true" class="w-3 h-3 inline mr-1 text-cyan-400"></i>'
            : (isStale ? '<i data-lucide="alert-triangle" aria-hidden="true" class="w-3 h-3 inline mr-1 text-orange-400"></i>' : '');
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
        const profitAlertThresholdPct = toFiniteNumber(summary.profit_alert_threshold_pct, 20) || 20;
        const priceStatus = document.getElementById('open-price-status');
        if (priceStatus) {
            priceStatus.textContent = openData?.stale ? '· 行情过期或缺失' : '';
            priceStatus.title = openData?.price_as_of ? `最早行情时间：${openData.price_as_of}` : '';
        }

        if (!positions.length) {
            if (tbody) tbody.replaceChildren();
            if (mobileContainer) mobileContainer.replaceChildren();
            if (emptyEl) emptyEl.classList.remove('hidden');
            if (mobileToggleWrap) mobileToggleWrap.classList.add('hidden');
        } else if (emptyEl) {
            emptyEl.classList.add('hidden');
        }

        const sortedPositions = [...positions].sort((a, b) => {
            const aTime = Date.parse(String(a.entry_time || '').replace(' ', 'T')) || 0;
            const bTime = Date.parse(String(b.entry_time || '').replace(' ', 'T')) || 0;
            return bTime - aTime;
        });
        const hasMoreOnMobile = sortedPositions.length > OPEN_POSITIONS_MOBILE_COLLAPSE_LIMIT;

        if (positions.length > 0) {
            if (!isMobile) {
                if (mobileContainer) mobileContainer.replaceChildren();
                if (tbody) {
                    const desktopRows = sortedPositions.map((rawPos) => {
                        const m = buildPositionViewModel(rawPos, profitAlertThresholdPct);
                        const pos = m.pos;
                        return `
                            <tr class="table-row hover:bg-white/5 transition-colors border-b border-gray-800 ${m.rowStateClass}">
                                <td class="px-6 py-4 font-bold text-cyan-400">
                                    ${m.safeSymbol}
                                    ${m.incompleteBadge}
                                    ${m.priceBadge}
                                    ${m.isLongTerm ? '<span class="text-[11px] bg-cyan-900/40 text-cyan-400 px-1 rounded ml-1">LT</span>' : ''}
                                    ${m.notifiedBadge}
                                </td>
                                <td class="px-6 py-4">
                                    <span class="${m.sideClass} text-xs border px-1 rounded">${m.safeSide}</span>
                                </td>
                                <td class="px-6 py-4 text-xs font-mono">${m.safeEntryTime}</td>
                                <td class="px-6 py-4 ${m.holdingStyle}">
                                    ${m.holdingIcon}${m.safeHoldingTime}
                                </td>
                                <td class="px-6 py-4 text-right font-mono">${formatNumber(pos.entry_price, 3)}</td>
                                <td class="px-6 py-4 text-right font-mono">${formatNumber(pos.mark_price, 3)}</td>
                                <td class="px-6 py-4 text-right font-mono">${formatUsd(pos.notional, 0)}</td>
                                <td class="px-6 py-4 text-right font-mono ${m.pnlClass}">${formatSignedMoney(pos.unrealized_pnl, 0, formatUsd)}</td>
                                <td class="px-6 py-4 text-right font-mono ${m.pnlPctClass}">
                                    <span>${sharedFormatPct(pos.unrealized_pnl_pct, 2)}</span>
                                    ${m.profitAlertBadge}
                                </td>
                                <td class="px-5 py-4 text-center">
                                    <label class="touch-check-label">
                                        <input type="checkbox"
                                               data-action="toggle-long-term"
                                               data-symbol="${m.safeSymbol}"
                                               data-order-id="${m.safeOrderId}"
                                               aria-label="标记${m.safeSymbol}为长期持仓"
                                               ${m.isLongTerm ? 'checked' : ''}
                                               class="w-4 h-4 rounded border-gray-700 bg-gray-800 text-cyan-600 focus:ring-cyan-500 cursor-pointer">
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
                                        <div class="font-bold text-cyan-400 flex items-center gap-2">
                                            ${m.safeSymbol}
                                            ${m.incompleteBadge}
                                            ${m.priceBadge}
                                            ${m.isLongTerm ? '<span class="text-[11px] bg-cyan-900/40 text-cyan-400 px-1.5 rounded">LT</span>' : ''}
                                            ${m.notifiedBadge}
                                        </div>
                                        <div class="text-[11px] text-gray-500 mt-1">${m.safeEntryTime}</div>
                                    </div>
                                    <div class="flex flex-col items-end gap-1">
                                        <span class="${m.sideClass} text-[11px] border px-1.5 py-0.5 rounded font-bold">${m.safeSide}</span>
                                        <div class="flex items-center gap-1">
                                            <span class="${m.pnlPctClass} text-xs font-bold font-mono">${sharedFormatPct(pos.unrealized_pnl_pct, 2)}</span>
                                            ${m.profitAlertBadge}
                                        </div>
                                    </div>
                                </div>

                                <div class="space-y-2 text-xs">
                                    <div class="flex justify-between">
                                        <span class="text-gray-500">Unrealized PnL</span>
                                        <span class="${m.pnlClass} font-mono font-bold">${formatSignedMoney(pos.unrealized_pnl, 0, formatUsd)}</span>
                                    </div>
                                    <div class="flex justify-between">
                                        <span class="text-gray-500">Notional</span>
                                        <span class="text-gray-300 font-mono">${formatUsd(pos.notional, 0)}</span>
                                    </div>
                                    <div class="flex justify-between">
                                        <span class="text-gray-500">Price</span>
                                        <span class="text-gray-400 font-mono">${formatNumber(pos.entry_price, 3)} → ${formatNumber(pos.mark_price, 3)}</span>
                                    </div>
                                    <div class="flex justify-between items-center">
                                        <span class="text-gray-500">Holding</span>
                                        <span class="${m.holdingStyle} font-mono">${m.holdingIcon}${m.safeHoldingTime}</span>
                                    </div>
                                    <div class="flex justify-between items-center pt-2 border-t border-gray-800/50">
                                        <span class="text-gray-500">Long-term</span>
                                        <label class="touch-check-label">
                                            <input type="checkbox"
                                                   data-action="toggle-long-term"
                                                   data-symbol="${m.safeSymbol}"
                                                   data-order-id="${m.safeOrderId}"
                                                   aria-label="标记${m.safeSymbol}为长期持仓"
                                                   ${m.isLongTerm ? 'checked' : ''}
                                                   class="w-4 h-4 rounded border-gray-700 bg-gray-800 text-cyan-600 focus:ring-cyan-500 cursor-pointer">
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
            const hasTotalUpnl = totalUpnl !== null && totalUpnl !== undefined && totalUpnl !== '' && Number.isFinite(Number(totalUpnl));
            totalUpnlEl.className = `text-l3 font-bold ${
                !hasTotalUpnl
                    ? 'text-gray-400'
                    : (Number(totalUpnl) >= 0 ? 'text-emerald-400' : 'text-rose-400')
            }`;
        }
        if (netExposureEl) netExposureEl.textContent = formatSignedMoney(netExposure, 0, formatUsd);

        const uniqueSymbolCount = new Set(positions.map((p) => p.symbol)).size;
        if (totalCountEl) totalCountEl.textContent = String(positions.length);

        if (symbolCountEl) {
            symbolCountEl.textContent = String(uniqueSymbolCount);
            if (uniqueSymbolCount > 5) {
                symbolCountEl.className = 'text-amber-400 font-bold pulse-text';
                if (symbolCountEl.parentElement && symbolCountEl.parentElement.firstChild) {
                    symbolCountEl.parentElement.firstChild.textContent = 'Symbols(!): ';
                }
            } else {
                symbolCountEl.className = 'text-gray-300';
                if (symbolCountEl.parentElement && symbolCountEl.parentElement.firstChild) {
                    symbolCountEl.parentElement.firstChild.textContent = 'Symbols: ';
                }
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
                listEl.innerHTML = '<div class="text-[11px] text-gray-500">暂无仓位</div>';
            } else if (totalNotional == null) {
                listEl.innerHTML = '<div class="text-[11px] text-gray-500">行情不完整</div>';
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
                                <span class="text-white font-mono">${safeSymbol}</span>
                                <span class="text-gray-400 font-mono">${pct}%</span>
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

        const recentLossCount = toFiniteNumber(summary.recent_loss_count, 0);
        const stopLossTotal = toFiniteNumber(summary.recent_loss_total_if_stop_now, 0);
        const stopLossPct = toFiniteNumber(summary.recent_loss_pct_of_balance, 0);
        const noonSnapshotReady = summary.recent_loss_snapshot_ready === true;
        const noonSnapshotTime = summary.recent_loss_snapshot_time || '--';
        const noonReviewReady = summary.noon_review_snapshot_ready === true;
        const noonReviewNotCutCount = toFiniteNumber(summary.noon_review_not_cut_count, 0);
        const noonReviewDeltaPnl = toFiniteNumber(summary.noon_review_delta_loss_total, 0);

        if (dailyLossCountEl) {
            dailyLossCountEl.textContent = String(recentLossCount);
            dailyLossCountEl.className = `text-[12px] font-mono ${
                !noonSnapshotReady ? 'text-gray-500' : (recentLossCount > 0 ? 'text-rose-400 font-bold' : 'text-emerald-400')
            }`;
        }

        if (dailyStopLossTotalEl) {
            dailyStopLossTotalEl.textContent = `${stopLossTotal.toFixed(2)} U`;
            dailyStopLossTotalEl.className = `text-[12px] font-mono ${
                !noonSnapshotReady ? 'text-gray-500' : (stopLossTotal > 0 ? 'text-rose-400 font-bold' : 'text-emerald-400')
            }`;
        }

        if (dailyStopLossPctEl) {
            dailyStopLossPctEl.textContent = `${stopLossPct.toFixed(2)}%`;
            dailyStopLossPctEl.className = `text-[12px] font-mono ${
                !noonSnapshotReady ? 'text-gray-500' : (stopLossPct > 0 ? 'text-rose-400 font-bold' : 'text-emerald-400')
            }`;
        }

        if (dailyStopLossSnapshotTimeEl) {
            dailyStopLossSnapshotTimeEl.textContent = noonSnapshotReady
                ? noonSnapshotTime
                : `等待 ${noonLossCheckTimeLabel} 快照`;
            dailyStopLossSnapshotTimeEl.className = `text-[11px] font-mono ${noonSnapshotReady ? 'text-gray-300' : 'text-gray-500'}`;
        }

        if (dailyStopLossNoteEl) {
            if (!noonSnapshotReady) {
                dailyStopLossNoteEl.textContent = `今日午间快照未生成（${noonLossCheckTimeLabel} 自动记录）`;
                dailyStopLossNoteEl.className = 'text-[11px] text-gray-500 mt-1';
            } else if (recentLossCount > 0) {
                dailyStopLossNoteEl.textContent = `建议全部止损，预计总亏损 ${stopLossTotal.toFixed(2)} U（占余额 ${stopLossPct.toFixed(2)}%）`;
                dailyStopLossNoteEl.className = 'text-[11px] text-rose-300 mt-1';
            } else {
                dailyStopLossNoteEl.textContent = '午间快照正常：无浮亏仓位触发';
                dailyStopLossNoteEl.className = 'text-[11px] text-emerald-300 mt-1';
            }
        }

        if (dailyReviewNoteEl) {
            if (!noonReviewReady) {
                dailyReviewNoteEl.textContent = `夜间复盘未生成（${noonReviewTimeLabel} 自动记录），请看左侧对比表。`;
                dailyReviewNoteEl.className = 'text-[11px] text-gray-500 mt-1';
            } else if (!noonSnapshotReady) {
                dailyReviewNoteEl.textContent = '今日无午间快照，左侧对比表仅供历史参考。';
                dailyReviewNoteEl.className = 'text-[11px] text-gray-400 mt-1';
            } else if (noonReviewNotCutCount <= 0) {
                dailyReviewNoteEl.textContent = '今日复盘：午间风险币已处理或离场，详见左侧对比表。';
                dailyReviewNoteEl.className = 'text-[11px] text-emerald-300 mt-1';
            } else if (noonReviewDeltaPnl > 0) {
                dailyReviewNoteEl.textContent = `今日复盘：不砍更差，PnL 低了 ${noonReviewDeltaPnl.toFixed(2)} U（看左侧明细）。`;
                dailyReviewNoteEl.className = 'text-[11px] text-emerald-300 mt-1';
            } else if (noonReviewDeltaPnl < 0) {
                dailyReviewNoteEl.textContent = `今日复盘：不砍更好，PnL 高出 ${Math.abs(noonReviewDeltaPnl).toFixed(2)} U（看左侧明细）。`;
                dailyReviewNoteEl.className = 'text-[11px] text-rose-300 mt-1';
            } else {
                dailyReviewNoteEl.textContent = '今日复盘：两种处理结果接近，详见左侧对比表。';
                dailyReviewNoteEl.className = 'text-[11px] text-gray-300 mt-1';
            }
        }

        const hasStale = positions.some((p) => !p.is_long_term && (p.holding_minutes || 0) > 2880);
        if (staleEl) {
            if (hasStale) {
                staleEl.textContent = 'WARNING';
                staleEl.className = 'px-2 py-1 rounded text-[11px] font-bold bg-rose-500/10 text-rose-400 border border-rose-500/20 animate-pulse';
            } else {
                staleEl.textContent = 'PASS';
                staleEl.className = 'px-2 py-1 rounded text-[11px] font-bold bg-emerald-500/10 text-emerald-400 border border-emerald-500/20';
            }
        }

        if (lossEl) {
            if (!noonSnapshotReady) {
                lossEl.textContent = `WAIT ${noonLossCheckTimeLabel}`;
                lossEl.className = 'px-2 py-1 rounded text-[11px] font-bold bg-gray-800 text-gray-500 border border-gray-700';
            } else if (recentLossCount > 0) {
                lossEl.textContent = `${recentLossCount} FAILED`;
                lossEl.className = 'px-2 py-1 rounded text-[11px] font-bold bg-rose-500/10 text-rose-400 border border-rose-500/20 animate-pulse';
            } else {
                lossEl.textContent = 'PASS';
                lossEl.className = 'px-2 py-1 rounded text-[11px] font-bold bg-emerald-500/10 text-emerald-400 border border-emerald-500/20';
            }
        }

        if (capEl) {
            if (uniqueSymbolCount > 5) {
                capEl.textContent = `RISK: ${uniqueSymbolCount}`;
                capEl.className = 'px-2 py-1 rounded text-[11px] font-bold bg-amber-500/10 text-amber-400 border border-amber-500/20 animate-pulse';
            } else {
                capEl.textContent = 'PASS';
                capEl.className = 'px-2 py-1 rounded text-[11px] font-bold bg-emerald-500/10 text-emerald-400 border border-emerald-500/20';
            }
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
            const response = await adminFetch('/api/positions/set-long-term', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    symbol,
                    order_id: Number(orderId) || 0,
                    is_long_term: targetValue,
                }),
            });
            if (response.ok) {
                const status = targetValue ? '长期' : '普通';
                logToTerminal(`${symbol} 已标记为${status}持仓`);
                window.showToast(`${symbol} 已标记为${status}持仓`, 'success');
                await fetchOpenPositions({ forceFull: true });
            } else {
                const payload = await response.json().catch(() => null);
                throw new Error(extractErrorDetail(payload, response.status));
            }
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

    function bindEvents() {
        const openPositionsMobileToggleBtn = document.getElementById('open-positions-mobile-toggle');
        if (openPositionsMobileToggleBtn) {
            openPositionsMobileToggleBtn.addEventListener('click', () => {
                openPositionsMobileExpanded = !openPositionsMobileExpanded;
                renderOpenPositions(latestOpenPositionsData || { positions: [], summary: {} });
            });
        }

        const handleLongTermChange = (event) => {
            const target = event.target;
            if (!target || target.dataset.action !== 'toggle-long-term') return;
            const symbol = target.dataset.symbol;
            const orderId = Number(target.dataset.orderId) || 0;
            toggleLongTerm(symbol, orderId, target.checked, target);
        };

        const handleRetryClick = async (event) => {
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
        document.getElementById('open-positions-body')?.addEventListener('click', handleRetryClick);
        document.getElementById('open-positions-mobile')?.addEventListener('click', handleRetryClick);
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
        toggleLongTerm,
        getLatestData: () => latestOpenPositionsData,
        bindEvents,
    };
}

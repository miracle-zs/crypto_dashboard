const TRADE_LOG_MOBILE_COLLAPSE_LIMIT = 6;
const TRADE_PAGE_SIZE = 10;

export function createTradesAndRanksPanel({
    escapeHtml,
    fetchJson,
    showToast,
    toFiniteNumber,
    htmlToFragment,
    isDesktopViewport,
    createInlineErrorBox,
}) {
    let latestTrades = [];
    let tradeLogMobileExpanded = false;
    let tradePageOffset = 0;
    let lastValidTradePageOffset = 0;
    let tradePageHasNext = false;
    let totalTradePages = 1;
    let unfilteredTotalTrades = 0;
    let filteredTotalTrades = null;
    let activeSymbolFilter = '';
    let activeOutcomeFilter = 'all';
    let tradePageRequestSeq = 0;
    let tradePageAbortController = null;
    let hasLoadedTrades = false;
    let tradesLoadError = null;

    function hasActiveFilters() {
        return Boolean(activeSymbolFilter) || activeOutcomeFilter !== 'all';
    }

    function setTotalTrades(totalTrades) {
        const count = Math.max(0, toFiniteNumber(totalTrades, 0));
        unfilteredTotalTrades = count;
        if (!hasActiveFilters() && filteredTotalTrades === null) {
            totalTradePages = Math.max(1, Math.ceil(count / TRADE_PAGE_SIZE));
        }
    }

    function syncFilterControls() {
        const clearBtn = document.getElementById('trade-filter-clear');
        const summaryEl = document.getElementById('trade-filter-summary');
        const outcomeGroup = document.getElementById('trade-filter-outcome');
        if (outcomeGroup) {
            outcomeGroup.querySelectorAll('button[data-trade-outcome]').forEach((btn) => {
                btn.setAttribute('aria-pressed', String(btn.dataset.tradeOutcome === activeOutcomeFilter));
            });
        }
        const active = hasActiveFilters();
        if (clearBtn) {
            clearBtn.classList.toggle('hidden', !active);
        }
        if (summaryEl) {
            if (active && filteredTotalTrades !== null) {
                summaryEl.textContent = `命中 ${filteredTotalTrades} 条`;
                summaryEl.classList.remove('hidden');
            } else {
                summaryEl.classList.add('hidden');
            }
        }
    }

    function renderTradePageOptions() {
        const selectEl = document.getElementById('trade-page-select');
        if (!selectEl) return;
        const currentPage = Math.floor(tradePageOffset / TRADE_PAGE_SIZE) + 1;
        const pages = Math.max(1, totalTradePages);
        const existing = Number(selectEl.dataset.pageCount || 0);
        if (existing !== pages) {
            const options = [];
            for (let i = 1; i <= pages; i += 1) {
                options.push(`<option value="${i}">第 ${i} 页</option>`);
            }
            selectEl.innerHTML = options.join('');
            selectEl.dataset.pageCount = String(pages);
        }
        selectEl.value = String(Math.min(currentPage, pages));
    }

    function updateTradePagination(visibleCount = latestTrades.length) {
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

    function renderTable(tradeData) {
        const tbody = document.getElementById('trade-table-body');
        const mobileContainer = document.getElementById('trade-list-mobile');
        const mobileToggleWrap = document.getElementById('trade-list-mobile-toggle-wrap');
        const mobileToggleBtn = document.getElementById('trade-list-mobile-toggle');
        const isMobile = !isDesktopViewport();

        const safeTradeData = Array.isArray(tradeData) ? tradeData : [];
        const reversedData = [...safeTradeData].reverse();

        if (reversedData.length === 0) {
            const emptyText = hasActiveFilters() ? '当前筛选条件下无匹配交易记录' : '暂无交易记录';
            if (isMobile) {
                if (tbody) tbody.replaceChildren();
                if (mobileContainer) {
                    mobileContainer.replaceChildren(htmlToFragment(`<div class="text-center text-muted py-8">${emptyText}</div>`));
                }
            } else {
                if (mobileContainer) mobileContainer.replaceChildren();
                if (tbody) {
                    tbody.replaceChildren(htmlToFragment(`<tr><td colspan="8" class="px-6 py-8 text-center text-muted">${emptyText}</td></tr>`));
                }
            }
            if (mobileToggleWrap) mobileToggleWrap.classList.add('hidden');
            return;
        }

        const hasMoreOnMobile = reversedData.length > TRADE_LOG_MOBILE_COLLAPSE_LIMIT;

        if (!isMobile) {
            if (mobileContainer) mobileContainer.replaceChildren();
            if (tbody) {
                const rows = reversedData.map((t) => {
                    const pnlNetNum = toFiniteNumber(t?.pnl_net, 0);
                    const isWin = pnlNetNum > 0;
                    const isLoss = pnlNetNum < 0;
                    const pnlToneClass = isWin ? 'text-pos' : (isLoss ? 'text-neg' : 'text-muted');
                    const outcomeBadgeClass = isWin ? 'badge-pos' : (isLoss ? 'badge-neg' : 'badge-neutral');
                    const outcomeLabel = isWin ? 'WIN' : (isLoss ? 'LOSS' : 'EVEN');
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
                        <tr class="table-row table-row-hover transition-colors border-b border-rule">
                            <td class="px-2.5 py-3 whitespace-nowrap">
                                <div class="text-ink font-bold font-mono">${safeTimeStr}</div>
                                <div class="text-xs text-muted font-mono">${safeDateStr}</div>
                            </td>
                            <td class="px-2.5 py-3 font-bold text-ink font-mono whitespace-nowrap">${safeSymbol}</td>
                            <td class="px-2.5 py-3 text-xs font-mono text-ink whitespace-nowrap">${safeHoldingTime}</td>
                            <td class="px-2.5 py-3 whitespace-nowrap">
                                <span class="${t?.side === 'LONG' ? 'badge-pos' : 'badge-neg'}">
                                    ${safeSide}
                                </span>
                            </td>
                            <td class="px-2.5 py-3 text-xs font-mono tabular-nums text-ink whitespace-nowrap">${safeEntryPrice} → ${safeExitPrice}</td>
                            <td class="px-2.5 py-3 text-right text-xs font-mono font-bold tabular-nums whitespace-nowrap ${pnlToneClass}">
                                ${isWin ? '+' : ''}${safePnlNet}
                            </td>
                            <td class="px-2.5 py-3 text-right text-xs font-mono tabular-nums whitespace-nowrap ${pnlToneClass}">
                                ${safeReturnRate}
                            </td>
                            <td class="px-2.5 py-3 text-center whitespace-nowrap">
                                <span class="${outcomeBadgeClass}">
                                    ${outcomeLabel}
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
            const cards = mobileVisibleData.map((t) => {
                const pnlNetNum = toFiniteNumber(t?.pnl_net, 0);
                const isWin = pnlNetNum > 0;
                const isLoss = pnlNetNum < 0;
                const pnlToneClass = isWin ? 'text-pos' : (isLoss ? 'text-neg' : 'text-muted');
                const outcomeLabel = isWin ? 'WIN' : (isLoss ? 'LOSS' : 'EVEN');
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
                        <div class="flex justify-between items-start mb-3 border-b border-rule pb-2">
                            <div class="flex flex-col">
                                <span class="font-bold font-mono text-ink text-base">${safeSymbol}</span>
                                <span class="text-xs font-mono text-muted">${safeDateStr} ${safeTimeStr}</span>
                            </div>
                            <div class="flex flex-col items-end gap-1">
                                <span class="${t?.side === 'LONG' ? 'badge-pos' : 'badge-neg'}">
                                    ${safeSide}
                                </span>
                                <span class="text-xs font-mono ${pnlToneClass} font-bold">
                                    ${outcomeLabel}
                                </span>
                            </div>
                        </div>

                        <div class="space-y-2 text-sm">
                            <div class="flex justify-between items-center">
                                <span class="text-muted text-xs">PnL (Net)</span>
                                <span class="font-mono font-bold ${pnlToneClass}">
                                    ${isWin ? '+' : ''}${safePnlNet}
                                </span>
                            </div>
                            <div class="flex justify-between items-center">
                                <span class="text-muted text-xs">ROI</span>
                                <span class="font-mono ${pnlToneClass}">
                                    ${safeReturnRate}
                                </span>
                            </div>
                            <div class="flex justify-between items-center">
                                <span class="text-muted text-xs">Price</span>
                                <span class="font-mono text-xs text-ink">
                                    ${safeEntryPrice} → ${safeExitPrice}
                                </span>
                            </div>
                            <div class="flex justify-between items-center">
                                <span class="text-muted text-xs">Duration</span>
                                <span class="font-mono text-xs text-ink">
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
            const params = new URLSearchParams({
                limit: String(TRADE_PAGE_SIZE + 1),
                offset: String(tradePageOffset),
            });
            if (activeSymbolFilter) {
                params.set('symbol', activeSymbolFilter);
            }
            if (activeOutcomeFilter !== 'all') {
                params.set('outcome', activeOutcomeFilter);
            }
            const tradesUrl = `/api/trades?${params.toString()}`;
            let headerTotalCount = null;
            const fetchOptions = {
                ...(controller ? { signal: controller.signal } : {}),
                onResponse: (resp) => {
                    const rawCount = resp?.headers?.get?.('X-Total-Count');
                    if (rawCount !== null && rawCount !== undefined && rawCount !== '') {
                        const parsed = Number(rawCount);
                        if (Number.isFinite(parsed) && parsed >= 0) {
                            headerTotalCount = parsed;
                        }
                    }
                },
            };
            const tradesRaw = await fetchJson(tradesUrl, fetchOptions);
            if (requestSeq !== tradePageRequestSeq) return;

            if (headerTotalCount !== null) {
                filteredTotalTrades = headerTotalCount;
                totalTradePages = Math.max(1, Math.ceil(headerTotalCount / TRADE_PAGE_SIZE));
            } else if (!hasActiveFilters()) {
                filteredTotalTrades = null;
                totalTradePages = Math.max(1, Math.ceil(unfilteredTotalTrades / TRADE_PAGE_SIZE));
            }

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
                    showToast('页码超出范围，已返回最近可用页。', 'warn');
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
            syncFilterControls();
            renderTable(latestTrades);
            updateTradePagination(latestTrades.length);
        } catch (error) {
            if (error && error.name === 'AbortError') return;
            if (requestSeq !== tradePageRequestSeq) return;
            console.error('Error fetching trades page:', error);
            if (hasLoadedTrades) {
                tradePageOffset = lastValidTradePageOffset;
                updateTradePagination(latestTrades.length);
            }
            if (!hasLoadedTrades || latestTrades.length === 0) {
                tradesLoadError = '交易记录加载失败，请稍后重试';
                renderTradesError(tradesLoadError);
            }
            showToast('交易记录加载失败，请稍后重试', 'error');
        }
    }

    function renderSymbolLeaderboard(symbolRank) {
        const redEl = document.getElementById('redlist');
        const blackEl = document.getElementById('blacklist');
        if (!redEl || !blackEl) return;
        const winners = Array.isArray(symbolRank?.winners) ? symbolRank.winners : [];
        const losers = Array.isArray(symbolRank?.losers) ? symbolRank.losers : [];

        const maxWinPnl = winners.length ? Math.max(...winners.map((r) => toFiniteNumber(r?.pnl, 0))) : 1;
        const maxLossPnl = losers.length ? Math.min(...losers.map((r) => toFiniteNumber(r?.pnl, 0))) : -1;

        const renderList = (list, el, positive) => {
            if (!list.length) {
                el.innerHTML = '<div class="text-xs text-muted">暂无数据</div>';
                return;
            }
            el.innerHTML = list.map((item) => {
                const safeSymbol = escapeHtml(item?.symbol || '--');
                const winRate = toFiniteNumber(item?.win_rate, 0).toFixed(0);
                const contribution = toFiniteNumber(item?.share, 0).toFixed(0);
                const pnl = toFiniteNumber(item?.pnl, 0);
                const denom = positive ? maxWinPnl : Math.abs(maxLossPnl);
                const barPct = denom > 0 ? Math.min((Math.abs(pnl) / denom) * 100, 100) : 0;
                return `
                    <div class="space-y-1">
                        <div class="grid grid-cols-1 sm:grid-cols-[1fr_auto] items-center gap-1 sm:gap-2">
                            <div class="text-ink font-mono font-bold truncate">${safeSymbol}</div>
                            <div class="grid grid-cols-[7ch_6ch_6ch_6ch] gap-2 text-right font-mono tabular-nums justify-self-end">
                                <span class="${positive ? 'text-pos' : 'text-neg'} font-mono font-bold">${positive ? '+' : ''}${pnl.toFixed(0)}</span>
                                <span class="text-muted font-mono">${toFiniteNumber(item?.trade_count, 0)}</span>
                                <span class="text-muted font-mono">${winRate}%</span>
                                <span class="text-muted font-mono">${contribution}%</span>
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

    function bindEvents() {
        const symbolInput = document.getElementById('trade-filter-symbol');
        const clearBtn = document.getElementById('trade-filter-clear');
        const outcomeGroup = document.getElementById('trade-filter-outcome');

        const applyFilters = () => {
            tradePageOffset = 0;
            lastValidTradePageOffset = 0;
            tradeLogMobileExpanded = false;
            syncFilterControls();
            fetchTradesPage({ suppressOutOfRangeAlert: true });
        };

        const debouncedSymbolFilter = typeof window !== 'undefined' && typeof window.debounce === 'function'
            ? window.debounce(() => {
                const next = String(symbolInput?.value || '').trim().toUpperCase();
                if (next === activeSymbolFilter) return;
                activeSymbolFilter = next;
                applyFilters();
            }, 220)
            : () => {
                const next = String(symbolInput?.value || '').trim().toUpperCase();
                if (next === activeSymbolFilter) return;
                activeSymbolFilter = next;
                applyFilters();
            };

        symbolInput?.addEventListener('input', debouncedSymbolFilter);
        symbolInput?.addEventListener('keydown', (event) => {
            if (event.key === 'Enter') {
                event.preventDefault();
                const next = String(symbolInput.value || '').trim().toUpperCase();
                activeSymbolFilter = next;
                applyFilters();
            }
        });

        outcomeGroup?.addEventListener('click', (event) => {
            const btn = event.target.closest('button[data-trade-outcome]');
            if (!btn) return;
            const nextOutcome = btn.dataset.tradeOutcome || 'all';
            if (nextOutcome === activeOutcomeFilter) return;
            activeOutcomeFilter = nextOutcome;
            applyFilters();
        });

        clearBtn?.addEventListener('click', () => {
            activeSymbolFilter = '';
            activeOutcomeFilter = 'all';
            if (symbolInput) symbolInput.value = '';
            applyFilters();
        });

        document.getElementById('trade-list-mobile-toggle')?.addEventListener('click', () => {
            tradeLogMobileExpanded = !tradeLogMobileExpanded;
            renderTable(latestTrades);
        });
        document.getElementById('trade-page-prev')?.addEventListener('click', () => {
            if (tradePageOffset <= 0) return;
            tradePageOffset = Math.max(0, tradePageOffset - TRADE_PAGE_SIZE);
            tradeLogMobileExpanded = false;
            fetchTradesPage();
        });
        document.getElementById('trade-page-next')?.addEventListener('click', () => {
            if (!tradePageHasNext) return;
            tradePageOffset += TRADE_PAGE_SIZE;
            tradeLogMobileExpanded = false;
            fetchTradesPage();
        });
        const jumpToTradePage = () => {
            const selectEl = document.getElementById('trade-page-select');
            if (!selectEl) return;
            const page = parseInt(String(selectEl.value || '').trim(), 10);
            if (!Number.isFinite(page) || page < 1) return;
            tradePageOffset = (page - 1) * TRADE_PAGE_SIZE;
            tradeLogMobileExpanded = false;
            fetchTradesPage({ suppressOutOfRangeAlert: false });
        };
        document.getElementById('trade-page-select')?.addEventListener('change', jumpToTradePage);
        document.getElementById('trade-page-jump-btn')?.addEventListener('click', jumpToTradePage);
    }

    function handleViewportChange() {
        if (tradesLoadError && latestTrades.length === 0) {
            renderTradesError(tradesLoadError);
        } else {
            renderTable(latestTrades);
        }
    }

    function hydrateInitialPage(rows, totalCount) {
        if (hasActiveFilters() || tradePageOffset > 0) {
            return false;
        }
        const safeRows = Array.isArray(rows) ? rows : [];
        hasLoadedTrades = true;
        tradesLoadError = null;
        tradePageHasNext = safeRows.length > TRADE_PAGE_SIZE;
        latestTrades = tradePageHasNext
            ? safeRows.slice(-TRADE_PAGE_SIZE)
            : safeRows;
        lastValidTradePageOffset = 0;
        const total = Math.max(0, toFiniteNumber(totalCount, latestTrades.length));
        unfilteredTotalTrades = total;
        filteredTotalTrades = null;
        totalTradePages = Math.max(1, Math.ceil(total / TRADE_PAGE_SIZE));
        syncFilterControls();
        renderTable(latestTrades);
        updateTradePagination(latestTrades.length);
        return true;
    }

    return {
        setTotalTrades,
        updateTradePagination,
        fetchTradesPage,
        hydrateInitialPage,
        renderSymbolLeaderboard,
        bindEvents,
        handleViewportChange,
    };
}

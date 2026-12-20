export function createCoreBoardsRenderer({
    escapeHtml,
    isDesktopViewport,
    formatters,
    els,
    isWatched = () => false,
}) {
    const {
        parseFiniteNumber,
        formatVolume,
        formatChange,
        formatPrice,
        formatPercent,
        getDrawdownClass,
        renderEmptyMessage,
    } = formatters;

    function buildWatchButton(rawSymbol) {
        const normalized = String(rawSymbol || '').trim().toUpperCase();
        if (!normalized) return '';
        const watched = Boolean(isWatched(normalized));
        const safeSym = escapeHtml(normalized);
        return `<button type="button" class="watch-quick-btn ml-1.5 ${watched ? 'is-watched' : ''}" data-action="quick-watch" data-symbol="${safeSym}" aria-pressed="${watched}" title="${watched ? '已在明日观察' : '加入明日观察'}">${watched ? '已观察' : '+观察'}</button>`;
    }

    function renderRows(rows) {
        const { tableBody, cards } = els;
        if (!tableBody || !cards) return [];
        const cachedRows = Array.isArray(rows) ? rows : [];
        tableBody.innerHTML = '';
        cards.innerHTML = '';

        if (cachedRows.length === 0) {
            renderEmptyMessage(tableBody, cards, 7, '暂无涨幅榜数据');
            return cachedRows;
        }

        const desktop = isDesktopViewport();
        const fragment = document.createDocumentFragment();

        cachedRows.forEach((row, idx) => {
            const held = row.is_held ? '<span class="held-badge">已持仓</span>' : '';
            const dd7Class = getDrawdownClass(row.drawdown_from_7d_high_pct);
            const ddWindowClass = getDrawdownClass(row.drawdown_from_window_high_pct);
            const safeSymbol = escapeHtml(row.symbol || '--');
            const watchBtn = buildWatchButton(row.symbol);
            const safeChange = formatChange(row.change);
            const changeNum = parseFiniteNumber(row.change);
            const changeClass = changeNum === null
                ? 'rank-flat'
                : (changeNum < 0 ? 'rank-down' : 'rank-up');

            if (desktop) {
                const tr = document.createElement('tr');
                tr.innerHTML = `
                    <td class="px-2.5 py-2.5 font-mono whitespace-nowrap">${idx + 1}</td>
                    <td class="px-2.5 py-2.5 font-semibold whitespace-nowrap">${safeSymbol} ${held}${watchBtn}</td>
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
                    <div class="font-bold flex items-center flex-wrap gap-1">${safeSymbol} ${held}${watchBtn}</div>
                    <div class="mobile-core">
                        <div>
                            <div class="k">最新价</div>
                            <div class="v">${formatPrice(row.last_price ?? row.price)}</div>
                        </div>
                        <div>
                            <div class="k">涨跌幅</div>
                            <div class="v ${changeClass}">${safeChange}</div>
                        </div>
                        <div>
                            <div class="k">24H 成交额</div>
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
        return cachedRows;
    }

    function renderLosersReversal(stats) {
        const { losersHitSummary, losersHitSymbols } = els;
        if (!losersHitSummary || !losersHitSymbols) return;

        const hits = Number(stats?.hits || 0);
        const baseCount = Number(stats?.base_count || 0);
        const prevDate = stats?.prev_snapshot_date || '--';
        const symbols = Array.isArray(stats?.symbols) ? stats.symbols.filter(Boolean) : [];

        if (baseCount <= 0) {
            losersHitSummary.textContent = '命中 --/-- · 概率 --';
            losersHitSymbols.textContent = '命中标的: --（缺少前一日涨幅榜快照）';
            return;
        }

        losersHitSummary.textContent = `命中 ${hits}/${baseCount} · 概率 ${formatPercent(stats?.probability_pct)}`;
        losersHitSymbols.textContent = `对比 ${prevDate} 涨幅榜 · 命中标的: ${symbols.length ? symbols.join(', ') : '--'}`;
    }

    function renderLosersRows(rows) {
        const { losersTableBody, losersCards } = els;
        if (!losersTableBody || !losersCards) return [];
        const cachedLosersRows = Array.isArray(rows) ? rows : [];
        losersTableBody.innerHTML = '';
        losersCards.innerHTML = '';

        if (cachedLosersRows.length === 0) {
            renderEmptyMessage(losersTableBody, losersCards, 6, '暂无跌幅榜数据');
            return cachedLosersRows;
        }

        const desktop = isDesktopViewport();
        const fragment = document.createDocumentFragment();

        cachedLosersRows.forEach((row, idx) => {
            const held = row.is_held ? '<span class="held-badge">已持仓</span>' : '';
            const safeSymbol = escapeHtml(row.symbol || '--');
            const watchBtn = buildWatchButton(row.symbol);
            const safePrevRank = escapeHtml(row.prev_gainer_rank || '--');
            const reversal = row.was_prev_gainer_top
                ? `<span class="reversal-badge">昨涨#${safePrevRank}</span>`
                : '<span class="text-xs text-muted">--</span>';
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
                    <td class="px-2.5 py-2.5 font-semibold whitespace-nowrap">${safeSymbol} ${held}${watchBtn}</td>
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
                    <div class="font-bold flex items-center flex-wrap gap-1">${safeSymbol} ${held}${watchBtn}</div>
                    <div class="mobile-core">
                        <div>
                            <div class="k">最新价</div>
                            <div class="v">${formatPrice(row.last_price ?? row.price)}</div>
                        </div>
                        <div>
                            <div class="k">涨跌幅</div>
                            <div class="v ${changeClass}">${safeChange}</div>
                        </div>
                        <div>
                            <div class="k">24H 成交额</div>
                            <div class="v">${formatVolume(row.volume)}</div>
                        </div>
                    </div>
                    <details class="mobile-more">
                        <summary>展开详情</summary>
                        <div class="mt-1 text-xs text-muted">昨涨幅榜Top10: ${reversalText}</div>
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
        return cachedLosersRows;
    }

    function renderReboundRows(windowDays, rows) {
        const panel = els.reboundPanels[windowDays];
        if (!panel?.body || !panel?.cards) return [];

        const reboundRows = Array.isArray(rows) ? rows : [];
        const reboundBody = panel.body;
        const reboundCards = panel.cards;
        const lowField = `low_${windowDays}d`;
        const lowAtField = `low_${windowDays}d_at_utc`;
        const reboundField = `rebound_${windowDays}d_pct`;

        reboundBody.innerHTML = '';
        reboundCards.innerHTML = '';

        const labelDays = Number(windowDays) === 7 ? 14 : windowDays;
        if (reboundRows.length === 0) {
            renderEmptyMessage(reboundBody, reboundCards, 8, `暂无 ${labelDays}D 反弹榜数据`);
            return reboundRows;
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
            const watchBtn = buildWatchButton(row.symbol);
            const safeLowAt = escapeHtml(lowAtValue || '--');

            if (desktop) {
                const tr = document.createElement('tr');
                tr.innerHTML = `
                    <td class="px-4 py-3 font-mono">${safeRank}</td>
                    <td class="px-4 py-3 font-semibold whitespace-nowrap">${safeSymbol} ${held}${watchBtn}</td>
                    <td class="px-4 py-3 text-right font-mono">${formatPrice(lowValue)}</td>
                    <td class="px-4 py-3 text-right font-mono">${formatPrice(row.current_price)}</td>
                    <td class="px-4 py-3 text-right ${reboundClass} font-bold">${formatChange(reboundRaw)}</td>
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
                        <span class="${reboundClass} font-bold">${formatChange(reboundRaw)}</span>
                    </div>
                    <div class="font-bold flex items-center flex-wrap gap-1">${safeSymbol} ${held}${watchBtn}</div>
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
                            <div class="v ${reboundClass}">${formatChange(reboundRaw)}</div>
                        </div>
                    </div>
                    <details class="mobile-more">
                        <summary>展开详情</summary>
                        <div class="mt-2 text-xs text-muted">低点日期(UTC): ${safeLowAt}</div>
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
        return reboundRows;
    }

    return {
        renderRows,
        renderLosersReversal,
        renderLosersRows,
        renderReboundRows,
    };
}

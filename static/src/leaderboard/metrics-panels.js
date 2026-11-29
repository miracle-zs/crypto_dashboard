export function createMetricsPanelsRenderer({
    escapeHtml,
    isDesktopViewport,
    formatters,
    els,
}) {
    const {
        parseFiniteNumber,
        formatChange,
        formatPrice,
        formatPercent,
        renderEmptyMessage,
        renderSectionError,
    } = formatters;

    function renderMetric2(metric) {
        const {
            metric2Summary,
            metric2HitSymbols,
            metric2SampleNote,
            metric2ContinuationPool,
            metric2Body,
            metric2Cards,
        } = els;
        if (
            !metric2Summary || !metric2HitSymbols || !metric2SampleNote
            || !metric2ContinuationPool || !metric2Body || !metric2Cards
        ) return;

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
                ? hitSymbols.map((item) => `${item.symbol}(${formatChange(item.next_change_pct)})`).join(', ')
                : '--'
        }`;
        metric2SampleNote.textContent = `基于 ${baseDate} 涨幅榜Top${sampleSize} · 有效样本 ${evaluatedCount} · 阈值 ${formatChange(thresholdPct)}`;
        const continuationRows = Array.isArray(metric?.continuation_pool?.rows)
            ? metric.continuation_pool.rows
            : [];
        const continuationPreview = continuationRows.slice(0, 8).map((item) => {
            const symbol = item?.symbol || '--';
            const pct = formatChange(item?.next_change_pct);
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
            const safePrevChange = formatChange(item.prev_change_pct);
            const safeNextChange = formatChange(item.next_change_pct);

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
                    <div class="mt-1 text-xs text-muted">昨日涨幅: ${safePrevChange}</div>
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
        const {
            metric3Summary,
            metric3SampleNote,
            metric3DistLabel,
            metric3DistNeg,
            metric3DistMid,
            metric3DistPos,
            metric3Body,
            metric3Cards,
        } = els;
        if (
            !metric3Summary || !metric3SampleNote || !metric3DistLabel
            || !metric3DistNeg || !metric3DistMid || !metric3DistPos
            || !metric3Body || !metric3Cards
        ) {
            return;
        }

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
            const safeChange = formatChange(item.change_pct ?? item.return_pct);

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
                    <div class="mt-1 text-xs text-muted">进场价: ${safeEntryPrice}</div>
                    <div class="mt-1 text-xs text-muted">48h价: ${safeCurrentPrice}</div>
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

    function renderMetricsHistory(rows) {
        const { metricsHistoryBody, metricsHistoryCards } = els;
        if (!metricsHistoryBody || !metricsHistoryCards) return [];

        const list = Array.isArray(rows) ? rows : [];
        metricsHistoryBody.innerHTML = '';
        metricsHistoryCards.innerHTML = '';

        if (list.length === 0) {
            renderEmptyMessage(metricsHistoryBody, metricsHistoryCards, 6, '暂无历史指标数据');
            return list;
        }

        const desktop = isDesktopViewport();
        const fragment = document.createDocumentFragment();

        list.forEach((item) => {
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
                        <span class="text-xs text-muted">样本 ${evalCount}</span>
                    </div>
                    <div class="mt-1 text-xs text-muted">M1 进跌幅榜: ${m1}</div>
                    <div class="mt-1 text-xs text-muted">M2 次日&lt;-10%: ${m2}</div>
                    <div class="mt-1 text-xs text-muted">M3 &lt;-10%: ${m3Neg}</div>
                    <div class="mt-1 text-xs text-muted">M3 &gt;+10%: ${m3Pos}</div>
                `;
                fragment.appendChild(card);
            }
        });

        if (desktop) {
            metricsHistoryBody.appendChild(fragment);
        } else {
            metricsHistoryCards.appendChild(fragment);
        }
        return list;
    }

    function renderMetricsHistoryError(message, onRetry) {
        const { metricsHistoryBody, metricsHistoryCards } = els;
        if (!metricsHistoryBody && !metricsHistoryCards) return;
        renderSectionError(metricsHistoryBody, metricsHistoryCards, 6, message, onRetry);
    }

    return {
        renderMetric2,
        renderMetric3,
        renderMetricsHistory,
        renderMetricsHistoryError,
    };
}

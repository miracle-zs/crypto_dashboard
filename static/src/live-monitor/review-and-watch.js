export function createReviewAndWatch({
    escapeHtml,
    fetchJson,
    adminFetch,
    createIconsIn,
    htmlToFragment,
    isDesktopViewport,
    sharedFormatPct,
    showConfirmDialog,
    logToTerminal,
}) {
    let latestNoonReviewHistoryData = { rows: [] };
    let expandedNoonReviewDate = null;
    let watchNotesLoaded = false;
    let reviewHistoryLoaded = false;
    let reviewHistoryError = null;
    let isAddingWatchNote = false;
    const deletingWatchNoteIds = new Set();

    function toFiniteNum(val, fallback = 0) {
        if (val === null || val === undefined || val === '') return fallback;
        const num = Number(val);
        return Number.isFinite(num) ? num : fallback;
    }

    function formatSignedU(val) {
        if (val === null || val === undefined || val === '') return '--';
        const num = Number(val);
        if (!Number.isFinite(num)) return '--';
        const normalized = Math.abs(num) < 1e-9 ? 0 : num;
        return `${normalized >= 0 ? '+' : ''}${normalized.toFixed(2)} U`;
    }

    function renderWatchNotesError(errorMessage) {
        const listEl = document.getElementById('watch-notes-list');
        if (!listEl) return;
        const safeMsg = escapeHtml(errorMessage || '请求失败');
        listEl.replaceChildren(htmlToFragment(`
            <div class="inline-error-box flex items-center justify-between gap-2 p-3 rounded-lg">
                <span class="text-xs">观察列表加载失败：${safeMsg}</span>
                <button type="button" data-action="retry-watch-notes" class="btn-retry px-2.5 py-1 rounded text-xs font-bold shrink-0">重试</button>
            </div>
        `));
    }

    function renderWatchNotes(items) {
        const listEl = document.getElementById('watch-notes-list');
        const countEl = document.getElementById('watch-note-count');
        if (!listEl) return;

        const safeItems = Array.isArray(items) ? items : [];
        if (countEl) countEl.textContent = String(safeItems.length);

        if (!safeItems.length) {
            listEl.replaceChildren(htmlToFragment('<div class="text-[11px] text-gray-500">暂无记录</div>'));
            return;
        }

        const html = safeItems.map((item) => {
            const id = Number(item.id) || 0;
            const symbol = escapeHtml(item.symbol || '--');
            const notedAt = escapeHtml(item.noted_at || '--');

            return `
                <div class="flex items-center justify-between p-2 rounded border border-gray-800/80 bg-black/20">
                    <div class="min-w-0">
                        <div class="text-sm font-mono font-bold text-cyan-400 truncate">${symbol}</div>
                        <div class="text-[11px] text-gray-500">${notedAt}</div>
                    </div>
                    <button
                        type="button"
                        data-action="delete-watch-note"
                        data-note-id="${id}"
                        data-symbol="${symbol}"
                        aria-label="删除观察币种 ${symbol}"
                        class="ml-3 px-3 py-1.5 min-h-[36px] inline-flex items-center justify-center rounded border border-rose-500/20 text-rose-400 text-[11px] font-bold hover:bg-rose-500/10 transition-colors"
                    >
                        删除
                    </button>
                </div>
            `;
        }).join('');
        listEl.replaceChildren(htmlToFragment(html));
    }

    async function fetchWatchNotes() {
        try {
            const data = await fetchJson('/api/watch-notes?limit=100');
            watchNotesLoaded = true;
            renderWatchNotes(data.items || []);
            return true;
        } catch (error) {
            console.error('Watch notes fetch error:', error);
            logToTerminal(`观察列表获取失败: ${error.message}`, 'warn');
            if (!watchNotesLoaded) {
                renderWatchNotesError(error.message);
            }
            return false;
        }
    }

    async function addWatchNote() {
        if (isAddingWatchNote) return;
        const symbolInputEl = document.getElementById('watch-symbol-input');
        const addBtnEl = document.getElementById('watch-add-btn');
        if (!symbolInputEl) return;

        const symbol = String(symbolInputEl.value || '').trim().toUpperCase();
        if (!symbol) {
            window.showToast('请输入 Symbol', 'warn');
            return;
        }

        isAddingWatchNote = true;
        const origBtnText = addBtnEl ? addBtnEl.textContent : '记录';
        if (addBtnEl) {
            addBtnEl.disabled = true;
            addBtnEl.textContent = '记录中...';
        }
        try {
            const response = await adminFetch('/api/watch-notes', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ symbol }),
            });
            const payload = await response.json().catch(() => ({}));
            if (!response.ok) {
                throw new Error(payload.detail || `HTTP error! status: ${response.status}`);
            }

            symbolInputEl.value = '';
            if (payload.exists_today) {
                logToTerminal(`${symbol} 今日已存在`, 'warn');
                window.showToast(`${symbol} 今日已存在`, 'warn');
            } else {
                logToTerminal(`已记录观察: ${symbol}`);
                window.showToast(`${symbol} 已加入明日观察`, 'success');
            }
            await fetchWatchNotes();
        } catch (error) {
            logToTerminal(`观察记录失败: ${error.message}`, 'error');
            window.showToast(`观察记录失败: ${error.message}`, 'error');
        } finally {
            isAddingWatchNote = false;
            if (addBtnEl && addBtnEl.isConnected) {
                addBtnEl.disabled = false;
                addBtnEl.textContent = origBtnText;
            }
        }
    }

    async function deleteWatchNote(noteId, triggerBtn = null) {
        const safeId = Number(noteId);
        if (!Number.isFinite(safeId) || safeId <= 0) return;
        if (deletingWatchNoteIds.has(safeId)) return;

        deletingWatchNoteIds.add(safeId);
        const origText = triggerBtn ? triggerBtn.textContent : '删除';
        if (triggerBtn) {
            triggerBtn.disabled = true;
            triggerBtn.textContent = '删除中...';
        }
        try {
            const response = await adminFetch(`/api/watch-notes/${safeId}`, { method: 'DELETE' });
            const payload = await response.json().catch(() => ({}));
            if (!response.ok) {
                throw new Error(payload.detail || `HTTP error! status: ${response.status}`);
            }

            logToTerminal(`已删除观察记录 #${safeId}`);
            window.showToast('已删除观察记录', 'success');
            await fetchWatchNotes();
        } catch (error) {
            logToTerminal(`删除观察记录失败: ${error.message}`, 'error');
            window.showToast(`删除失败: ${error.message}`, 'error');
        } finally {
            deletingWatchNoteIds.delete(safeId);
            if (triggerBtn && triggerBtn.isConnected) {
                triggerBtn.disabled = false;
                triggerBtn.textContent = origText;
            }
        }
    }

    function getRowModel(row) {
        const rawDate = String(row.snapshot_date || '');
        const snapshotDate = escapeHtml(rawDate || '--');
        const noonLossCount = toFiniteNum(row.noon_loss_count, 0);
        const noonCut = toFiniteNum(row.noon_cut_loss_total, null);
        const reviewReady = Boolean(row.review_time);
        const holdLoss = toFiniteNum(row.hold_loss_total, null);
        const delta = toFiniteNum(row.delta_loss_total, null);
        const deltaPct = toFiniteNum(row.review_pct_of_balance, null);
        const notCutCount = toFiniteNum(row.not_cut_count, 0);
        const isExpanded = expandedNoonReviewDate === rawDate;
        const details = Array.isArray(row.rows) ? row.rows : [];
        const hasDetails = details.length > 0;
        const caret = isExpanded ? '▼' : '▶';

        let conclusion = '等待复盘';
        let conclusionClass = 'text-gray-500';
        if (reviewReady) {
            if (noonLossCount <= 0) {
                conclusion = '无午间风险';
                conclusionClass = 'text-gray-400';
            } else if (notCutCount <= 0) {
                conclusion = '已处理/离场';
                conclusionClass = 'text-emerald-300';
            } else if (delta !== null && delta > 0) {
                conclusion = '不砍更差';
                conclusionClass = 'text-emerald-300';
            } else if (delta !== null && delta < 0) {
                conclusion = '不砍更好';
                conclusionClass = 'text-rose-300';
            } else {
                conclusion = '结果接近';
                conclusionClass = 'text-gray-300';
            }
        }

        const deltaClass = !reviewReady || delta === null
            ? 'text-gray-500'
            : (delta > 0 ? 'text-emerald-400 font-bold' : (delta < 0 ? 'text-rose-400 font-bold' : 'text-gray-300'));
        const holdClass = !reviewReady || holdLoss === null
            ? 'text-gray-500'
            : (holdLoss < 0 ? 'text-rose-400' : 'text-emerald-400');
        const sortedDetails = [...details].sort((a, b) => (
            Math.abs(toFiniteNum(b.delta_loss, 0)) - Math.abs(toFiniteNum(a.delta_loss, 0))
        ));

        return {
            rawDate,
            snapshotDate,
            noonLossCount,
            noonCut,
            reviewReady,
            holdLoss,
            delta,
            deltaPct,
            notCutCount,
            isExpanded,
            hasDetails,
            caret,
            conclusion,
            conclusionClass,
            deltaClass,
            holdClass,
            sortedDetails,
        };
    }

    function renderNoonReviewHistoryError(errorMessage) {
        const tbody = document.getElementById('daily-review-history-body');
        const cardsEl = document.getElementById('daily-review-history-cards');
        const emptyEl = document.getElementById('daily-review-history-empty');
        if (tbody) tbody.replaceChildren();
        if (cardsEl) cardsEl.replaceChildren();
        if (emptyEl) {
            const safeMsg = escapeHtml(errorMessage || '请求失败');
            emptyEl.classList.remove('hidden');
            emptyEl.replaceChildren(htmlToFragment(`
                <div class="inline-error-box flex flex-wrap items-center justify-between gap-3 p-3 rounded-lg">
                    <span class="text-xs">复盘历史加载失败：${safeMsg}</span>
                    <button type="button" data-action="retry-review-history" class="btn-retry px-2.5 py-1 rounded text-xs font-bold shrink-0">重试</button>
                </div>
            `));
        }
    }

    function renderNoonReviewHistory(payload) {
        const tbody = document.getElementById('daily-review-history-body');
        const cardsEl = document.getElementById('daily-review-history-cards');
        const emptyEl = document.getElementById('daily-review-history-empty');
        const deltaSumEl = document.getElementById('daily-review-delta-sum');
        if (!tbody && !cardsEl) return;

        const isMobile = !isDesktopViewport();
        const rows = payload && Array.isArray(payload.rows) ? payload.rows : [];
        const reviewedRows = rows.filter((row) => Boolean(row && row.review_time));
        const summary = (payload && payload.summary && typeof payload.summary === 'object') ? payload.summary : null;
        const rawDeltaSumAll = summary ? summary.delta_sum_all : null;
        const hasAllHistorySum = rawDeltaSumAll !== null && rawDeltaSumAll !== undefined && rawDeltaSumAll !== '' && Number.isFinite(Number(rawDeltaSumAll));
        const deltaSum = hasAllHistorySum
            ? Number(rawDeltaSumAll)
            : reviewedRows.reduce((acc, row) => acc + toFiniteNum(row.delta_loss_total, 0), 0);
        const reviewedCountAll = hasAllHistorySum
            ? toFiniteNum(summary.reviewed_count_all, 0)
            : reviewedRows.length;

        if (deltaSumEl) {
            if (!reviewedCountAll || !Number.isFinite(deltaSum)) {
                deltaSumEl.textContent = 'Σ Delta(All) -- (0)';
                deltaSumEl.className = 'text-[11px] text-gray-500';
            } else {
                deltaSumEl.textContent = `Σ Delta(All) ${formatSignedU(deltaSum)} (${reviewedCountAll})`;
                deltaSumEl.className = `text-[11px] ${deltaSum >= 0 ? 'text-emerald-400 font-bold' : 'text-rose-400 font-bold'}`;
            }
        }

        if (expandedNoonReviewDate && !rows.some((r) => String(r.snapshot_date || '') === expandedNoonReviewDate)) {
            expandedNoonReviewDate = null;
        }

        if (!rows.length) {
            if (tbody) tbody.replaceChildren();
            if (cardsEl) cardsEl.replaceChildren();
            if (emptyEl) {
                emptyEl.textContent = '暂无历史复盘数据';
                emptyEl.classList.remove('hidden');
            }
            return;
        }

        if (emptyEl) emptyEl.classList.add('hidden');

        if (isMobile && cardsEl) {
            if (tbody) tbody.replaceChildren();
            const cardsHtml = rows.map((row) => {
                const m = getRowModel(row);
                const detailHtml = !m.hasDetails
                    ? ''
                    : `
                        <div class="${m.isExpanded ? 'mt-3 pt-2 border-t border-gray-800/80 space-y-2' : 'hidden'}">
                            ${m.sortedDetails.map((d) => {
                                const symbol = escapeHtml(d.symbol || '--');
                                const status = escapeHtml(d.status || '--');
                                const side = escapeHtml(d.side || '--');
                                const noonLossVal = toFiniteNum(d.noon_loss, null);
                                const nightLossVal = toFiniteNum(d.night_loss, null);
                                const deltaVal = toFiniteNum(d.delta_loss, null);
                                const deltaColor = deltaVal === null
                                    ? 'text-gray-400'
                                    : (deltaVal > 0 ? 'text-emerald-300 font-bold' : (deltaVal < 0 ? 'text-rose-300 font-bold' : 'text-gray-300'));
                                const statusLabel = status === 'not_cut'
                                    ? '<span class="text-amber-300" title="午间未止损，持有至夜间复盘">NOT_CUT (未砍)</span>'
                                    : '<span class="text-gray-500" title="夜间复盘前已平仓">CLOSED (已平)</span>';
                                return `
                                    <div class="p-2.5 rounded bg-black/30 border border-gray-800/70 text-xs">
                                        <div class="flex items-center justify-between mb-1">
                                            <span class="font-mono font-bold text-gray-200">${symbol} <span class="text-gray-400 font-normal">${side}</span></span>
                                            <span>${statusLabel}</span>
                                        </div>
                                        <div class="grid grid-cols-3 gap-2 font-mono">
                                            <div><span class="text-gray-500 block text-xs">Noon</span><span class="${noonLossVal === null ? 'text-gray-400' : (noonLossVal < 0 ? 'text-rose-300' : 'text-emerald-300')}">${formatSignedU(noonLossVal)}</span></div>
                                            <div><span class="text-gray-500 block text-xs">Hold</span><span class="${nightLossVal === null ? 'text-gray-400' : (nightLossVal < 0 ? 'text-rose-300' : 'text-emerald-300')}">${formatSignedU(nightLossVal)}</span></div>
                                            <div class="text-right"><span class="text-gray-500 block text-xs">Delta</span><span class="${deltaColor}">${formatSignedU(deltaVal)}</span></div>
                                        </div>
                                    </div>
                                `;
                            }).join('')}
                        </div>
                    `;

                return `
                    <div class="p-3 rounded-lg border border-gray-800/80 bg-black/20">
                        <div class="flex items-center justify-between gap-2 pb-2 border-b border-gray-800/70">
                            ${m.hasDetails ? `
                                <button type="button" data-snapshot-date="${escapeHtml(m.rawDate)}" aria-expanded="${m.isExpanded}" class="font-mono text-xs font-bold text-white hover:text-cyan-400 inline-flex items-center gap-1 min-h-[36px]">
                                    <span class="text-gray-500" aria-hidden="true">${m.caret}</span>
                                    <span>${m.snapshotDate}</span>
                                </button>
                            ` : `<span class="font-mono text-xs font-bold text-white">${m.snapshotDate}</span>`}
                            <span class="text-xs font-bold ${m.conclusionClass}">${m.conclusion}</span>
                        </div>
                        <div class="grid grid-cols-2 gap-x-4 gap-y-1.5 mt-2 text-[11px]">
                            <div class="flex justify-between"><span class="text-gray-500">Noon Cnt</span><span class="font-mono ${m.noonLossCount > 0 ? 'text-amber-300' : 'text-emerald-400'}">${m.noonLossCount}</span></div>
                            <div class="flex justify-between"><span class="text-gray-500">Not Cut</span><span class="font-mono ${m.reviewReady ? (m.notCutCount > 0 ? 'text-amber-300' : 'text-emerald-400') : 'text-gray-500'}">${m.reviewReady ? m.notCutCount : '--'}</span></div>
                            <div class="flex justify-between"><span class="text-gray-500">Noon Cut</span><span class="font-mono ${m.noonCut === null ? 'text-gray-500' : (m.noonCut < 0 ? 'text-rose-300' : 'text-emerald-400')}">${formatSignedU(m.noonCut)}</span></div>
                            <div class="flex justify-between"><span class="text-gray-500">Hold PnL</span><span class="font-mono ${m.holdClass}">${m.reviewReady ? formatSignedU(m.holdLoss) : '--'}</span></div>
                            <div class="flex justify-between"><span class="text-gray-500">Delta PnL</span><span class="font-mono ${m.deltaClass}">${m.reviewReady ? formatSignedU(m.delta) : '--'}</span></div>
                            <div class="flex justify-between"><span class="text-gray-500">Delta %</span><span class="font-mono ${m.reviewReady && m.deltaPct !== null ? (m.deltaPct < 0 ? 'text-rose-300' : 'text-emerald-300') : 'text-gray-500'}">${m.reviewReady ? sharedFormatPct(m.deltaPct, 2, true) : '--'}</span></div>
                        </div>
                        ${detailHtml}
                    </div>
                `;
            }).join('');
            cardsEl.replaceChildren(htmlToFragment(cardsHtml));
            createIconsIn(cardsEl);
            return;
        }

        if (cardsEl) cardsEl.replaceChildren();
        if (!tbody) return;

        const rowsHtml = rows.map((row) => {
            const m = getRowModel(row);
            const detailBody = !m.hasDetails
                ? '<div class="text-[11px] text-gray-500">暂无币种明细</div>'
                : `
                    <div class="overflow-x-auto" tabindex="0" role="region" aria-label="${m.snapshotDate} 币种复盘明细">
                        <table class="w-full text-[11px] min-w-[680px]">
                            <caption class="sr-only">${m.snapshotDate} 币种复盘明细</caption>
                            <thead class="text-gray-500 uppercase tracking-wide">
                                <tr>
                                    <th scope="col" class="px-2 py-1 text-left">Symbol</th>
                                    <th scope="col" class="px-2 py-1 text-left">Status</th>
                                    <th scope="col" class="px-2 py-1 text-right">Noon Cut PnL</th>
                                    <th scope="col" class="px-2 py-1 text-right">Hold PnL</th>
                                    <th scope="col" class="px-2 py-1 text-right">Delta PnL</th>
                                    <th scope="col" class="px-2 py-1 text-left">Side</th>
                                </tr>
                            </thead>
                            <tbody class="divide-y divide-gray-800/70">
                                ${m.sortedDetails.map((d) => {
                                    const symbol = escapeHtml(d.symbol || '--');
                                    const status = escapeHtml(d.status || '--');
                                    const side = escapeHtml(d.side || '--');
                                    const noonLossVal = toFiniteNum(d.noon_loss, null);
                                    const nightLossVal = toFiniteNum(d.night_loss, null);
                                    const deltaVal = toFiniteNum(d.delta_loss, null);
                                    const deltaColor = deltaVal === null
                                        ? 'text-gray-400'
                                        : (deltaVal > 0 ? 'text-emerald-300 font-bold' : (deltaVal < 0 ? 'text-rose-300 font-bold' : 'text-gray-300'));
                                    const statusLabel = status === 'not_cut'
                                        ? '<span class="text-amber-300" title="午间未止损，持有至夜间复盘">NOT_CUT (未砍)</span>'
                                        : '<span class="text-gray-500" title="夜间复盘前已平仓">CLOSED (已平)</span>';

                                    return `
                                        <tr>
                                            <td class="px-2 py-1 font-mono text-gray-300">${symbol}</td>
                                            <td class="px-2 py-1">${statusLabel}</td>
                                            <td class="px-2 py-1 text-right font-mono ${noonLossVal === null ? 'text-gray-400' : (noonLossVal < 0 ? 'text-rose-300' : 'text-emerald-300')}">${formatSignedU(noonLossVal)}</td>
                                            <td class="px-2 py-1 text-right font-mono ${nightLossVal === null ? 'text-gray-400' : (nightLossVal < 0 ? 'text-rose-300' : 'text-emerald-300')}">${formatSignedU(nightLossVal)}</td>
                                            <td class="px-2 py-1 text-right font-mono ${deltaColor}">${formatSignedU(deltaVal)}</td>
                                            <td class="px-2 py-1 text-gray-400 font-mono">${side}</td>
                                        </tr>
                                    `;
                                }).join('')}
                            </tbody>
                        </table>
                    </div>
                `;

            return `
                <tr class="hover:bg-white/5 transition-colors">
                    <td class="px-2 py-2 font-mono text-gray-300">
                        ${m.hasDetails ? `
                            <button type="button" data-snapshot-date="${escapeHtml(m.rawDate)}" aria-expanded="${m.isExpanded}" class="inline-flex items-center gap-1 font-mono text-gray-300 hover:text-cyan-400 text-left cursor-pointer">
                                <span class="text-gray-500" aria-hidden="true">${m.caret}</span>
                                <span>${m.snapshotDate}</span>
                            </button>
                        ` : m.snapshotDate}
                    </td>
                    <td class="px-2 py-2 text-right font-mono ${m.noonLossCount > 0 ? 'text-amber-300' : 'text-emerald-400'}">${m.noonLossCount}</td>
                    <td class="px-2 py-2 text-right font-mono ${m.noonCut === null ? 'text-gray-500' : (m.noonCut < 0 ? 'text-rose-300' : 'text-emerald-400')}">${formatSignedU(m.noonCut)}</td>
                    <td class="px-2 py-2 text-right font-mono ${m.holdClass}">${m.reviewReady ? formatSignedU(m.holdLoss) : '--'}</td>
                    <td class="px-2 py-2 text-right font-mono ${m.deltaClass}">${m.reviewReady ? formatSignedU(m.delta) : '--'}</td>
                    <td class="px-2 py-2 text-right font-mono ${m.reviewReady && m.deltaPct !== null ? (m.deltaPct < 0 ? 'text-rose-300' : 'text-emerald-300') : 'text-gray-500'}">${m.reviewReady ? sharedFormatPct(m.deltaPct, 2, true) : '--'}</td>
                    <td class="px-2 py-2 text-right font-mono ${m.reviewReady ? (m.notCutCount > 0 ? 'text-amber-300' : 'text-emerald-400') : 'text-gray-500'}">${m.reviewReady ? m.notCutCount : '--'}</td>
                    <td class="px-2 py-2 ${m.conclusionClass}">${m.conclusion}</td>
                </tr>
                <tr class="${m.isExpanded ? '' : 'hidden'} bg-black/25">
                    <td colspan="8" class="px-2 py-2">
                        ${detailBody}
                    </td>
                </tr>
            `;
        }).join('');
        tbody.replaceChildren(htmlToFragment(rowsHtml));
        createIconsIn(tbody);
    }

    async function fetchNoonReviewHistory() {
        try {
            const data = await fetchJson('/api/noon-loss-review-history?limit=14');
            reviewHistoryLoaded = true;
            reviewHistoryError = null;
            latestNoonReviewHistoryData = data || { rows: [] };
            renderNoonReviewHistory(latestNoonReviewHistoryData);
            return true;
        } catch (error) {
            console.error('Noon review history fetch error:', error);
            logToTerminal(`复盘历史获取失败: ${error.message}`, 'warn');
            if (!reviewHistoryLoaded) {
                reviewHistoryError = error.message || '请求失败';
                renderNoonReviewHistoryError(reviewHistoryError);
            }
            return false;
        }
    }

    function bindEvents() {
        const watchSymbolInput = document.getElementById('watch-symbol-input');
        const watchAddBtn = document.getElementById('watch-add-btn');
        watchAddBtn?.addEventListener('click', addWatchNote);
        watchSymbolInput?.addEventListener('keydown', (event) => {
            if (event.key === 'Enter') {
                event.preventDefault();
                addWatchNote();
            }
        });

        document.getElementById('watch-notes-list')?.addEventListener('click', async (event) => {
            const retryBtn = event.target.closest('button[data-action="retry-watch-notes"]');
            if (retryBtn) {
                if (retryBtn.disabled) return;
                retryBtn.disabled = true;
                retryBtn.textContent = '重试中...';
                try {
                    await fetchWatchNotes();
                } finally {
                    if (retryBtn.isConnected) {
                        retryBtn.disabled = false;
                        retryBtn.textContent = '重试';
                    }
                }
                return;
            }

            const btn = event.target.closest('button[data-action="delete-watch-note"]');
            if (!btn || btn.disabled) return;
            const symbol = btn.dataset.symbol || '';
            const label = symbol || `#${btn.dataset.noteId}`;
            const confirmed = await showConfirmDialog({
                title: '删除观察币种',
                message: `确定删除观察币种 ${label} 吗？`,
                confirmText: '删除',
                cancelText: '取消',
                danger: true,
            });
            if (!confirmed) return;
            deleteWatchNote(btn.dataset.noteId, btn);
        });

        document.getElementById('daily-review-history-empty')?.addEventListener('click', async (event) => {
            const retryBtn = event.target.closest('button[data-action="retry-review-history"]');
            if (!retryBtn || retryBtn.disabled) return;
            retryBtn.disabled = true;
            retryBtn.textContent = '重试中...';
            try {
                await fetchNoonReviewHistory();
            } finally {
                if (retryBtn.isConnected) {
                    retryBtn.disabled = false;
                    retryBtn.textContent = '重试';
                }
            }
        });

        const handleReviewHistoryToggle = (event) => {
            const trigger = event.target.closest('button[data-snapshot-date]');
            if (!trigger) return;
            const key = String(trigger.dataset.snapshotDate || '');
            if (!key) return;
            expandedNoonReviewDate = expandedNoonReviewDate === key ? null : key;
            renderNoonReviewHistory(latestNoonReviewHistoryData);
            const activeContainer = isDesktopViewport()
                ? document.getElementById('daily-review-history-body')
                : document.getElementById('daily-review-history-cards');
            if (activeContainer) {
                const nextTrigger = Array.from(activeContainer.querySelectorAll('button[data-snapshot-date]'))
                    .find((el) => el.dataset.snapshotDate === key);
                nextTrigger?.focus();
            }
        };

        document.getElementById('daily-review-history-body')?.addEventListener('click', handleReviewHistoryToggle);
        document.getElementById('daily-review-history-cards')?.addEventListener('click', handleReviewHistoryToggle);
    }

    return {
        fetchWatchNotes,
        fetchNoonReviewHistory,
        getLoadState: () => ({
            watchNotesLoaded,
            reviewHistoryLoaded,
        }),
        renderIfHasRows: () => {
            if (latestNoonReviewHistoryData && Array.isArray(latestNoonReviewHistoryData.rows) && latestNoonReviewHistoryData.rows.length > 0) {
                renderNoonReviewHistory(latestNoonReviewHistoryData);
            }
        },
        bindEvents,
    };
}

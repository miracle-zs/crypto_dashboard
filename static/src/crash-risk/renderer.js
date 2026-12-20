export const COMPONENT_LABELS = {
    oi_divergence: 'OI 背离',
    price_extension: '价格扩张',
    momentum_fade: '动能衰减',
    support_fragility: '承接脆弱',
    trigger_confirmation: '触发确认',
};

export const COMPONENT_ORDER = Object.keys(COMPONENT_LABELS);

const REFRESH_DOT_TONE_COLOR = {
    high: 'var(--danger)',
    warn: 'var(--warn)',
    neutral: 'var(--muted)',
    watch: 'var(--success)',
};

const EMPTY_MESSAGES = {
    empty: {
        title: '暂无风险数据',
        body: '点击「手动刷新」加载最新候选池数据。',
    },
    error: {
        title: '风险数据加载失败',
        body: '请稍后重试。',
    },
};

export function createCrashRiskRenderer({
    els,
    state,
    escapeHtml,
    toFiniteNumber,
    isDesktopViewport,
    onSelectRow,
    isWatched = () => false,
    onQuickWatch = null,
}) {
    function parseFiniteNumber(value) {
        if (typeof toFiniteNumber === 'function') {
            return toFiniteNumber(value);
        }
        if (value === null || value === undefined || value === '') return null;
        const num = Number(value);
        return Number.isFinite(num) ? num : null;
    }

    function formatInteger(value) {
        const num = parseFiniteNumber(value);
        if (num === null) return '--';
        return new Intl.NumberFormat(undefined, { maximumFractionDigits: 0 }).format(Math.round(num));
    }

    function formatScore(value) {
        const num = parseFiniteNumber(value);
        if (num === null) return '--';
        return `${Math.round(num)}`;
    }

    function formatStage(stage) {
        return stage || '观察';
    }

    function formatText(value, fallback = '--') {
        if (value === null || value === undefined || value === '') return fallback;
        return String(value);
    }

    function safeEscape(value) {
        return escapeHtml(formatText(value));
    }

    function stageClass(stage) {
        if (stage === '高危') return 'high';
        if (stage === '警惕' || stage === '数据不足') return 'warn';
        return 'watch';
    }

    function scoreClass(score) {
        if (score === null || score === undefined || score === '') return 'warn';
        const num = parseFiniteNumber(score);
        if (num === null) return 'watch';
        if (num >= 70) return 'high';
        if (num >= 40) return 'warn';
        return 'watch';
    }

    function clearNode(node) {
        if (!node) return;
        while (node.firstChild) node.removeChild(node.firstChild);
    }

    function setRefreshState(text, tone = 'watch') {
        if (!els.refreshState) return;
        clearNode(els.refreshState);
        const dot = document.createElement('span');
        dot.className = 'status-dot';
        dot.setAttribute('aria-hidden', 'true');
        dot.style.background = REFRESH_DOT_TONE_COLOR[tone] || 'var(--muted)';
        const label = document.createElement('span');
        label.textContent = text;
        els.refreshState.appendChild(dot);
        els.refreshState.appendChild(label);
        els.refreshState.className = `status-pill ${tone}`;
    }

    function setLoading(loading) {
        state.loading = loading;
        if (els.refreshBtn) {
            els.refreshBtn.disabled = loading;
            let label = els.refreshBtn.querySelector('.refresh-btn-label');
            if (!label) {
                const icon = els.refreshBtn.querySelector('svg, i[data-lucide]');
                clearNode(els.refreshBtn);
                if (icon) els.refreshBtn.appendChild(icon);
                label = document.createElement('span');
                label.className = 'refresh-btn-label';
                els.refreshBtn.appendChild(label);
            }
            label.textContent = loading ? '刷新中...' : '手动刷新';
        }
    }

    function setEmptyState(kind = 'empty', customBody = null) {
        const message = EMPTY_MESSAGES[kind] || EMPTY_MESSAGES.empty;
        if (els.emptyStateTitle) els.emptyStateTitle.textContent = message.title;
        if (els.emptyStateBody) els.emptyStateBody.textContent = customBody || message.body;
    }

    function renderSnapshotSummary(payload) {
        const source = payload?.source_snapshot || null;
        if (els.asOf) {
            els.asOf.textContent = `统计截止: ${formatText(payload?.as_of)}`;
        }
        if (els.source) {
            els.source.textContent = source
                ? `数据来源: ${formatText(source.source)} · 快照 ${formatText(source.snapshot_date)}`
                : '数据来源: --';
        }
        if (els.window) {
            els.window.textContent = source && source.window_start_utc
                ? `观察窗口 (UTC): ${source.window_start_utc}`
                : '观察窗口: --';
        }
    }

    function renderSummary(payload) {
        const summary = payload?.summary || {};
        if (els.summaryTotal) els.summaryTotal.textContent = formatInteger(summary.total);
        if (els.summaryUnknown) {
            els.summaryUnknown.textContent = payload ? formatInteger(summary.unknown ?? 0) : '--';
        }
        if (els.summaryHigh) els.summaryHigh.textContent = formatInteger(summary.high_risk);
        if (els.summaryWarning) els.summaryWarning.textContent = formatInteger(summary.warning);
        if (els.summaryWatch) els.summaryWatch.textContent = formatInteger(summary.watch);
    }

    function renderDetail(row, rank, payload) {
        clearNode(els.detailDrivers);
        clearNode(els.detailComponents);
        clearNode(els.detailSource);

        if (!row) {
            if (els.detailRank) els.detailRank.textContent = 'Rank --';
            if (els.detailTitle) els.detailTitle.textContent = '选择榜单中的标的';
            if (els.detailWatchBtn) {
                els.detailWatchBtn.classList.add('hidden');
                delete els.detailWatchBtn.dataset.symbol;
            }
            if (els.detailStage) {
                els.detailStage.textContent = '观察';
                els.detailStage.className = 'stage-pill watch';
            }
            if (els.detailScore) els.detailScore.textContent = '--';
            if (els.detailDriversCount) els.detailDriversCount.textContent = '0';
            if (els.detailSourcePill) els.detailSourcePill.textContent = '--';
            if (els.detailAsOf) els.detailAsOf.textContent = '';
            return;
        }

        const drivers = Array.isArray(row.drivers) ? row.drivers : [];
        const componentScores = row.component_scores && typeof row.component_scores === 'object'
            ? row.component_scores
            : {};
        const source = payload?.source_snapshot || null;

        if (els.detailRank) els.detailRank.textContent = `Rank ${rank}`;
        if (els.detailTitle) els.detailTitle.textContent = row.symbol || '--';
        if (els.detailWatchBtn) {
            const sym = String(row.symbol || '').trim().toUpperCase();
            if (sym) {
                const watched = Boolean(isWatched(sym));
                els.detailWatchBtn.classList.remove('hidden');
                els.detailWatchBtn.dataset.symbol = sym;
                els.detailWatchBtn.classList.toggle('is-watched', watched);
                els.detailWatchBtn.setAttribute('aria-pressed', String(watched));
                const label = els.detailWatchBtn.querySelector('span');
                if (label) label.textContent = watched ? '已观察' : '观察';
            } else {
                els.detailWatchBtn.classList.add('hidden');
            }
        }
        if (els.detailStage) {
            els.detailStage.textContent = formatStage(row.stage);
            els.detailStage.className = `stage-pill ${stageClass(row.stage)}`;
        }
        if (els.detailScore) els.detailScore.textContent = formatScore(row.risk_score);
        if (els.detailDriversCount) els.detailDriversCount.textContent = `${drivers.length}`;
        if (els.detailSourcePill) {
            els.detailSourcePill.textContent = source ? formatText(source.source) : '--';
        }
        if (els.detailAsOf) {
            const lines = [];
            if (source?.snapshot_time) lines.push(`快照时间: ${source.snapshot_time}`);
            if (source?.snapshot_date) lines.push(`快照日期: ${source.snapshot_date}`);
            if (source?.window_start_utc) lines.push(`窗口起点 (UTC): ${source.window_start_utc}`);
            els.detailAsOf.textContent = lines.length ? lines.join(' · ') : '';
        }

        if (drivers.length === 0) {
            const li = document.createElement('li');
            li.textContent = '暂无显著驱动，结构仍偏观察。';
            els.detailDrivers.appendChild(li);
        } else {
            drivers.forEach((driver) => {
                const li = document.createElement('li');
                li.textContent = driver;
                els.detailDrivers.appendChild(li);
            });
        }

        COMPONENT_ORDER.forEach((key) => {
            const rawValue = componentScores[key];
            const chip = document.createElement('span');
            chip.className = 'component-chip';
            chip.textContent = `${COMPONENT_LABELS[key] || key}: ${formatScore(rawValue)}`;
            els.detailComponents.appendChild(chip);
        });

        if (source) {
            const sourceRows = [
                ['数据来源', source.source],
                ['快照日期', source.snapshot_date],
                ['快照时间', source.snapshot_time],
                ['窗口起点 (UTC)', source.window_start_utc],
            ];
            sourceRows.forEach(([label, value]) => {
                const li = document.createElement('li');
                li.textContent = `${label}: ${formatText(value)}`;
                els.detailSource.appendChild(li);
            });
        } else {
            const li = document.createElement('li');
            li.textContent = '快照来源信息未返回。';
            els.detailSource.appendChild(li);
        }
    }

    function summarizeFactors(componentScores) {
        const entries = COMPONENT_ORDER
            .filter((key) => Object.prototype.hasOwnProperty.call(componentScores || {}, key))
            .map((key) => ({
                key,
                label: COMPONENT_LABELS[key] || key,
                val: parseFiniteNumber(componentScores[key]) ?? 0,
            }));
        if (!entries.length) return '<span class="text-xs muted-copy">--</span>';
        const active = entries.filter((item) => item.val > 0).sort((a, b) => b.val - a.val);
        if (!active.length) {
            return `<span class="text-xs muted-copy">0/${entries.length} 触发</span>`;
        }
        const top = active[0];
        return `<div class="text-xs font-mono"><span class="font-bold text-ink">${active.length}/${entries.length} 触发</span><div class="text-xs muted-copy mt-0.5">主因: ${safeEscape(top.label)} (${formatScore(top.val)})</div></div>`;
    }

    function highlightSelectedRow() {
        if (els.tableBody) {
            Array.from(els.tableBody.querySelectorAll('tr')).forEach((tr) => {
                const isSelected = Boolean(state.selectedSymbol && tr.dataset.symbol === state.selectedSymbol);
                tr.classList.toggle('selected', isSelected);
                tr.setAttribute('aria-selected', String(isSelected));
                const cueEl = tr.querySelector('.crash-row-cue');
                if (cueEl) {
                    cueEl.textContent = isSelected ? '右侧已展开' : '查看拆解 ›';
                }
            });
        }
        if (els.cards) {
            Array.from(els.cards.querySelectorAll('[data-symbol]')).forEach((card) => {
                const isSelected = Boolean(state.selectedSymbol && card.dataset.symbol === state.selectedSymbol);
                card.classList.toggle('selected', isSelected);
                card.setAttribute('aria-selected', String(isSelected));
                const actionLabel = card.querySelector('.crash-card-action-label');
                if (actionLabel) {
                    actionLabel.textContent = isSelected ? '当前已展开拆解' : '查看因子拆解';
                }
            });
        }
    }

    function renderRows(payload) {
        const rows = Array.isArray(payload?.rows) ? payload.rows : [];
        clearNode(els.tableBody);
        clearNode(els.cards);

        if (els.tableShell) {
            els.tableShell.classList.toggle('hidden', rows.length === 0);
        }
        if (els.emptyState) {
            els.emptyState.classList.toggle('hidden', rows.length !== 0);
            if (rows.length === 0) {
                setEmptyState('empty');
            }
        }

        const desktop = isDesktopViewport();
        const fragment = document.createDocumentFragment();

        rows.forEach((row, index) => {
            const rawDrivers = Array.isArray(row.drivers) ? row.drivers : [];
            const visibleDrivers = rawDrivers.slice(0, 2);
            const extraDriversCount = Math.max(0, rawDrivers.length - visibleDrivers.length);
            const driversHtml = visibleDrivers.length
                ? `${visibleDrivers.map((driver) => `<span class="driver-chip">${safeEscape(driver)}</span>`).join('')}${extraDriversCount > 0 ? `<span class="component-chip">+${extraDriversCount}</span>` : ''}`
                : '<span class="driver-chip">暂无显著驱动</span>';
            const factorSummaryHtml = summarizeFactors(row.component_scores);
            const isSelected = Boolean(row.symbol && row.symbol === state.selectedSymbol);
            const rankScoreClass = scoreClass(row?.risk_score);
            const normalizedSym = String(row.symbol || '').trim().toUpperCase();
            const watchedBadgeHtml = normalizedSym && isWatched(normalizedSym)
                ? '<span class="badge-cyan ml-1.5">已观察</span>'
                : '';

            if (desktop && els.tableBody) {
                const tr = document.createElement('tr');
                tr.dataset.symbol = row.symbol || '';
                tr.tabIndex = 0;
                tr.setAttribute('role', 'button');
                tr.setAttribute('aria-selected', String(isSelected));
                tr.innerHTML = `
                    <td class="font-mono text-muted">${index + 1}</td>
                    <td class="symbol-cell">${safeEscape(row.symbol)}${watchedBadgeHtml}</td>
                    <td><span class="score-pill ${rankScoreClass}">${formatScore(row.risk_score)}</span></td>
                    <td><span class="stage-pill ${stageClass(row.stage)}">${safeEscape(formatStage(row.stage))}</span></td>
                    <td>
                        <div class="driver-list">${driversHtml}</div>
                    </td>
                    <td>
                        ${factorSummaryHtml}
                        <div class="crash-row-cue" aria-hidden="true">${isSelected ? '右侧已展开' : '查看拆解 ›'}</div>
                    </td>
                `;

                tr.addEventListener('click', () => onSelectRow(row, index + 1, payload, { scrollIntoView: true }));
                tr.addEventListener('keydown', (event) => {
                    if (event.key === 'Enter' || event.key === ' ') {
                        event.preventDefault();
                        tr.click();
                    }
                });

                if (isSelected) {
                    tr.classList.add('selected');
                }
                fragment.appendChild(tr);
            } else if (!desktop && els.cards) {
                const card = document.createElement('div');
                card.className = 'mobile-row cursor-pointer';
                card.dataset.symbol = row.symbol || '';
                card.tabIndex = 0;
                card.setAttribute('role', 'button');
                card.setAttribute('aria-selected', String(isSelected));
                card.innerHTML = `
                    <div class="flex justify-between items-center gap-2 mb-2">
                        <div class="flex items-center gap-2 flex-wrap">
                            <span class="font-mono text-xs text-muted">#${index + 1}</span>
                            <span class="symbol-cell text-base">${safeEscape(row.symbol)}</span>
                            ${watchedBadgeHtml}
                        </div>
                        <div class="flex items-center gap-2">
                            <span class="score-pill ${rankScoreClass}">${formatScore(row.risk_score)}</span>
                            <span class="stage-pill ${stageClass(row.stage)}">${safeEscape(formatStage(row.stage))}</span>
                        </div>
                    </div>
                    <div class="driver-list mt-2">${driversHtml}</div>
                    <div class="mt-2">${factorSummaryHtml}</div>
                    <div class="crash-card-action">
                        <span class="crash-card-action-label">${isSelected ? '当前已展开拆解' : '查看因子拆解'}</span>
                        <span aria-hidden="true">›</span>
                    </div>
                `;

                card.addEventListener('click', () => onSelectRow(row, index + 1, payload, { scrollIntoView: true }));
                card.addEventListener('keydown', (event) => {
                    if (event.key === 'Enter' || event.key === ' ') {
                        event.preventDefault();
                        card.click();
                    }
                });

                if (isSelected) {
                    card.classList.add('selected');
                }
                fragment.appendChild(card);
            }
        });

        if (desktop && els.tableBody) {
            els.tableBody.appendChild(fragment);
        } else if (!desktop && els.cards) {
            els.cards.appendChild(fragment);
        }

        let selectedRow = rows.find((item) => item.symbol === state.selectedSymbol) || null;
        if (!selectedRow && rows.length > 0) {
            selectedRow = rows[0];
        }
        state.selectedSymbol = selectedRow?.symbol || null;
        highlightSelectedRow();
        const selectedRank = selectedRow ? rows.indexOf(selectedRow) + 1 : 0;
        renderDetail(selectedRow, selectedRank, payload);
    }

    return {
        clearNode,
        setRefreshState,
        setLoading,
        setEmptyState,
        renderSnapshotSummary,
        renderSummary,
        renderDetail,
        renderRows,
        highlightSelectedRow,
    };
}

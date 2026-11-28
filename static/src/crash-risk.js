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
        detailStage: document.getElementById('crash-risk-detail-stage'),
        detailScore: document.getElementById('crash-risk-detail-score'),
        detailDriversCount: document.getElementById('crash-risk-detail-drivers-count'),
        detailSourcePill: document.getElementById('crash-risk-detail-source-pill'),
        detailDrivers: document.getElementById('crash-risk-detail-drivers'),
        detailComponents: document.getElementById('crash-risk-detail-components'),
        detailSource: document.getElementById('crash-risk-detail-source'),
        detailAsOf: document.getElementById('crash-risk-detail-asof'),
    };

    const componentLabels = {
        oi_divergence: 'OI Divergence',
        price_extension: 'Price Extension',
        momentum_fade: 'Momentum Fade',
        support_fragility: 'Support Fragility',
        trigger_confirmation: 'Trigger Confirm',
    };
    const componentOrder = Object.keys(componentLabels);

    const state = {
        payload: null,
        selectedSymbol: null,
        loading: false,
    };
    const emptyMessages = {
        empty: {
            title: '暂无风险数据',
            body: '点击“手动刷新”加载最新排行榜数据。',
        },
        error: {
            title: '风险数据加载失败',
            body: '请稍后重试。',
        },
    };

    function formatInteger(value) {
        const num = Number(value);
        if (!Number.isFinite(num)) return '--';
        return new Intl.NumberFormat(undefined, {maximumFractionDigits: 0}).format(Math.round(num));
    }

    function formatScore(value) {
        if (value === null || value === undefined) return '--';
        const num = Number(value);
        if (!Number.isFinite(num)) return '--';
        return `${Math.round(num)}`;
    }

    function formatStage(stage) {
        return stage || '观察';
    }

    function formatText(value, fallback = '--') {
        if (value === null || value === undefined || value === '') return fallback;
        return String(value);
    }

    function escapeHtml(value) {
        return window.escapeHtml(formatText(value));
    }

    function stageClass(stage) {
        if (stage === '高危') return 'high';
        if (stage === '警惕' || stage === '数据不足') return 'warn';
        return 'watch';
    }

    function scoreClass(score) {
        if (score === null || score === undefined) return 'warn';
        const num = Number(score);
        if (!Number.isFinite(num)) return 'watch';
        if (num >= 70) return 'high';
        if (num >= 40) return 'warn';
        return 'watch';
    }

    function setRefreshState(text, tone = 'watch') {
        if (!els.refreshState) return;
        clearNode(els.refreshState);
        const dot = document.createElement('span');
        dot.className = 'status-dot';
        dot.setAttribute('aria-hidden', 'true');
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
            els.refreshBtn.textContent = loading ? '刷新中...' : '手动刷新';
        }
    }

    function renderSnapshotSummary(payload) {
        const source = payload?.source_snapshot || null;
        if (els.asOf) {
            els.asOf.textContent = `As of: ${formatText(payload?.as_of)}`;
        }
        if (els.source) {
            els.source.textContent = source
                ? `Source: ${formatText(source.source)} · snapshot ${formatText(source.snapshot_date)}`
                : 'Source: --';
        }
        if (els.window) {
            els.window.textContent = source && source.window_start_utc
                ? `Window start UTC: ${source.window_start_utc}`
                : 'Window: --';
        }
    }

    function renderSummary(payload) {
        const summary = payload?.summary || {};
        if (els.summaryTotal) els.summaryTotal.textContent = formatInteger(summary.total);
        if (els.summaryHigh) els.summaryHigh.textContent = formatInteger(summary.high_risk);
        if (els.summaryWarning) els.summaryWarning.textContent = formatInteger(summary.warning);
        if (els.summaryWatch) els.summaryWatch.textContent = formatInteger(summary.watch);
    }

    function clearNode(node) {
        if (!node) return;
        while (node.firstChild) node.removeChild(node.firstChild);
    }

    function renderDetail(row, rank, payload) {
        clearNode(els.detailDrivers);
        clearNode(els.detailComponents);
        clearNode(els.detailSource);

        if (!row) {
            if (els.detailRank) els.detailRank.textContent = 'Rank --';
            if (els.detailTitle) els.detailTitle.textContent = '选择榜单中的标的';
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
            if (source?.snapshot_time) lines.push(`snapshot_time: ${source.snapshot_time}`);
            if (source?.snapshot_date) lines.push(`snapshot_date: ${source.snapshot_date}`);
            if (source?.window_start_utc) lines.push(`window_start_utc: ${source.window_start_utc}`);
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

        componentOrder.forEach((key) => {
            const rawValue = componentScores[key];
            const chip = document.createElement('span');
            chip.className = 'component-chip';
            chip.textContent = `${componentLabels[key] || key}: ${formatScore(rawValue)}`;
            els.detailComponents.appendChild(chip);
        });

        if (source) {
            const sourceRows = [
                ['source', source.source],
                ['snapshot_date', source.snapshot_date],
                ['snapshot_time', source.snapshot_time],
                ['window_start_utc', source.window_start_utc],
            ];
            sourceRows.forEach(([label, value]) => {
                const li = document.createElement('li');
                li.textContent = `${label}: ${formatText(value)}`;
                els.detailSource.appendChild(li);
            });
        } else {
            const li = document.createElement('li');
            li.textContent = 'source_snapshot 未返回。';
            els.detailSource.appendChild(li);
        }
    }

    function rowRankClass(row) {
        return scoreClass(row?.risk_score);
    }

    function isDesktopViewport() {
        return typeof window.isDesktopViewport === 'function'
            ? window.isDesktopViewport()
            : window.innerWidth >= 768;
    }

    function selectCrashRiskRow(row, rank, payload) {
        state.selectedSymbol = row.symbol || null;
        highlightSelectedRow();
        renderDetail(row, rank, payload);
    }

    function summarizeFactors(componentScores) {
        const entries = componentOrder
            .filter((key) => Object.prototype.hasOwnProperty.call(componentScores || {}, key))
            .map((key) => ({
                key,
                label: componentLabels[key] || key,
                val: Number(componentScores[key]) || 0,
            }));
        if (!entries.length) return '<span class="text-xs muted-copy">--</span>';
        const active = entries.filter((item) => item.val > 0).sort((a, b) => b.val - a.val);
        if (!active.length) {
            return `<span class="text-xs muted-copy">0/${entries.length} 触发</span>`;
        }
        const top = active[0];
        return `<div class="text-xs font-mono"><span class="font-bold">${active.length}/${entries.length} 触发</span><div class="text-[11px] muted-copy mt-0.5">Top: ${escapeHtml(top.label)} (${formatScore(top.val)})</div></div>`;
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
        }

        const desktop = isDesktopViewport();
        const fragment = document.createDocumentFragment();

        rows.forEach((row, index) => {
            const rawDrivers = Array.isArray(row.drivers) ? row.drivers : [];
            const visibleDrivers = rawDrivers.slice(0, 2);
            const extraDriversCount = Math.max(0, rawDrivers.length - visibleDrivers.length);
            const driversHtml = visibleDrivers.length
                ? `${visibleDrivers.map((driver) => `<span class="driver-chip">${escapeHtml(driver)}</span>`).join('')}${extraDriversCount > 0 ? `<span class="component-chip">+${extraDriversCount}</span>` : ''}`
                : '<span class="driver-chip">No major driver</span>';
            const factorSummaryHtml = summarizeFactors(row.component_scores);

            if (desktop && els.tableBody) {
                const tr = document.createElement('tr');
                tr.dataset.symbol = row.symbol || '';
                tr.tabIndex = 0;
                tr.innerHTML = `
                    <td class="font-mono">${index + 1}</td>
                    <td class="symbol-cell">${escapeHtml(row.symbol)}</td>
                    <td><span class="score-pill ${rowRankClass(row)}">${formatScore(row.risk_score)}</span></td>
                    <td><span class="stage-pill ${stageClass(row.stage)}">${escapeHtml(formatStage(row.stage))}</span></td>
                    <td>
                        <div class="driver-list">${driversHtml}</div>
                    </td>
                    <td>
                        ${factorSummaryHtml}
                    </td>
                `;

                tr.addEventListener('click', () => selectCrashRiskRow(row, index + 1, payload));
                tr.addEventListener('keydown', (event) => {
                    if (event.key === 'Enter' || event.key === ' ') {
                        event.preventDefault();
                        tr.click();
                    }
                });

                if (row.symbol && row.symbol === state.selectedSymbol) {
                    tr.classList.add('selected');
                }
                fragment.appendChild(tr);
            } else if (!desktop && els.cards) {
                const card = document.createElement('div');
                card.className = 'mobile-row cursor-pointer';
                card.dataset.symbol = row.symbol || '';
                card.tabIndex = 0;
                card.innerHTML = `
                    <div class="flex justify-between items-center gap-2 mb-2">
                        <div class="flex items-center gap-2">
                            <span class="font-mono text-xs">#${index + 1}</span>
                            <span class="symbol-cell text-base">${escapeHtml(row.symbol)}</span>
                        </div>
                        <div class="flex items-center gap-2">
                            <span class="score-pill ${rowRankClass(row)}">${formatScore(row.risk_score)}</span>
                            <span class="stage-pill ${stageClass(row.stage)}">${escapeHtml(formatStage(row.stage))}</span>
                        </div>
                    </div>
                    <div class="driver-list mt-2">${driversHtml}</div>
                    <div class="mt-2">${factorSummaryHtml}</div>
                `;

                card.addEventListener('click', () => selectCrashRiskRow(row, index + 1, payload));
                card.addEventListener('keydown', (event) => {
                    if (event.key === 'Enter' || event.key === ' ') {
                        event.preventDefault();
                        card.click();
                    }
                });

                if (row.symbol && row.symbol === state.selectedSymbol) {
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

    function highlightSelectedRow() {
        if (els.tableBody) {
            Array.from(els.tableBody.querySelectorAll('tr')).forEach((tr) => {
                tr.classList.toggle('selected', tr.dataset.symbol === state.selectedSymbol);
            });
        }
        if (els.cards) {
            Array.from(els.cards.querySelectorAll('[data-symbol]')).forEach((card) => {
                card.classList.toggle('selected', card.dataset.symbol === state.selectedSymbol);
            });
        }
    }

    function setEmptyState(kind = 'empty') {
        const message = emptyMessages[kind] || emptyMessages.empty;
        if (els.emptyStateTitle) els.emptyStateTitle.textContent = message.title;
        if (els.emptyStateBody) els.emptyStateBody.textContent = message.body;
    }

    async function fetchCrashRisk(url, options = {}) {
        const fetchFn = (options.method === 'POST' || options.admin) ? adminFetch : fetch;
        const response = await fetchFn(url, {
            credentials: 'same-origin',
            ...options,
            method: options.method || 'GET',
        });
        if (!response.ok) {
            throw new Error(`Request failed: ${response.status}`);
        }
        return response.json();
    }

    async function loadCrashRisk(url = '/api/crash-risk', options = {}) {
        setLoading(true);
        setRefreshState('Loading', 'warn');
        try {
            const payload = await fetchCrashRisk(url, options);
            state.payload = payload;
            renderSnapshotSummary(payload);
            renderSummary(payload);
            renderRows(payload);
            if (typeof window.updateLastUpdated === 'function') {
                window.updateLastUpdated();
            }
            setRefreshState(payload.status === 'partial' ? '数据不足（未保存）' : 'Ready', payload.status === 'partial' ? 'warn' : 'watch');
            return payload;
        } catch (error) {
            console.error('Failed to load crash risk data', error);
            state.payload = null;
            state.selectedSymbol = null;
            setRefreshState('Load failed', 'high');
            renderSnapshotSummary(null);
            renderSummary(null);
            if (els.tableShell) {
                els.tableShell.classList.add('hidden');
            }
            if (els.emptyState) {
                els.emptyState.classList.remove('hidden');
                setEmptyState('error');
            }
            clearNode(els.tableBody);
            clearNode(els.cards);
            renderDetail(null, 0, null);
            throw error;
        } finally {
            setLoading(false);
        }
    }

    async function refreshCrashRisk() {
        try {
            setRefreshState('Refreshing', 'warn');
            const payload = await loadCrashRisk('/api/crash-risk/refresh', {method: 'POST'});
            setRefreshState(payload.status === 'partial' ? '数据不足（未保存）' : 'Updated', payload.status === 'partial' ? 'warn' : 'watch');
            return payload;
        } catch (error) {
            setRefreshState('Refresh failed', 'high');
            throw error;
        }
    }

    if (els.refreshBtn) {
        els.refreshBtn.addEventListener('click', () => {
            refreshCrashRisk().catch(() => {});
        });
    }

    if (typeof window.watchDesktopViewport === 'function') {
        window.watchDesktopViewport(() => {
            if (state.payload) {
                renderRows(state.payload);
            }
        });
    }

    setEmptyState('empty');
    loadCrashRisk().catch(() => {});
})();

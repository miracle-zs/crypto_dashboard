export function createLeaderboardFormatters({ escapeHtml, global }) {
    function parseFiniteNumber(value) {
        if (typeof global.toFiniteNumber === 'function') {
            return global.toFiniteNumber(value);
        }
        if (value === null || value === undefined || value === '') return null;
        const num = Number(value);
        return Number.isFinite(num) ? num : null;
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

    function getDrawdownClass(value) {
        const num = parseFiniteNumber(value);
        if (num === null) return 'rank-flat';
        if (num < 0) return 'rank-down';
        if (num > 0) return 'rank-up';
        return 'rank-flat';
    }

    function applyPanelVisibility(panel, isActive) {
        if (!panel) return;
        if (isActive) {
            panel.removeAttribute('hidden');
        } else {
            panel.setAttribute('hidden', 'until-found');
        }
    }

    function renderEmptyMessage(tableTarget, cardTarget, colspan, message) {
        const safeMessage = escapeHtml(message);
        if (tableTarget) {
            tableTarget.innerHTML = `<tr><td class="px-4 py-6 text-center text-muted" colspan="${colspan}">${safeMessage}</td></tr>`;
        }
        if (cardTarget) {
            cardTarget.innerHTML = `<div class="text-center text-xs text-muted py-4">${safeMessage}</div>`;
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

    return {
        parseFiniteNumber,
        formatVolume,
        formatChange,
        formatPrice,
        formatPercent,
        getDrawdownClass,
        applyPanelVisibility,
        renderEmptyMessage,
        renderSectionError,
    };
}

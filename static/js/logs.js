(function (global) {
    'use strict';

    const {
        escapeHtml,
        updateLastUpdated,
        initThemeToggle,
    } = global;

    if (global.lucide && typeof global.lucide.createIcons === 'function') {
        global.lucide.createIcons({ attrs: { 'stroke-width': 1.6 } });
    }

    function debounce(fn, wait = 250) {
        let timeout;
        return function (...args) {
            clearTimeout(timeout);
            timeout = setTimeout(() => fn.apply(this, args), wait);
        };
    }

    if (typeof initThemeToggle === 'function') {
        initThemeToggle();
    }

    let allLogs = [];
    let refreshInterval = null;
    let logsAbortController = null;
    let logsRequestSeq = 0;

    async function fetchLogs() {
        const requestSeq = ++logsRequestSeq;
        if (logsAbortController) {
            logsAbortController.abort();
        }
        logsAbortController = typeof AbortController === 'function' ? new AbortController() : null;

        try {
            const fetchOptions = logsAbortController ? { signal: logsAbortController.signal } : {};
            const res = await fetch('/api/logs?lines=500', fetchOptions);
            if (!res.ok) throw new Error(`HTTP ${res.status}`);
            const data = await res.json();
            if (requestSeq !== logsRequestSeq) return;
            allLogs = Array.isArray(data.logs) ? data.logs : [];
            renderLogs();
            if (typeof updateLastUpdated === 'function') {
                updateLastUpdated();
            }
        } catch (error) {
            if (error && error.name === 'AbortError') return;
            console.error('Error fetching logs:', error);
            const container = document.getElementById('logContainer');
            if (container && allLogs.length === 0) {
                container.innerHTML = '<div class="text-red-400 text-center py-8">Failed to load logs</div>';
            }
        }
    }

    function renderLogs() {
        const container = document.getElementById('logContainer');
        const levelFilterEl = document.getElementById('levelFilter');
        const searchInputEl = document.getElementById('searchInput');
        const logCountEl = document.getElementById('log-count');
        if (!container || !levelFilterEl || !searchInputEl) return;

        const levelFilter = levelFilterEl.value;
        const searchText = searchInputEl.value.toLowerCase();

        let filteredLogs = allLogs;

        if (levelFilter !== 'all') {
            filteredLogs = filteredLogs.filter((line) => line.includes(`| ${levelFilter}`));
        }

        if (searchText) {
            filteredLogs = filteredLogs.filter((line) => line.toLowerCase().includes(searchText));
        }

        if (logCountEl) {
            logCountEl.innerText = String(filteredLogs.length);
        }

        if (filteredLogs.length === 0) {
            container.innerHTML = '<div class="text-gray-500 text-center py-8">No logs found</div>';
            return;
        }

        const safeEscape = typeof escapeHtml === 'function' ? escapeHtml : (v) => String(v ?? '');
        const html = filteredLogs.map((line) => {
            let levelClass = 'log-info';
            if (line.includes('| ERROR')) levelClass = 'log-error';
            else if (line.includes('| WARN')) levelClass = 'log-warn';
            else if (line.includes('| DEBUG')) levelClass = 'log-debug';

            const formatted = safeEscape(line)
                .replace(/^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})/, '<span class="log-time">$1</span>')
                .replace(/\| (INFO|WARNING|WARN|ERROR|DEBUG)\b/, '| <span class="log-level">$1</span>');

            return `<div class="log-line ${levelClass} px-2 py-1">${formatted}</div>`;
        }).join('');

        container.innerHTML = html;
    }

    function toggleAutoRefresh() {
        const checkbox = document.getElementById('autoRefresh');
        const indicator = document.getElementById('refreshIndicator');
        if (!checkbox) return;

        if (refreshInterval) {
            clearInterval(refreshInterval);
            refreshInterval = null;
        }

        if (checkbox.checked && document.visibilityState !== 'hidden') {
            refreshInterval = setInterval(fetchLogs, 5000);
        }

        if (indicator) {
            if (checkbox.checked) {
                indicator.classList.add('refresh-indicator', 'bg-green-500');
                indicator.classList.remove('bg-gray-500');
            } else {
                indicator.classList.remove('refresh-indicator', 'bg-green-500');
                indicator.classList.add('bg-gray-500');
            }
        }
    }

    document.getElementById('levelFilter')?.addEventListener('change', renderLogs);
    document.getElementById('searchInput')?.addEventListener('input', debounce(renderLogs, 250));
    document.getElementById('autoRefresh')?.addEventListener('change', toggleAutoRefresh);
    document.getElementById('btn-fetch-logs')?.addEventListener('click', fetchLogs);
    document.addEventListener('visibilitychange', () => {
        if (document.visibilityState === 'visible') {
            const checkbox = document.getElementById('autoRefresh');
            if (checkbox && checkbox.checked) {
                fetchLogs();
            }
        }
        toggleAutoRefresh();
    });

    fetchLogs();
    toggleAutoRefresh();
})(window);

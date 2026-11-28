(function (global) {
    'use strict';

    const {
        escapeHtml,
        fetchJson,
        updateLastUpdated,
        initThemeToggle,
    } = global;

    const logsRoot = document.querySelector('.logs-main') || document.body;
    if (global.lucide && typeof global.lucide.createIcons === 'function') {
        global.lucide.createIcons({ nodes: [logsRoot], attrs: { 'stroke-width': 1.6 } });
    }

    function localDebounce(fn, wait = 250) {
        let timeout;
        return function (...args) {
            clearTimeout(timeout);
            timeout = setTimeout(() => fn.apply(this, args), wait);
        };
    }

    const debounce = typeof global.debounce === 'function' ? global.debounce : localDebounce;

    if (typeof initThemeToggle === 'function') {
        initThemeToggle();
    }

    let allLogs = [];
    let refreshInterval = null;
    let logsAbortController = null;
    let logsRequestSeq = 0;
    let lastRenderSignature = null;

    function computeLogsSignature(logs, levelFilter, searchText) {
        const len = logs.length;
        const firstLine = len > 0 ? logs[0] : '';
        const lastLine = len > 0 ? logs[len - 1] : '';
        return `${len}\0${firstLine}\0${lastLine}\0${levelFilter}\0${searchText}`;
    }

    function hideErrorBanner() {
        const banner = document.getElementById('logErrorBanner');
        if (!banner) return;
        banner.classList.add('hidden');
        banner.textContent = '';
    }

    function showErrorBanner(message) {
        const banner = document.getElementById('logErrorBanner');
        if (!banner) return;
        banner.textContent = '';

        const msgSpan = document.createElement('span');
        msgSpan.textContent = message;

        const retryBtn = document.createElement('button');
        retryBtn.type = 'button';
        retryBtn.className = 'px-2 py-1 rounded border border-red-400/50 text-red-300 hover:bg-red-500/20 font-mono';
        retryBtn.textContent = 'Retry';
        retryBtn.addEventListener('click', fetchLogs);

        banner.appendChild(msgSpan);
        banner.appendChild(retryBtn);
        banner.classList.remove('hidden');
    }

    function renderEmptyErrorState(container, message) {
        container.textContent = '';
        const wrapper = document.createElement('div');
        wrapper.className = 'text-red-400 text-center py-8 space-y-3';

        const msgEl = document.createElement('div');
        msgEl.textContent = message;

        const retryBtn = document.createElement('button');
        retryBtn.type = 'button';
        retryBtn.className = 'px-3 py-1 rounded border border-red-400/50 text-red-300 hover:bg-red-500/20 font-mono text-xs';
        retryBtn.textContent = 'Retry';
        retryBtn.addEventListener('click', fetchLogs);

        wrapper.appendChild(msgEl);
        wrapper.appendChild(retryBtn);
        container.appendChild(wrapper);
    }

    async function fetchLogs() {
        const requestSeq = ++logsRequestSeq;
        if (logsAbortController) {
            logsAbortController.abort();
        }
        logsAbortController = typeof AbortController === 'function' ? new AbortController() : null;

        try {
            const fetchOptions = logsAbortController ? { signal: logsAbortController.signal } : {};
            let data;
            if (typeof fetchJson === 'function') {
                data = await fetchJson('/api/logs?lines=500', fetchOptions);
            } else {
                const res = await fetch('/api/logs?lines=500', fetchOptions);
                if (!res.ok) throw new Error(`HTTP ${res.status}`);
                data = await res.json();
            }
            if (requestSeq !== logsRequestSeq) return;
            hideErrorBanner();
            allLogs = Array.isArray(data.logs) ? data.logs : [];
            renderLogs();
            if (typeof updateLastUpdated === 'function') {
                updateLastUpdated();
            }
        } catch (error) {
            if (error && error.name === 'AbortError') return;
            if (requestSeq !== logsRequestSeq) return;
            console.error('Error fetching logs:', error);
            const errMessage = `Failed to load logs${error && error.message ? ` (${error.message})` : ''}`;
            const container = document.getElementById('logContainer');
            if (allLogs.length > 0) {
                showErrorBanner(errMessage);
            } else if (container) {
                hideErrorBanner();
                lastRenderSignature = null;
                renderEmptyErrorState(container, errMessage);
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
        const signature = computeLogsSignature(allLogs, levelFilter, searchText);
        if (signature === lastRenderSignature) {
            return;
        }
        lastRenderSignature = signature;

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

        if (checkbox.checked && !document.hidden) {
            refreshInterval = setInterval(fetchLogs, 5000);
        }

        if (indicator) {
            if (checkbox.checked) {
                indicator.classList.add('bg-green-500');
                indicator.classList.remove('bg-gray-500');
            } else {
                indicator.classList.remove('bg-green-500');
                indicator.classList.add('bg-gray-500');
            }
        }
    }

    document.getElementById('levelFilter')?.addEventListener('change', renderLogs);
    document.getElementById('searchInput')?.addEventListener('input', debounce(renderLogs, 250));
    document.getElementById('autoRefresh')?.addEventListener('change', toggleAutoRefresh);
    document.getElementById('btn-fetch-logs')?.addEventListener('click', fetchLogs);
    document.addEventListener('visibilitychange', () => {
        if (!document.hidden) {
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

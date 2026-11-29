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

    const debounce = typeof global.debounce === 'function'
        ? global.debounce
        : (fn, wait = 250) => {
            let timeout;
            return function (...args) {
                clearTimeout(timeout);
                timeout = setTimeout(() => fn.apply(this, args), wait);
            };
        };

    if (typeof initThemeToggle === 'function') {
        initThemeToggle();
    }

    const LOG_LEVEL_RE = /\|\s*(INFO|WARNING|WARN|ERROR|DEBUG)\b/;
    const LOG_ENTRY_START_RE = /^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\s*\|\s*(INFO|WARNING|WARN|ERROR|DEBUG)\b/;
    const BASE_POLL_MS = 5000;
    const MAX_POLL_FAILURES = 3;
    let allLogs = [];
    let pollTimeoutId = null;
    let logsAbortController = null;
    let logsRequestSeq = 0;
    let lastRenderSignature = null;
    let consecutivePollFailures = 0;
    let autoRefreshPaused = false;

    function computeLogsSignature(logs, levelFilter, searchText) {
        const len = logs.length;
        const firstLine = len > 0 ? logs[0] : '';
        const lastLine = len > 0 ? logs[len - 1] : '';
        return `${len}\0${firstLine}\0${lastLine}\0${levelFilter}\0${searchText}`;
    }

    function normalizeLogLine(line) {
        return String(line ?? '').replace(/\r?\n$/, '');
    }

    function shouldReversePhysicalLines(lines) {
        let firstHeaderIdx = -1;
        let firstTs = null;
        let lastTs = null;
        for (let i = 0; i < lines.length; i += 1) {
            const match = lines[i].match(LOG_ENTRY_START_RE);
            if (match) {
                if (firstHeaderIdx === -1) {
                    firstHeaderIdx = i;
                    firstTs = match[1];
                }
                lastTs = match[1];
            }
        }
        if (firstHeaderIdx === -1) return false;
        if (firstHeaderIdx > 0) return true;
        if (firstTs !== null && lastTs !== null && firstTs > lastTs) {
            // Detect synthetic newest-first arrays where Traceback directly follows its header
            for (let i = 0; i < lines.length - 1; i += 1) {
                if (LOG_ENTRY_START_RE.test(lines[i]) && /^\s*Traceback\b/i.test(lines[i + 1])) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    function groupLogEntries(rawLogs) {
        const normalized = rawLogs.map(normalizeLogLine).filter((line) => line.length > 0);
        if (normalized.length === 0) return [];

        const reversedInput = shouldReversePhysicalLines(normalized);
        const ordered = reversedInput ? [...normalized].reverse() : normalized;

        const entries = [];
        let currentEntry = null;

        ordered.forEach((line) => {
            const match = line.match(LOG_ENTRY_START_RE);
            if (match) {
                currentEntry = {
                    level: match[2],
                    lines: [line],
                    text: line,
                };
                entries.push(currentEntry);
            } else if (currentEntry) {
                currentEntry.lines.push(line);
                currentEntry.text = currentEntry.lines.join('\n');
            } else {
                // Orphan continuation lines before the first header in the slice
                currentEntry = {
                    level: null,
                    lines: [line],
                    text: line,
                };
                entries.push(currentEntry);
            }
        });

        return reversedInput ? entries.reverse() : entries;
    }

    function clearPollTimer() {
        if (pollTimeoutId !== null) {
            clearTimeout(pollTimeoutId);
            pollTimeoutId = null;
        }
    }

    function updateRefreshIndicator() {
        const checkbox = document.getElementById('autoRefresh');
        const indicator = document.getElementById('refreshIndicator');
        if (!indicator) return;

        indicator.classList.remove('bg-green-500', 'bg-amber-500', 'bg-red-500', 'bg-gray-500');
        if (!checkbox || !checkbox.checked) {
            indicator.classList.add('bg-gray-500');
        } else if (autoRefreshPaused) {
            indicator.classList.add('bg-red-500');
        } else if (consecutivePollFailures > 0) {
            indicator.classList.add('bg-amber-500');
        } else {
            indicator.classList.add('bg-green-500');
        }
    }

    function scheduleNextPoll() {
        clearPollTimer();
        const checkbox = document.getElementById('autoRefresh');
        if (!checkbox || !checkbox.checked || document.hidden || autoRefreshPaused) {
            updateRefreshIndicator();
            return;
        }
        const delayMs = consecutivePollFailures > 0
            ? BASE_POLL_MS * (2 ** consecutivePollFailures)
            : BASE_POLL_MS;
        pollTimeoutId = setTimeout(() => {
            pollTimeoutId = null;
            fetchLogs({ isPoll: true });
        }, delayMs);
        updateRefreshIndicator();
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
        retryBtn.className = 'btn-retry px-2 py-1 rounded font-mono text-xs';
        retryBtn.textContent = '重试';
        retryBtn.addEventListener('click', () => fetchLogs({ manual: true }));

        banner.appendChild(msgSpan);
        banner.appendChild(retryBtn);
        banner.classList.remove('hidden');
    }

    function renderEmptyErrorState(container, message) {
        container.textContent = '';
        if (typeof global.createInlineErrorBox === 'function') {
            const box = global.createInlineErrorBox(message, '重试', () => fetchLogs({ manual: true }));
            box.className = 'inline-error-box rounded-lg text-center py-8 px-4 space-y-3';
            container.appendChild(box);
            return;
        }
        const wrapper = document.createElement('div');
        wrapper.className = 'inline-error-box rounded-lg text-center py-8 px-4 space-y-3';

        const msgEl = document.createElement('div');
        msgEl.textContent = message;

        const retryBtn = document.createElement('button');
        retryBtn.type = 'button';
        retryBtn.className = 'btn-retry px-3 py-1 rounded font-mono text-xs';
        retryBtn.textContent = '重试';
        retryBtn.addEventListener('click', () => fetchLogs({ manual: true }));

        wrapper.appendChild(msgEl);
        wrapper.appendChild(retryBtn);
        container.appendChild(wrapper);
    }

    async function fetchLogs(options = {}) {
        const { manual = false } = options;
        if (manual) {
            autoRefreshPaused = false;
            consecutivePollFailures = 0;
        }
        clearPollTimer();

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
            consecutivePollFailures = 0;
            autoRefreshPaused = false;
            hideErrorBanner();
            allLogs = Array.isArray(data.logs) ? data.logs : [];
            renderLogs();
            if (typeof updateLastUpdated === 'function') {
                updateLastUpdated();
            }
            scheduleNextPoll();
        } catch (error) {
            if (error && error.name === 'AbortError' && requestSeq !== logsRequestSeq) return;
            if (requestSeq !== logsRequestSeq) return;
            console.error('Error fetching logs:', error);

            consecutivePollFailures += 1;
            if (consecutivePollFailures >= MAX_POLL_FAILURES) {
                autoRefreshPaused = true;
            }

            const baseMsg = `日志加载失败${error && error.message ? `（${error.message}）` : ''}`;
            const errMessage = autoRefreshPaused
                ? `${baseMsg} — 连续 ${MAX_POLL_FAILURES} 次失败，已暂停自动刷新`
                : baseMsg;

            const container = document.getElementById('logContainer');
            if (allLogs.length > 0) {
                showErrorBanner(errMessage);
            } else if (container) {
                hideErrorBanner();
                lastRenderSignature = null;
                renderEmptyErrorState(container, errMessage);
            }
            scheduleNextPoll();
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
        const clearBtn = document.getElementById('btn-clear-logs-filter');
        if (clearBtn) {
            clearBtn.classList.toggle('hidden', levelFilter === 'all' && searchText === '');
        }
        const signature = computeLogsSignature(allLogs, levelFilter, searchText);
        if (signature === lastRenderSignature) {
            return;
        }
        lastRenderSignature = signature;

        let filteredEntries = groupLogEntries(allLogs);

        if (levelFilter !== 'all') {
            filteredEntries = filteredEntries.filter((entry) => {
                if (!entry.level) return false;
                if (levelFilter === 'WARN') {
                    return entry.level === 'WARN' || entry.level === 'WARNING';
                }
                return entry.level === levelFilter;
            });
        }

        if (searchText) {
            filteredEntries = filteredEntries.filter((entry) => entry.text.toLowerCase().includes(searchText));
        }

        const totalLines = filteredEntries.reduce((sum, entry) => sum + entry.lines.length, 0);
        if (logCountEl) {
            logCountEl.innerText = String(totalLines);
        }

        if (filteredEntries.length === 0) {
            container.innerHTML = '<div class="text-muted text-center py-8">暂无匹配的日志</div>';
            return;
        }

        const safeEscape = typeof escapeHtml === 'function' ? escapeHtml : (v) => String(v ?? '');
        const html = filteredEntries.map((entry) => {
            let levelClass = 'log-info';
            const level = entry.level || (entry.text.match(LOG_LEVEL_RE)?.[1] ?? null);
            if (level === 'ERROR') levelClass = 'log-error';
            else if (level === 'WARN' || level === 'WARNING') levelClass = 'log-warn';
            else if (level === 'DEBUG') levelClass = 'log-debug';

            const [headerLine, ...continuationLines] = entry.lines;
            const formattedHeader = safeEscape(headerLine)
                .replace(/^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})/, '<span class="log-time">$1</span>')
                .replace(/\| (INFO|WARNING|WARN|ERROR|DEBUG)\b/, '| <span class="log-level">$1</span>');
            const formattedCont = continuationLines.length
                ? continuationLines
                    .map((line) => `<div class="whitespace-pre-wrap">${safeEscape(line)}</div>`)
                    .join('')
                : '';

            return `<div class="log-line ${levelClass} px-2 py-1">${formattedHeader}${formattedCont}</div>`;
        }).join('');

        container.innerHTML = html;
        if (document.getElementById('autoScrollLogs')?.checked) {
            container.scrollTop = 0;
        }
    }

    function toggleAutoRefresh() {
        const checkbox = document.getElementById('autoRefresh');
        if (!checkbox) return;

        if (checkbox.checked) {
            if (autoRefreshPaused) {
                autoRefreshPaused = false;
                consecutivePollFailures = 0;
            }
            scheduleNextPoll();
        } else {
            clearPollTimer();
            updateRefreshIndicator();
        }
    }

    document.getElementById('levelFilter')?.addEventListener('change', renderLogs);
    document.getElementById('searchInput')?.addEventListener('input', debounce(renderLogs, 250));
    document.getElementById('btn-clear-logs-filter')?.addEventListener('click', () => {
        const levelFilterEl = document.getElementById('levelFilter');
        const searchInputEl = document.getElementById('searchInput');
        if (levelFilterEl) levelFilterEl.value = 'all';
        if (searchInputEl) searchInputEl.value = '';
        renderLogs();
    });
    document.getElementById('autoScrollLogs')?.addEventListener('change', () => {
        const container = document.getElementById('logContainer');
        if (container && document.getElementById('autoScrollLogs')?.checked) {
            container.scrollTop = 0;
        }
    });
    document.getElementById('autoRefresh')?.addEventListener('change', () => {
        const checkbox = document.getElementById('autoRefresh');
        if (checkbox && checkbox.checked && autoRefreshPaused) {
            fetchLogs({ manual: true });
            return;
        }
        toggleAutoRefresh();
    });
    document.getElementById('btn-fetch-logs')?.addEventListener('click', () => fetchLogs({ manual: true }));
    document.addEventListener('visibilitychange', () => {
        if (!document.hidden) {
            const checkbox = document.getElementById('autoRefresh');
            if (checkbox && checkbox.checked && !autoRefreshPaused) {
                fetchLogs();
            }
        }
        toggleAutoRefresh();
    });

    fetchLogs();
    toggleAutoRefresh();
})(window);

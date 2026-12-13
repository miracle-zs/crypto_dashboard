(function (global) {
    const usdFormatters = new Map();

    function getUsdFormatter(decimals) {
        if (!usdFormatters.has(decimals)) {
            usdFormatters.set(decimals, new Intl.NumberFormat('en-US', {
                style: 'currency',
                currency: 'USD',
                minimumFractionDigits: decimals,
                maximumFractionDigits: decimals,
            }));
        }
        return usdFormatters.get(decimals);
    }

    function formatUsd(val, decimals = 2) {
        if (val === null || val === undefined || val === '') return '--';
        const num = Number(val);
        if (!Number.isFinite(num)) return '--';
        const safeDecimals = Number.isInteger(decimals) && decimals >= 0 && decimals <= 20 ? decimals : 2;
        const normalized = Object.is(num, -0) ? 0 : num;
        return getUsdFormatter(safeDecimals).format(normalized);
    }

    function toFiniteNumber(val) {
        if (val === null || val === undefined || val === '') return null;
        const num = Number(val);
        return Number.isFinite(num) ? num : null;
    }

    function formatSignedUsd(value, decimals = 2) {
        const num = toFiniteNumber(value);
        if (num === null) return '--';
        const safeDecimals = Number.isInteger(decimals) && decimals >= 0 && decimals <= 20 ? decimals : 2;
        const factor = Math.pow(10, safeDecimals);
        const rounded = Math.round(num * factor) / factor;
        const normalized = Math.abs(rounded) === 0 ? 0 : rounded;
        const formatted = getUsdFormatter(safeDecimals).format(normalized);
        return normalized > 0 ? `+${formatted}` : formatted;
    }

    const shanghaiFormatters = new Map();

    function formatShanghaiDateTime(ms, options) {
        const numMs = toFiniteNumber(ms);
        if (numMs === null || numMs <= 0) return '--';
        const hasCustomOptions = options && typeof options === 'object' && Object.keys(options).length > 0;
        const resolvedOptions = hasCustomOptions
            ? { timeZone: 'Asia/Shanghai', ...options }
            : {
                timeZone: 'Asia/Shanghai',
                year: 'numeric',
                month: '2-digit',
                day: '2-digit',
                hour: '2-digit',
                minute: '2-digit',
                hour12: false,
            };
        const key = JSON.stringify(
            Object.keys(resolvedOptions)
                .sort()
                .map((k) => [k, resolvedOptions[k]])
        );
        if (!shanghaiFormatters.has(key)) {
            shanghaiFormatters.set(key, new Intl.DateTimeFormat('zh-CN', resolvedOptions));
        }
        return shanghaiFormatters.get(key).format(new Date(numMs));
    }

    function formatPct(val, decimals = 2, showPlus = false) {
        if (val === null || val === undefined || val === '') return '--';
        const num = Number(val);
        if (!Number.isFinite(num)) return '--';
        const safeDecimals = Number.isInteger(decimals) && decimals >= 0 && decimals <= 20 ? decimals : 2;
        const normalized = Math.abs(num) < 1e-12 ? 0 : num;
        const prefix = showPlus && normalized > 0 ? '+' : '';
        return `${prefix}${normalized.toFixed(safeDecimals)}%`;
    }

    function debounce(fn, waitMs = 150) {
        let timerId = null;
        return function debounced(...args) {
            if (timerId !== null) {
                clearTimeout(timerId);
            }
            timerId = setTimeout(() => {
                timerId = null;
                fn.apply(this, args);
            }, waitMs);
        };
    }

    function createIconsIn(rootEl) {
        if (!rootEl || typeof rootEl.querySelectorAll !== 'function') return;
        if (global.lucide && typeof global.lucide.createIcons === 'function') {
            global.lucide.createIcons({ nodes: [rootEl], attrs: { 'stroke-width': 1.6 } });
        }
    }

    function escapeHtml(value) {
        if (value === null || value === undefined) return '';
        return String(value)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    function htmlToFragment(html) {
        const tpl = document.createElement('template');
        tpl.innerHTML = html;
        const frag = document.createDocumentFragment();
        frag.appendChild(tpl.content);
        return frag;
    }

    function createInlineErrorBox(message, retryLabel = '重试', onRetry = null) {
        const box = document.createElement('div');
        box.className = 'inline-error-box flex items-center justify-between gap-3 rounded-lg px-3.5 py-2.5 text-xs';
        box.setAttribute('role', 'alert');

        const msgSpan = document.createElement('span');
        msgSpan.textContent = String(message ?? '');
        box.appendChild(msgSpan);

        if (typeof onRetry === 'function') {
            const retryBtn = document.createElement('button');
            retryBtn.type = 'button';
            retryBtn.className = 'btn-retry shrink-0 rounded-md px-2.5 py-1 text-xs font-semibold';
            retryBtn.textContent = retryLabel || '重试';
            retryBtn.addEventListener('click', onRetry);
            box.appendChild(retryBtn);
        }
        return box;
    }

    function isDesktopViewport() {
        return typeof global.matchMedia === 'function'
            ? global.matchMedia('(min-width: 768px)').matches
            : Number(global.innerWidth || 0) >= 768;
    }

    function watchDesktopViewport(onChange) {
        if (typeof global.matchMedia !== 'function' || typeof onChange !== 'function') {
            return () => {};
        }
        const desktopMq = global.matchMedia('(min-width: 768px)');
        let disposed = false;
        const handler = debounce(() => {
            if (!disposed) {
                onChange(desktopMq.matches);
            }
        }, 100);
        if (typeof desktopMq.addEventListener === 'function') {
            desktopMq.addEventListener('change', handler);
        } else if (typeof desktopMq.addListener === 'function') {
            desktopMq.addListener(handler);
        }
        return function dispose() {
            disposed = true;
            if (typeof desktopMq.removeEventListener === 'function') {
                desktopMq.removeEventListener('change', handler);
            } else if (typeof desktopMq.removeListener === 'function') {
                desktopMq.removeListener(handler);
            }
        };
    }

    function setupTablistKeyboard(tablistEl, onSelect) {
        if (!tablistEl || typeof tablistEl.querySelectorAll !== 'function') return;
        const tabs = Array.from(tablistEl.querySelectorAll('[role="tab"]'));
        if (!tabs.length) return;

        function syncTabindex() {
            tabs.forEach((tab) => {
                const selected = tab.getAttribute('aria-selected') === 'true';
                tab.setAttribute('tabindex', selected ? '0' : '-1');
            });
        }

        syncTabindex();
        tablistEl.addEventListener('keydown', (event) => {
            const currentIdx = tabs.indexOf(event.target);
            if (currentIdx === -1) return;
            let nextIdx = null;
            if (event.key === 'ArrowRight' || event.key === 'ArrowDown') {
                nextIdx = (currentIdx + 1) % tabs.length;
            } else if (event.key === 'ArrowLeft' || event.key === 'ArrowUp') {
                nextIdx = (currentIdx - 1 + tabs.length) % tabs.length;
            } else if (event.key === 'Home') {
                nextIdx = 0;
            } else if (event.key === 'End') {
                nextIdx = tabs.length - 1;
            }
            if (nextIdx === null) return;
            event.preventDefault();
            const targetTab = tabs[nextIdx];
            if (typeof onSelect === 'function') {
                onSelect(targetTab);
            } else {
                targetTab.click();
            }
            syncTabindex();
            targetTab.focus();
        });

        return syncTabindex;
    }

    function showConfirmDialog(options = {}) {
        const titleText = String(options.title || '确认操作');
        const messageText = String(options.message || '确定要执行此操作吗？');
        const confirmText = String(options.confirmText || '确认');
        const cancelText = String(options.cancelText || '取消');
        const danger = Boolean(options.danger);

        if (typeof document.createElement !== 'function' || !document.body) {
            return Promise.resolve(typeof global.confirm === 'function' ? global.confirm(messageText) : false);
        }

        const testDialog = document.createElement('dialog');
        if (typeof testDialog.showModal !== 'function') {
            return Promise.resolve(typeof global.confirm === 'function' ? global.confirm(messageText) : false);
        }

        const prevActive = document.activeElement;
        const dialog = testDialog;
        dialog.className = 'cyber-panel app-modal rounded-xl p-6 w-96 max-w-[calc(100vw-2rem)] m-auto';
        dialog.setAttribute('aria-modal', 'true');
        dialog.setAttribute('aria-labelledby', 'confirm-dialog-title');

        const titleEl = document.createElement('h2');
        titleEl.id = 'confirm-dialog-title';
        titleEl.className = 'text-base font-bold mb-2';
        titleEl.textContent = titleText;

        const msgEl = document.createElement('p');
        msgEl.className = 'text-sm muted-copy mb-5';
        msgEl.textContent = messageText;

        const actions = document.createElement('div');
        actions.className = 'flex gap-3 justify-end';

        const cancelBtn = document.createElement('button');
        cancelBtn.type = 'button';
        cancelBtn.className = 'trade-page-btn rounded-lg px-4 py-2 text-xs';
        cancelBtn.textContent = cancelText;

        const okBtn = document.createElement('button');
        okBtn.type = 'button';
        okBtn.className = danger
            ? 'btn-danger rounded-lg px-4 py-2 text-xs font-bold transition-colors'
            : 'btn-primary rounded-lg px-4 py-2 text-xs font-bold transition-colors';
        okBtn.textContent = confirmText;

        actions.appendChild(cancelBtn);
        actions.appendChild(okBtn);
        dialog.appendChild(titleEl);
        dialog.appendChild(msgEl);
        dialog.appendChild(actions);
        document.body.appendChild(dialog);

        return new Promise((resolve) => {
            let settled = false;
            const finish = (accepted) => {
                if (settled) return;
                settled = true;
                if (dialog.open) dialog.close();
                dialog.remove();
                if (prevActive && typeof prevActive.focus === 'function' && prevActive.isConnected) {
                    prevActive.focus();
                }
                resolve(accepted);
            };
            cancelBtn.addEventListener('click', () => finish(false));
            okBtn.addEventListener('click', () => finish(true));
            dialog.addEventListener('cancel', (e) => {
                e.preventDefault();
                finish(false);
            });
            dialog.addEventListener('click', (e) => {
                if (e.target === dialog) finish(false);
            });
            dialog.showModal();
            cancelBtn.focus();
        });
    }

    function showTokenDialog() {
        if (typeof document.createElement !== 'function' || !document.body) {
            const entered = typeof global.prompt === 'function' ? global.prompt('请输入管理员 Token') : '';
            return Promise.resolve(entered ? entered.trim() : '');
        }
        const testDialog = document.createElement('dialog');
        if (typeof testDialog.showModal !== 'function') {
            const entered = typeof global.prompt === 'function' ? global.prompt('请输入管理员 Token') : '';
            return Promise.resolve(entered ? entered.trim() : '');
        }

        const prevActive = document.activeElement;
        const dialog = testDialog;
        dialog.className = 'cyber-panel app-modal rounded-xl p-6 w-96 max-w-[calc(100vw-2rem)] m-auto';
        dialog.setAttribute('aria-modal', 'true');
        dialog.setAttribute('aria-labelledby', 'admin-token-dialog-title');

        const form = document.createElement('form');
        form.method = 'dialog';
        form.noValidate = true;

        const titleEl = document.createElement('h2');
        titleEl.id = 'admin-token-dialog-title';
        titleEl.className = 'text-base font-bold mb-2';
        titleEl.textContent = '管理员认证';

        const descEl = document.createElement('p');
        descEl.id = 'admin-token-modal-desc';
        descEl.className = 'text-xs muted-copy mb-4';
        descEl.textContent = '此写操作需要输入管理员 Token，仅缓存在当前标签页会话中。';

        const fieldWrap = document.createElement('div');
        fieldWrap.className = 'mb-4';

        const labelEl = document.createElement('label');
        labelEl.htmlFor = 'admin-token-modal-input';
        labelEl.className = 'block text-xs font-bold text-ink mb-1.5';
        labelEl.textContent = '管理员 Token';

        const inputEl = document.createElement('input');
        inputEl.id = 'admin-token-modal-input';
        inputEl.type = 'password';
        inputEl.required = true;
        inputEl.autocomplete = 'current-password';
        inputEl.placeholder = '输入后端配置的 ADMIN_TOKEN';
        inputEl.setAttribute('aria-invalid', 'false');
        inputEl.setAttribute('aria-describedby', 'admin-token-modal-desc');
        inputEl.className = 'w-full px-3 py-2.5 rounded-lg border-2 font-mono text-sm app-input';

        const errorEl = document.createElement('p');
        errorEl.id = 'admin-token-modal-error';
        errorEl.className = 'form-field-error hidden';
        errorEl.setAttribute('role', 'alert');

        fieldWrap.appendChild(labelEl);
        fieldWrap.appendChild(inputEl);
        fieldWrap.appendChild(errorEl);

        const actions = document.createElement('div');
        actions.className = 'flex gap-3 justify-end';

        const cancelBtn = document.createElement('button');
        cancelBtn.type = 'button';
        cancelBtn.className = 'trade-page-btn rounded-lg px-4 py-2 text-xs';
        cancelBtn.textContent = '取消';

        const submitBtn = document.createElement('button');
        submitBtn.type = 'submit';
        submitBtn.className = 'btn-primary rounded-lg px-4 py-2 text-xs font-bold transition-colors';
        submitBtn.textContent = '验证并继续';

        actions.appendChild(cancelBtn);
        actions.appendChild(submitBtn);
        form.appendChild(titleEl);
        form.appendChild(descEl);
        form.appendChild(fieldWrap);
        form.appendChild(actions);
        dialog.appendChild(form);
        document.body.appendChild(dialog);

        const setTokenError = (message) => {
            if (!message) {
                errorEl.textContent = '';
                errorEl.classList.add('hidden');
                inputEl.classList.remove('is-invalid');
                inputEl.setAttribute('aria-invalid', 'false');
                inputEl.setAttribute('aria-describedby', 'admin-token-modal-desc');
                return;
            }
            errorEl.textContent = message;
            errorEl.classList.remove('hidden');
            inputEl.classList.add('is-invalid');
            inputEl.setAttribute('aria-invalid', 'true');
            inputEl.setAttribute('aria-describedby', 'admin-token-modal-desc admin-token-modal-error');
        };

        return new Promise((resolve) => {
            let settled = false;
            const finish = (val) => {
                if (settled) return;
                settled = true;
                if (dialog.open) dialog.close();
                dialog.remove();
                if (prevActive && typeof prevActive.focus === 'function' && prevActive.isConnected) {
                    prevActive.focus();
                }
                resolve(val ? String(val).trim() : '');
            };
            cancelBtn.addEventListener('click', () => finish(''));
            inputEl.addEventListener('input', () => {
                if (String(inputEl.value || '').trim()) {
                    setTokenError('');
                }
            });
            form.addEventListener('submit', (e) => {
                e.preventDefault();
                const trimmed = String(inputEl.value || '').trim();
                if (!trimmed) {
                    setTokenError('请输入管理员 Token，不能为空');
                    inputEl.focus();
                    return;
                }
                finish(trimmed);
            });
            dialog.addEventListener('cancel', (e) => {
                e.preventDefault();
                finish('');
            });
            dialog.addEventListener('click', (e) => {
                if (e.target === dialog) finish('');
            });
            dialog.showModal();
            inputEl.focus();
        });
    }

    let adminTokenPromptPromise = null;

    function safeSessionGet(key) {
        try {
            return global.sessionStorage ? (global.sessionStorage.getItem(key) || '') : '';
        } catch (_err) {
            return '';
        }
    }

    function safeSessionSet(key, value) {
        try {
            if (global.sessionStorage) {
                global.sessionStorage.setItem(key, value);
            }
        } catch (_err) {
            // Ignore storage errors in restricted privacy contexts
        }
    }

    function safeSessionRemove(key) {
        try {
            if (global.sessionStorage) {
                global.sessionStorage.removeItem(key);
            }
        } catch (_err) {
            // Ignore storage errors in restricted privacy contexts
        }
    }

    async function fetchJson(url, options = {}) {
        const { timeoutMs = 15000, signal: callerSignal, onResponse, ifNoneMatch, ...restOptions } = options || {};
        const controller = typeof AbortController === 'function' ? new AbortController() : null;
        let timedOut = false;
        let timeoutId = null;
        let onCallerAbort = null;

        if (controller && callerSignal) {
            if (callerSignal.aborted) {
                controller.abort(callerSignal.reason);
            } else {
                onCallerAbort = () => controller.abort(callerSignal.reason);
                callerSignal.addEventListener('abort', onCallerAbort, { once: true });
            }
        }

        if (controller && Number.isFinite(timeoutMs) && timeoutMs > 0 && !controller.signal.aborted) {
            timeoutId = setTimeout(() => {
                timedOut = true;
                controller.abort(new Error(`Request timeout after ${timeoutMs}ms`));
            }, timeoutMs);
        }

        const fetchOptions = controller ? { ...restOptions, signal: controller.signal } : restOptions;

        try {
            if (ifNoneMatch) {
                fetchOptions.headers = new Headers(fetchOptions.headers);
                fetchOptions.headers.set('If-None-Match', ifNoneMatch);
            }
            const response = await fetch(url, fetchOptions);
            if (ifNoneMatch && response.status === 304) return undefined;
            if (!response.ok) {
                let detail = '';
                const payload = await response.json().catch(() => null);
                if (payload && typeof payload === 'object') {
                    if (typeof payload.detail === 'string') {
                        detail = payload.detail;
                    } else if (Array.isArray(payload.detail)) {
                        detail = payload.detail
                            .map((item) => (item && typeof item === 'object' ? (item.msg || JSON.stringify(item)) : String(item)))
                            .join('; ');
                    } else if (typeof payload.message === 'string') {
                        detail = payload.message;
                    }
                }
                const error = new Error(detail ? `HTTP ${response.status}: ${detail}` : `HTTP ${response.status}`);
                error.status = response.status;
                if (detail) error.detail = detail;
                throw error;
            }
            if (typeof onResponse === 'function') {
                onResponse(response);
            }
            return await response.json();
        } catch (err) {
            if (timedOut) {
                const timeoutErr = new Error(`Request timeout after ${timeoutMs}ms`);
                timeoutErr.name = 'TimeoutError';
                timeoutErr.cause = err;
                throw timeoutErr;
            }
            throw err;
        } finally {
            if (timeoutId !== null) {
                clearTimeout(timeoutId);
            }
            if (callerSignal && onCallerAbort) {
                callerSignal.removeEventListener('abort', onCallerAbort);
            }
        }
    }

    async function requestAdminToken(failedToken) {
        if (adminTokenPromptPromise) {
            return adminTokenPromptPromise;
        }
        adminTokenPromptPromise = Promise.resolve()
            .then(async () => {
                const stored = safeSessionGet('dashboardAdminToken');
                if (stored && stored !== failedToken) {
                    return stored;
                }
                const nextToken = await showTokenDialog();
                if (nextToken) {
                    safeSessionSet('dashboardAdminToken', nextToken);
                } else {
                    safeSessionRemove('dashboardAdminToken');
                }
                return nextToken;
            })
            .finally(() => {
                adminTokenPromptPromise = null;
            });
        return adminTokenPromptPromise;
    }

    async function adminFetch(url, options = {}) {
        const send = (value) => {
            const headers = new Headers(options.headers || {});
            if (value) {
                headers.set('X-Admin-Token', value);
            }
            return fetch(url, {
                credentials: 'same-origin',
                ...options,
                headers
            });
        };

        const token = safeSessionGet('dashboardAdminToken');
        let response = await send(token);
        if (response.status === 401) {
            const nextToken = await requestAdminToken(token);
            if (!nextToken) {
                safeSessionRemove('dashboardAdminToken');
                return response;
            }
            response = await send(nextToken);
            if (response.status === 401) {
                if (safeSessionGet('dashboardAdminToken') === nextToken) {
                    safeSessionRemove('dashboardAdminToken');
                }
            }
        }
        return response;
    }

    function showToast(message, type = 'info') {
        const container = document.getElementById('toast-container');
        if (!container) {
            console.warn(`[${type}] ${message}`);
            return;
        }

        const toast = document.createElement('div');
        toast.className = `toast toast-${type}`;
        if (type === 'error' || type === 'warn') {
            toast.setAttribute('role', 'alert');
            toast.setAttribute('aria-live', 'assertive');
        } else {
            toast.setAttribute('role', 'status');
            toast.setAttribute('aria-live', 'polite');
        }

        let iconName = 'info';
        let iconColor = 'text-cyan-500';
        if (type === 'success') {
            iconName = 'check-circle';
            iconColor = 'text-emerald-500';
        } else if (type === 'error') {
            iconName = 'x-circle';
            iconColor = 'text-rose-500';
        } else if (type === 'warn') {
            iconName = 'alert-triangle';
            iconColor = 'text-amber-500';
        }

        const iconEl = document.createElement('i');
        iconEl.setAttribute('data-lucide', iconName);
        iconEl.setAttribute('aria-hidden', 'true');
        iconEl.className = `w-5 h-5 ${iconColor}`;

        const textSpan = document.createElement('span');
        textSpan.textContent = String(message ?? '');

        toast.appendChild(iconEl);
        toast.appendChild(textSpan);
        container.appendChild(toast);

        while (container.children && container.children.length > 5) {
            const oldest = container.children[0];
            if (!oldest) break;
            if (typeof oldest.remove === 'function') {
                oldest.remove();
            } else if (typeof container.removeChild === 'function') {
                container.removeChild(oldest);
            } else {
                break;
            }
            if (container.children[0] === oldest) break;
        }

        createIconsIn(toast);

        setTimeout(() => {
            toast.style.animation = 'toastFadeOut 0.3s forwards';
            setTimeout(() => toast.remove(), 300);
        }, 4000);
    }

    function setConnectionStatus(state = 'online', customLabel = '') {
        const normalized = state === 'degraded' || state === 'offline' ? state : 'online';
        const pill = document.getElementById('connection-status-pill');
        const textEl = document.getElementById('connection-status-text');
        const defaultLabels = {
            online: 'ONLINE',
            degraded: 'DEGRADED',
            offline: 'OFFLINE',
        };
        const label = customLabel && String(customLabel).trim() !== ''
            ? String(customLabel)
            : defaultLabels[normalized];

        if (pill) {
            pill.classList.remove('is-online', 'is-degraded', 'is-offline');
            pill.classList.add(`is-${normalized}`);
            const dot = typeof pill.querySelector === 'function' ? pill.querySelector('.status-dot') : null;
            if (dot) {
                dot.classList.remove('status-online', 'status-degraded', 'status-offline');
                dot.classList.add(`status-${normalized}`);
            }
        }
        if (textEl) {
            textEl.textContent = label;
        }
    }

    function updateLastUpdated(explicitText) {
        const el = document.getElementById('last-updated');
        if (!el) return;
        const hasExplicit = explicitText !== undefined && explicitText !== null && String(explicitText).trim() !== '';
        const ts = hasExplicit
            ? String(explicitText)
            : new Date().toLocaleString('sv-SE', { timeZone: 'Asia/Shanghai' });
        el.textContent = ts;
        if (typeof el.getAnimations === 'function') {
            el.getAnimations().forEach((anim) => anim.cancel());
        }
        el.classList.remove('update-flash');
        if (typeof global.requestAnimationFrame === 'function') {
            global.requestAnimationFrame(() => {
                el.classList.add('update-flash');
            });
        } else {
            el.classList.add('update-flash');
        }
    }

    function initThemeToggle(options = {}) {
        const buttonId = options.buttonId || 'btn-theme-toggle';
        const storageKey = options.storageKey || 'theme';
        const onChange = typeof options.onChange === 'function' ? options.onChange : null;
        const btnThemeToggle = document.getElementById(buttonId);

        function readStoredTheme() {
            try {
                const v = localStorage.getItem(storageKey);
                return v === 'dark' || v === 'light' ? v : null;
            } catch (_err) {
                return null;
            }
        }

        function getSystemPrefersDark() {
            return typeof global.matchMedia === 'function'
                && global.matchMedia('(prefers-color-scheme: dark)').matches;
        }

        function resolveTheme() {
            const stored = readStoredTheme();
            if (stored === 'dark') return { dark: true, metaValue: 'dark' };
            if (stored === 'light') return { dark: false, metaValue: 'light' };
            return { dark: getSystemPrefersDark(), metaValue: 'light dark' };
        }

        let currentState = resolveTheme();
        let isDarkMode = currentState.dark;

        function applyTheme(dark, metaValue = null, isInit = false) {
            const nextDark = Boolean(dark);
            isDarkMode = nextDark;
            const resolvedMeta = metaValue || (nextDark ? 'dark' : 'light');
            const metaColorScheme = document.querySelector('meta[name="color-scheme"]');
            if (metaColorScheme) {
                metaColorScheme.setAttribute('content', resolvedMeta);
            }
            document.documentElement.classList.toggle('dark-mode', nextDark);
            document.body.classList.toggle('dark-mode', nextDark);
            if (document.documentElement.classList.contains('light-mode') || resolvedMeta === 'light') {
                document.documentElement.classList.toggle('light-mode', !nextDark && resolvedMeta === 'light');
            }
            if (btnThemeToggle) {
                btnThemeToggle.innerHTML = nextDark
                    ? '<i data-lucide="sun" class="w-4 h-4" aria-hidden="true"></i>'
                    : '<i data-lucide="moon" class="w-4 h-4" aria-hidden="true"></i>';
                btnThemeToggle.setAttribute('aria-pressed', String(nextDark));
                btnThemeToggle.setAttribute('title', nextDark ? '切换至浅色主题' : '切换至深色主题');
                createIconsIn(btnThemeToggle);
            }
            if (onChange) {
                onChange(nextDark, { isInit });
            }
        }

        const onToggleClick = () => {
            const nextDark = !isDarkMode;
            const sysDark = getSystemPrefersDark();
            let nextMeta = 'light dark';
            try {
                if (nextDark === sysDark) {
                    localStorage.removeItem(storageKey);
                } else {
                    nextMeta = nextDark ? 'dark' : 'light';
                    localStorage.setItem(storageKey, nextMeta);
                }
            } catch (_err) {
                nextMeta = nextDark ? 'dark' : 'light';
            }
            applyTheme(nextDark, nextMeta, false);
        };

        if (btnThemeToggle) {
            btnThemeToggle.addEventListener('click', onToggleClick);
        }

        let darkMq = null;
        let onSystemChange = null;
        if (typeof global.matchMedia === 'function') {
            darkMq = global.matchMedia('(prefers-color-scheme: dark)');
            onSystemChange = () => {
                if (readStoredTheme() === null) {
                    const next = resolveTheme();
                    applyTheme(next.dark, next.metaValue, false);
                }
            };
            if (typeof darkMq.addEventListener === 'function') {
                darkMq.addEventListener('change', onSystemChange);
            } else if (typeof darkMq.addListener === 'function') {
                darkMq.addListener(onSystemChange);
            }
        }

        const onStorageChange = (event) => {
            if (event.key === storageKey) {
                const next = resolveTheme();
                applyTheme(next.dark, next.metaValue, false);
            }
        };
        if (typeof global.addEventListener === 'function') {
            global.addEventListener('storage', onStorageChange);
        }

        applyTheme(currentState.dark, currentState.metaValue, true);
        const topbarEl = typeof document.querySelector === 'function' ? document.querySelector('header.topbar') : null;
        if (topbarEl) {
            createIconsIn(topbarEl);
        }
        return {
            applyTheme: (dark) => applyTheme(dark, dark ? 'dark' : 'light', false),
            isDarkMode: () => isDarkMode,
            dispose: () => {
                if (btnThemeToggle && typeof btnThemeToggle.removeEventListener === 'function') {
                    btnThemeToggle.removeEventListener('click', onToggleClick);
                }
                if (darkMq && onSystemChange) {
                    if (typeof darkMq.removeEventListener === 'function') {
                        darkMq.removeEventListener('change', onSystemChange);
                    } else if (typeof darkMq.removeListener === 'function') {
                        darkMq.removeListener(onSystemChange);
                    }
                }
                if (typeof global.removeEventListener === 'function') {
                    global.removeEventListener('storage', onStorageChange);
                }
            },
        };
    }

    async function fetchWatchNoteSymbols() {
        try {
            const payload = await fetchJson('/api/watch-notes?limit=200', { timeoutMs: 8000 });
            const items = Array.isArray(payload?.items) ? payload.items : [];
            return new Set(
                items
                    .map((item) => String(item?.symbol || '').trim().toUpperCase())
                    .filter(Boolean)
            );
        } catch (_err) {
            return new Set();
        }
    }

    async function quickAddWatchNote(rawSymbol, triggerBtn = null) {
        const symbol = String(rawSymbol || '').trim().toUpperCase();
        if (!symbol) return { ok: false, existsToday: false };
        if (triggerBtn) {
            triggerBtn.disabled = true;
            triggerBtn.setAttribute('aria-busy', 'true');
        }
        try {
            const response = await adminFetch('/api/watch-notes', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ symbol }),
            });
            const payload = await response.json().catch(() => ({}));
            if (!response.ok) {
                const detail = payload?.detail || payload?.message || `HTTP ${response.status}`;
                throw new Error(detail);
            }
            const existsToday = Boolean(payload?.exists_today);
            if (existsToday) {
                showToast(`${symbol} 今日已在明日观察列表中`, 'warn');
            } else {
                showToast(`${symbol} 已加入明日观察`, 'success');
            }
            return { ok: true, existsToday, symbol };
        } catch (err) {
            const msg = err && err.message ? err.message : '请求失败';
            showToast(`加入观察失败: ${msg}`, 'error');
            return { ok: false, existsToday: false, symbol };
        } finally {
            if (triggerBtn && triggerBtn.isConnected) {
                triggerBtn.disabled = false;
                triggerBtn.removeAttribute('aria-busy');
            }
        }
    }

    function initHelpPopovers() {
        if (typeof document === 'undefined' || typeof document.addEventListener !== 'function') return;

        const supportsNativePopover = typeof HTMLElement !== 'undefined'
            && Object.prototype.hasOwnProperty.call(HTMLElement.prototype, 'popover');

        const syncTriggerState = (popoverEl, isOpen) => {
            if (!popoverEl || !popoverEl.id || typeof document.querySelectorAll !== 'function') return;
            const safeId = typeof CSS !== 'undefined' && typeof CSS.escape === 'function'
                ? CSS.escape(popoverEl.id)
                : popoverEl.id;
            document.querySelectorAll(`[popovertarget="${safeId}"]`).forEach((btn) => {
                btn.setAttribute('aria-expanded', String(Boolean(isOpen)));
            });
        };

        if (supportsNativePopover) {
            // `toggle` does not bubble; capture phase keeps aria-expanded synced with native light-dismiss and Escape.
            document.addEventListener('toggle', (event) => {
                const target = event.target;
                if (!target || typeof target.matches !== 'function' || !target.matches('.help-tip-popover[popover]')) {
                    return;
                }
                syncTriggerState(target, event.newState === 'open');
            }, true);
            return;
        }

        // Progressive fallback for browsers without native Popover API
        const closeAllFallbackPopovers = () => {
            document.querySelectorAll('.help-tip-popover.is-open').forEach((el) => {
                el.classList.remove('is-open');
                syncTriggerState(el, false);
            });
        };

        document.addEventListener('click', (event) => {
            const trigger = event.target && typeof event.target.closest === 'function'
                ? event.target.closest('.help-tip-btn[popovertarget]')
                : null;
            if (trigger) {
                const targetId = trigger.getAttribute('popovertarget');
                const popoverEl = targetId ? document.getElementById(targetId) : null;
                if (!popoverEl) return;
                const willOpen = !popoverEl.classList.contains('is-open');
                closeAllFallbackPopovers();
                if (willOpen) {
                    popoverEl.classList.add('is-open');
                    syncTriggerState(popoverEl, true);
                }
                return;
            }
            if (event.target && typeof event.target.closest === 'function' && event.target.closest('.help-tip-popover')) {
                return;
            }
            closeAllFallbackPopovers();
        });

        document.addEventListener('keydown', (event) => {
            if (event.key === 'Escape') {
                closeAllFallbackPopovers();
            }
        });
    }

    initHelpPopovers();

    global.toFiniteNumber = toFiniteNumber;
    global.formatUsd = formatUsd;
    global.formatSignedUsd = formatSignedUsd;
    global.formatPct = formatPct;
    global.formatShanghaiDateTime = formatShanghaiDateTime;
    global.debounce = debounce;
    global.createIconsIn = createIconsIn;
    global.escapeHtml = escapeHtml;
    global.htmlToFragment = htmlToFragment;
    global.createInlineErrorBox = createInlineErrorBox;
    global.isDesktopViewport = isDesktopViewport;
    global.watchDesktopViewport = watchDesktopViewport;
    global.setupTablistKeyboard = setupTablistKeyboard;
    global.showConfirmDialog = showConfirmDialog;
    global.fetchJson = fetchJson;
    global.adminFetch = adminFetch;
    global.fetchWatchNoteSymbols = fetchWatchNoteSymbols;
    global.quickAddWatchNote = quickAddWatchNote;
    global.showToast = showToast;
    global.setConnectionStatus = setConnectionStatus;
    global.updateLastUpdated = updateLastUpdated;
    global.initThemeToggle = initThemeToggle;
})(window);

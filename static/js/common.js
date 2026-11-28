(function (global) {
    function escapeHtml(value) {
        if (value === null || value === undefined) return '';
        return String(value)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    let adminTokenPromptPromise = null;

    async function fetchJson(url, options = {}) {
        const response = await fetch(url, options);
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
            throw error;
        }
        return response.json();
    }

    async function requestAdminToken(failedToken) {
        if (adminTokenPromptPromise) {
            return adminTokenPromptPromise;
        }
        adminTokenPromptPromise = Promise.resolve()
            .then(() => {
                const stored = sessionStorage.getItem('dashboardAdminToken') || '';
                if (stored && stored !== failedToken) {
                    return stored;
                }
                const entered = window.prompt('请输入管理员 Token');
                const nextToken = entered ? entered.trim() : '';
                if (nextToken) {
                    sessionStorage.setItem('dashboardAdminToken', nextToken);
                } else {
                    sessionStorage.removeItem('dashboardAdminToken');
                }
                return nextToken;
            })
            .finally(() => {
                adminTokenPromptPromise = null;
            });
        return adminTokenPromptPromise;
    }

    async function adminFetch(url, options = {}) {
        const send = (value) => fetch(url, {
            credentials: 'same-origin',
            ...options,
            headers: { ...(options.headers || {}), ...(value ? { 'X-Admin-Token': value } : {}) }
        });

        const token = sessionStorage.getItem('dashboardAdminToken') || '';
        let response = await send(token);
        if (response.status === 401) {
            const nextToken = await requestAdminToken(token);
            if (!nextToken) {
                sessionStorage.removeItem('dashboardAdminToken');
                return response;
            }
            response = await send(nextToken);
            if (response.status === 401) {
                if ((sessionStorage.getItem('dashboardAdminToken') || '') === nextToken) {
                    sessionStorage.removeItem('dashboardAdminToken');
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
        iconEl.className = `w-5 h-5 ${iconColor}`;

        const textSpan = document.createElement('span');
        textSpan.textContent = String(message ?? '');

        toast.appendChild(iconEl);
        toast.appendChild(textSpan);
        container.appendChild(toast);

        if (global.lucide && typeof global.lucide.createIcons === 'function') {
            global.lucide.createIcons();
        }

        setTimeout(() => {
            toast.style.animation = 'toastFadeOut 0.3s forwards';
            setTimeout(() => toast.remove(), 300);
        }, 4000);
    }

    function updateLastUpdated() {
        const el = document.getElementById('last-updated');
        if (!el) return;
        const ts = new Date().toLocaleString('sv-SE', { timeZone: 'Asia/Shanghai' });
        el.innerText = ts;
        if (typeof el.getAnimations === 'function') {
            el.getAnimations().forEach((anim) => anim.cancel());
        }
        el.classList.remove('update-flash');
        void el.offsetWidth;
        el.classList.add('update-flash');
    }

    function initThemeToggle(options = {}) {
        const buttonId = options.buttonId || 'btn-theme-toggle';
        const storageKey = options.storageKey || 'theme';
        const onChange = typeof options.onChange === 'function' ? options.onChange : null;
        const btnThemeToggle = document.getElementById(buttonId);
        let isDarkMode = localStorage.getItem(storageKey) === 'dark';

        function applyTheme(dark, isInit = false) {
            const nextDark = Boolean(dark);
            const metaColorScheme = document.querySelector('meta[name="color-scheme"]');
            if (metaColorScheme) {
                metaColorScheme.setAttribute('content', nextDark ? 'dark' : 'light');
            }
            document.documentElement.classList.toggle('dark-mode', nextDark);
            document.body.classList.toggle('dark-mode', nextDark);
            if (btnThemeToggle) {
                btnThemeToggle.innerHTML = nextDark
                    ? '<i data-lucide="sun" class="w-4 h-4"></i>'
                    : '<i data-lucide="moon" class="w-4 h-4"></i>';
            }
            if (global.lucide && typeof global.lucide.createIcons === 'function') {
                global.lucide.createIcons();
            }
            if (onChange) {
                onChange(nextDark, { isInit });
            }
        }

        if (btnThemeToggle) {
            btnThemeToggle.addEventListener('click', () => {
                isDarkMode = !isDarkMode;
                localStorage.setItem(storageKey, isDarkMode ? 'dark' : 'light');
                applyTheme(isDarkMode, false);
            });
        }

        applyTheme(isDarkMode, true);
        return {
            applyTheme: (dark) => applyTheme(dark, false),
            isDarkMode: () => isDarkMode,
        };
    }

    global.escapeHtml = escapeHtml;
    global.fetchJson = fetchJson;
    global.adminFetch = adminFetch;
    global.showToast = showToast;
    global.updateLastUpdated = updateLastUpdated;
    global.initThemeToggle = initThemeToggle;
})(window);

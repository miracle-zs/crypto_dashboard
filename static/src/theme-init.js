(function () {
    try {
        const stored = localStorage.getItem('theme');
        const prefersDark = typeof window.matchMedia === 'function'
            && window.matchMedia('(prefers-color-scheme: dark)').matches;
        const isDark = stored === 'dark' || (stored !== 'light' && prefersDark);
        const meta = document.querySelector('meta[name="color-scheme"]');

        if (stored === 'dark' || stored === 'light') {
            if (meta) meta.setAttribute('content', stored);
        } else if (meta) {
            meta.setAttribute('content', 'light dark');
        }

        if (isDark) {
            document.documentElement.classList.add('dark-mode');
        } else {
            document.documentElement.classList.remove('dark-mode');
        }
    } catch (_err) {
        // Ignore storage errors in restricted contexts
    }
})();

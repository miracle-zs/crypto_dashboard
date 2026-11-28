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

        document.documentElement.classList.toggle('dark-mode', isDark);
        document.documentElement.classList.toggle('light-mode', !isDark && stored === 'light');
    } catch (_err) {
        // Ignore storage errors in restricted contexts
    }
})();

(function (global) {
    'use strict';

    if (global.lucide && typeof global.lucide.createIcons === 'function') {
        const metricsRoot = document.querySelector('.metrics-main') || document.body;
        global.lucide.createIcons({ nodes: [metricsRoot], attrs: { 'stroke-width': 1.6 } });
    }
    if (typeof global.initThemeToggle === 'function') {
        global.initThemeToggle();
    }
    const lastUpdatedEl = document.getElementById('last-updated');
    if (lastUpdatedEl && (!lastUpdatedEl.textContent || lastUpdatedEl.textContent.trim() === '--')) {
        lastUpdatedEl.textContent = '量化准则 v1';
    }
})(window);

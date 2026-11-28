(function (global) {
    'use strict';

    if (global.lucide && typeof global.lucide.createIcons === 'function') {
        global.lucide.createIcons({ attrs: { 'stroke-width': 1.6 } });
    }
    if (typeof global.initThemeToggle === 'function') {
        global.initThemeToggle();
    }
    if (typeof global.updateLastUpdated === 'function') {
        global.updateLastUpdated();
    }
})(window);

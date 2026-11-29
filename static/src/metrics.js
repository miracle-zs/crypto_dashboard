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

    function initMetricsTocScrollspy() {
        if (typeof document.querySelectorAll !== 'function') return;
        const nav = document.querySelector('.metrics-toc');
        if (!nav || typeof nav.querySelectorAll !== 'function') return;
        const links = Array.from(nav.querySelectorAll('a[href^="#"]'));
        if (!links.length) return;

        const targets = links
            .map((link) => {
                const id = String(link.getAttribute('href') || '').slice(1);
                const el = id ? document.getElementById(id) : null;
                return el ? { id, link, el } : null;
            })
            .filter(Boolean);
        if (!targets.length) return;

        const supportsScrollTargetGroup = typeof global.CSS !== 'undefined'
            && typeof global.CSS.supports === 'function'
            && global.CSS.supports('scroll-target-group: auto');

        if (supportsScrollTargetGroup) {
            const syncAriaCurrent = () => {
                const current = nav.querySelector('a:target-current');
                links.forEach((link) => {
                    link.setAttribute('aria-current', link === current ? 'true' : 'false');
                });
            };
            syncAriaCurrent();
            if (typeof document.addEventListener === 'function') {
                document.addEventListener('scrollend', syncAriaCurrent);
            }
            return;
        }

        const setActiveId = (activeId) => {
            links.forEach((link) => {
                const isActive = link.getAttribute('href') === `#${activeId}`;
                link.classList.toggle('target-current', isActive);
                link.setAttribute('aria-current', isActive ? 'true' : 'false');
            });
        };

        setActiveId(targets[0].id);

        if (typeof global.IntersectionObserver === 'function') {
            const observer = new global.IntersectionObserver((entries) => {
                const visible = entries
                    .filter((entry) => entry.isIntersecting)
                    .sort((a, b) => a.boundingClientRect.top - b.boundingClientRect.top);
                if (visible.length > 0 && visible[0].target?.id) {
                    setActiveId(visible[0].target.id);
                }
            }, { rootMargin: '-18% 0px -68% 0px', threshold: 0 });
            targets.forEach((item) => observer.observe(item.el));
        }
    }

    initMetricsTocScrollspy();
})(window);

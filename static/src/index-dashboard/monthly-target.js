export function createMonthlyTargetController({
    fetchJson,
    adminFetch,
    showToast,
    formatUsd,
    formatPct,
    toFiniteNumber,
    createInlineErrorBox,
}) {
    let monthlyProgressRequestSeq = 0;
    let monthlyProgressAbortController = null;
    let lastModalTriggerEl = null;
    let targetInputDirty = false;
    let targetModalOpenSeq = 0;
    let isSavingTarget = false;

    function setMonthlyProgressError(message) {
        const errEl = document.getElementById('monthly-progress-error');
        if (!errEl) return;
        if (!message) {
            errEl.replaceChildren();
            errEl.classList.add('hidden');
            return;
        }
        errEl.replaceChildren(createInlineErrorBox(message, '重试', () => fetchMonthlyProgress()));
        errEl.classList.remove('hidden');
    }

    function showMonthlyProgressError(message) {
        const currentEl = document.getElementById('monthly-current');
        const targetEl = document.getElementById('monthly-target');
        const progressBar = document.getElementById('monthly-progress-bar');
        const progressPct = document.getElementById('monthly-progress-pct');
        const remainingEl = document.getElementById('monthly-remaining');
        if (currentEl) {
            currentEl.textContent = '--';
            currentEl.className = 'text-l2 font-bold text-muted font-mono tabular-nums';
        }
        if (targetEl) targetEl.textContent = '--';
        if (progressBar) {
            progressBar.style.width = '0%';
            progressBar.setAttribute('aria-valuenow', '0');
        }
        if (progressPct) {
            progressPct.textContent = '--';
            progressPct.className = 'text-muted font-bold font-mono tabular-nums';
        }
        if (remainingEl) remainingEl.textContent = '--';
        setMonthlyProgressError(message);
    }

    function updateMonthlyProgress(data) {
        if (!data || typeof data !== 'object') return;
        const currentEl = document.getElementById('monthly-current');
        const targetEl = document.getElementById('monthly-target');
        const progressBar = document.getElementById('monthly-progress-bar');
        const progressPct = document.getElementById('monthly-progress-pct');
        const remainingEl = document.getElementById('monthly-remaining');
        if (!currentEl || !targetEl || !progressBar || !progressPct || !remainingEl) return;

        setMonthlyProgressError(null);

        const current = toFiniteNumber(data.current, 0);
        const target = toFiniteNumber(data.target, 0);
        const progress = Math.min(Math.max(toFiniteNumber(data.progress, 0), 0), 100);
        const remaining = Math.max(target - current, 0);

        currentEl.textContent = formatUsd(current, 0);
        currentEl.className = `text-l2 font-bold font-mono tabular-nums ${current >= 0 ? 'text-pos' : 'text-neg'}`;

        targetEl.textContent = formatUsd(target, 0);
        progressBar.style.width = `${progress}%`;
        progressBar.setAttribute('aria-valuenow', progress.toFixed(1));
        progressPct.textContent = formatPct(progress, 1);
        progressPct.className = progress >= 100
            ? 'text-warn-tone font-bold font-mono tabular-nums'
            : 'text-pos font-bold font-mono tabular-nums';
        remainingEl.textContent = formatUsd(remaining, 0);

        if (progress >= 100) {
            progressBar.style.background = 'var(--accent)';
        } else if (progress >= 75) {
            progressBar.style.background = 'var(--success)';
        } else if (progress >= 50) {
            progressBar.style.background = 'var(--blue-text)';
        } else {
            progressBar.style.background = 'var(--muted)';
        }
    }

    async function fetchMonthlyProgress(options = {}) {
        const requestSeq = ++monthlyProgressRequestSeq;
        if (monthlyProgressAbortController) {
            monthlyProgressAbortController.abort();
        }
        const controller = typeof AbortController === 'function' ? new AbortController() : null;
        monthlyProgressAbortController = controller;

        if (options.signal && controller) {
            if (options.signal.aborted) {
                controller.abort();
                return;
            }
            options.signal.addEventListener('abort', () => controller.abort(), { once: true });
        }

        try {
            const fetchOptions = controller ? { signal: controller.signal } : {};
            const data = await fetchJson('/api/monthly-progress', fetchOptions);
            if (requestSeq !== monthlyProgressRequestSeq) return;
            updateMonthlyProgress(data);
        } catch (error) {
            if (error && error.name === 'AbortError') return;
            if (requestSeq !== monthlyProgressRequestSeq) return;
            console.error('Error fetching monthly progress:', error);
            showMonthlyProgressError('月度目标加载失败');
        }
    }

    function restoreTargetModalFocus() {
        const focusTarget = (lastModalTriggerEl && lastModalTriggerEl.isConnected)
            ? lastModalTriggerEl
            : document.getElementById('btn-open-target-modal');
        lastModalTriggerEl = null;
        if (focusTarget && typeof focusTarget.focus === 'function') {
            focusTarget.focus();
        }
    }

    function closeTargetModal() {
        const modal = document.getElementById('targetModal');
        if (modal) {
            if (typeof modal.close === 'function') {
                if (modal.open) {
                    modal.close();
                    return;
                }
            } else {
                modal.removeAttribute('open');
                modal.open = false;
            }
        }
        restoreTargetModalFocus();
    }

    function setTargetInputError(message) {
        const input = document.getElementById('targetInput');
        const errEl = document.getElementById('targetInput-error');
        if (!input || !errEl) return;
        if (!message) {
            errEl.textContent = '';
            errEl.classList.add('hidden');
            input.classList.remove('is-invalid');
            input.setAttribute('aria-invalid', 'false');
            input.setAttribute('aria-describedby', 'targetInput-hint');
            return;
        }
        errEl.textContent = message;
        errEl.classList.remove('hidden');
        input.classList.add('is-invalid');
        input.setAttribute('aria-invalid', 'true');
        input.setAttribute('aria-describedby', 'targetInput-hint targetInput-error');
    }

    function openTargetModal() {
        const triggerBtn = document.getElementById('btn-open-target-modal');
        lastModalTriggerEl = document.activeElement instanceof HTMLElement ? document.activeElement : triggerBtn;
        const modal = document.getElementById('targetModal');
        const requestSeq = ++targetModalOpenSeq;
        targetInputDirty = false;
        setTargetInputError('');
        if (modal) {
            if (typeof modal.showModal === 'function') {
                if (!modal.open) {
                    modal.showModal();
                }
            } else {
                modal.setAttribute('open', '');
                modal.open = true;
            }
        }
        fetchJson('/api/monthly-progress')
            .then((data) => {
                if (!modal || !modal.open || requestSeq !== targetModalOpenSeq || targetInputDirty) {
                    return;
                }
                const input = document.getElementById('targetInput');
                if (input && data && data.target != null && Number.isFinite(Number(data.target))) {
                    input.value = data.target;
                }
            })
            .catch((error) => console.error('Error fetching monthly target:', error));
    }

    async function saveTarget() {
        if (isSavingTarget) return;

        const input = document.getElementById('targetInput');
        const rawValue = String(input?.value ?? '').trim();
        const target = parseFloat(rawValue);

        if (!rawValue) {
            setTargetInputError('请填写月度目标金额（例如 30000）');
            input?.focus();
            return;
        }
        if (!Number.isFinite(target) || target <= 0) {
            setTargetInputError('目标金额必须是大于 0 的数字，请重新输入');
            input?.focus();
            return;
        }
        setTargetInputError('');

        const saveBtn = document.getElementById('btn-save-target-modal');
        const originalLabel = saveBtn ? saveBtn.textContent : '';
        isSavingTarget = true;
        if (saveBtn) {
            saveBtn.disabled = true;
            saveBtn.textContent = '保存中...';
        }

        try {
            const res = await adminFetch('/api/monthly-target', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ target }),
            });

            if (res.ok) {
                closeTargetModal();
                fetchMonthlyProgress();
                showToast('月度目标已保存', 'success');
            } else {
                let detail = '';
                const payload = await res.json().catch(() => null);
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
                showToast(detail ? `保存失败: ${detail}` : `保存失败 (HTTP ${res.status})`, 'error');
            }
        } catch (error) {
            console.error('Error saving target:', error);
            showToast('保存失败，请检查网络或稍后重试', 'error');
        } finally {
            isSavingTarget = false;
            if (saveBtn) {
                saveBtn.disabled = false;
                saveBtn.textContent = originalLabel || '保存月度目标';
            }
        }
    }

    function bindEvents() {
        const targetModalElement = document.getElementById('targetModal');
        if (targetModalElement) {
            targetModalElement.addEventListener('close', restoreTargetModalFocus);
            targetModalElement.addEventListener('click', (e) => {
                const rect = targetModalElement.getBoundingClientRect();
                const isInDialog = (
                    rect.top <= e.clientY && e.clientY <= rect.top + rect.height
                    && rect.left <= e.clientX && e.clientX <= rect.left + rect.width
                );
                if (!isInDialog) {
                    closeTargetModal();
                }
            });
            const targetFormElement = targetModalElement.querySelector('form');
            if (targetFormElement) {
                targetFormElement.addEventListener('submit', (event) => {
                    event.preventDefault();
                    saveTarget();
                });
            }
        }
        document.getElementById('btn-open-target-modal')?.addEventListener('click', openTargetModal);
        document.getElementById('btn-close-target-modal')?.addEventListener('click', closeTargetModal);
        document.getElementById('targetInput')?.addEventListener('input', (event) => {
            targetInputDirty = true;
            const val = parseFloat(String(event.target?.value ?? '').trim());
            if (Number.isFinite(val) && val > 0) {
                setTargetInputError('');
            }
        });
    }

    return {
        fetchMonthlyProgress,
        applyMonthlyProgress: updateMonthlyProgress,
        bindEvents,
    };
}

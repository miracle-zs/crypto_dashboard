(function (global) {
        'use strict';

        const {
            escapeHtml,
            adminFetch,
            updateLastUpdated,
            initThemeToggle,
            formatUsd,
            formatPct: sharedFormatPct,
            debounce,
            createIconsIn,
        } = global;

        if (global.lucide && typeof global.lucide.createIcons === 'function') {
            global.lucide.createIcons({ attrs: { 'stroke-width': 1.6 } });
        }

        // -------------------------------------
        // 1. Configuration & State
        // -------------------------------------
        const UPDATE_INTERVAL = 30000; // 30 seconds
        const OPEN_POSITIONS_MOBILE_COLLAPSE_LIMIT = 6;
        const MAX_SYSTEM_LOG_NODES = 200;
        const DD_LIMIT_PCT = 10;
        const mobileMediaQuery = window.matchMedia('(max-width: 767px)');

        const hourlyBucketFormatter = new Intl.DateTimeFormat('zh-CN', {
            year: 'numeric',
            month: '2-digit',
            day: '2-digit',
            hour: '2-digit',
            hour12: false,
            timeZone: 'Asia/Shanghai'
        });
        const chartDateTimeFormatter = new Intl.DateTimeFormat('zh-CN', {
            month: 'numeric',
            day: 'numeric',
            hour: '2-digit',
            minute: '2-digit',
            hour12: false,
            timeZone: 'Asia/Shanghai'
        });
        const chartDateFormatter = new Intl.DateTimeFormat('zh-CN', {
            month: 'numeric',
            day: 'numeric',
            timeZone: 'Asia/Shanghai'
        });
        const chartTimeFormatter = new Intl.DateTimeFormat('en-GB', {
            hour: '2-digit',
            minute: '2-digit',
            hour12: false,
            timeZone: 'Asia/Shanghai'
        });
        const chartTooltipFormatter = new Intl.DateTimeFormat('en-GB', {
            day: '2-digit',
            month: 'short',
            year: 'numeric',
            hour: '2-digit',
            minute: '2-digit',
            hour12: false,
            timeZone: 'Asia/Shanghai'
        });

        let balanceData = []; // Array of {time, value, cumulative_equity}
        let latestCurrentBalance = null;
        let chart;
        let volSparkChart;
        let lastFetchTime = 0;
        let currentTimeRange = '1d'; // Default time range
        let currentView = 'equity'; // Default view: 'equity' (cumulative) or 'balance' (actual)
        let lastRequestedTimeRange = '';
        let balanceRequestSeq = 0;
        let balanceAbortController = null;
        let openPositionsRequestSeq = 0;
        let openPositionsAbortController = null;
        let maxDDWindow = null;
        let showMarkers = true;
        let latestOpenPositionsData = null;
        let latestOpenPositionsVersion = null;
        let latestNoonReviewHistoryData = { rows: [] };
        let expandedNoonReviewDate = null;
        let openPositionsMobileExpanded = false;
        const EQUITY_DAILY_TARGET_KEY = 'monitorEquityDailyTarget';

        function htmlToFragment(html) {
            const tpl = document.createElement('template');
            tpl.innerHTML = html;
            const frag = document.createDocumentFragment();
            frag.appendChild(tpl.content);
            return frag;
        }

        const timeRangeButtons = document.querySelectorAll('.time-range-btn');
        const btnViewEquity = document.getElementById('btn-view-equity');
        const btnViewPercent = document.getElementById('btn-view-percent');
        const btnViewBalance = document.getElementById('btn-view-balance');
        const btnToggleMarkers = document.getElementById('btn-toggle-markers');
        const equityDailyTargetInput = document.getElementById('equity-daily-target');
        const watchSymbolInput = document.getElementById('watch-symbol-input');
        const watchAddBtn = document.getElementById('watch-add-btn');
        const mainContentEl = document.getElementById('main-content');
        const monitorConfig = global.MONITOR_CONFIG || {};
        const noonLossCheckTimeLabel =
            mainContentEl?.dataset?.noonLossCheckTime ||
            monitorConfig.noonLossCheckTimeLabel ||
            '11:50';
        const noonReviewTimeLabel =
            mainContentEl?.dataset?.noonReviewTime ||
            monitorConfig.noonReviewTimeLabel ||
            '23:02';

        function getDailyTargetValue() {
            const value = Number(equityDailyTargetInput?.value);
            if (!Number.isFinite(value) || value < 0) return 1000;
            return value;
        }

        function updateChartTheme(dark) {
            const themeMode = dark ? 'dark' : 'light';
            const gridColor = dark ? '#334155' : '#e2e8f0'; // slate-700 vs slate-200

            if (chart) {
                chart.updateOptions({
                    theme: { mode: themeMode },
                    grid: { borderColor: gridColor }
                });
            }
            if (volSparkChart) {
                volSparkChart.updateOptions({
                    theme: { mode: themeMode }
                });
            }
        }

        if (equityDailyTargetInput) {
            const savedTarget = localStorage.getItem(EQUITY_DAILY_TARGET_KEY);
            if (savedTarget !== null && savedTarget !== '') {
                const parsed = Number(savedTarget);
                if (Number.isFinite(parsed) && parsed >= 0) {
                    equityDailyTargetInput.value = String(parsed);
                }
            }
            const onTargetChanged = () => {
                const target = getDailyTargetValue();
                localStorage.setItem(EQUITY_DAILY_TARGET_KEY, String(target));
                fadeChart();
                setTimeout(updateChart, 120);
            };
            equityDailyTargetInput.addEventListener('change', onTargetChanged);
            equityDailyTargetInput.addEventListener('keyup', (event) => {
                if (event.key === 'Enter') onTargetChanged();
            });
        }

        // Theme Handling
        initThemeToggle({
            onChange: (dark) => updateChartTheme(dark)
        });

        // Time Range Click Handlers
        timeRangeButtons.forEach(button => {
            button.addEventListener('click', () => {
                currentTimeRange = button.dataset.range;
                timeRangeButtons.forEach(btn => {
                    const isActive = btn === button;
                    btn.classList.toggle('bg-cyan-700', isActive);
                    btn.classList.toggle('text-white', isActive);
                    btn.setAttribute('aria-pressed', String(isActive));
                });
                fetchBalance().then((ok) => {
                    if (ok) updateLastUpdated();
                });
            });
        });

        // View Switcher Click Handlers
        btnViewEquity.addEventListener('click', () => { switchView('equity'); });
        btnViewPercent.addEventListener('click', () => { switchView('percent'); });
        btnViewBalance.addEventListener('click', () => { switchView('balance'); });

        if (watchAddBtn) {
            watchAddBtn.addEventListener('click', addWatchNote);
        }
        if (watchSymbolInput) {
            watchSymbolInput.addEventListener('keyup', (event) => {
                if (event.key === 'Enter') addWatchNote();
            });
        }

        function updateMarkerToggle() {
            if (!btnToggleMarkers) return;
            const activeClass = 'px-2 py-1 text-[11px] rounded bg-cyan-600 text-white font-bold transition-all';
            const inactiveClass = 'px-2 py-1 text-[11px] rounded bg-slate-800 text-gray-400 hover:text-white transition-all';
            btnToggleMarkers.className = showMarkers ? activeClass : inactiveClass;
            btnToggleMarkers.textContent = showMarkers ? '标记:开' : '标记:关';
            btnToggleMarkers.setAttribute('aria-pressed', String(showMarkers));
        }

        if (btnToggleMarkers) {
            btnToggleMarkers.addEventListener('click', () => {
                showMarkers = !showMarkers;
                updateMarkerToggle();
                fadeChart();
                setTimeout(updateChart, 150);
            });
            updateMarkerToggle();
        }

        function switchView(view) {
            currentView = view;

            // Update Button Styles
            const inactiveClass = 'px-3 py-1 text-[11px] rounded text-gray-400 hover:text-white transition-all';
            const activeClass = 'px-3 py-1 text-[11px] rounded bg-cyan-600 text-white font-bold transition-all';

            btnViewEquity.className = view === 'equity' ? activeClass : inactiveClass;
            btnViewPercent.className = view === 'percent' ? activeClass : inactiveClass;
            btnViewBalance.className = view === 'balance' ? activeClass : inactiveClass;
            btnViewEquity.setAttribute('aria-pressed', String(view === 'equity'));
            btnViewPercent.setAttribute('aria-pressed', String(view === 'percent'));
            btnViewBalance.setAttribute('aria-pressed', String(view === 'balance'));

            // Re-render chart with new view mode
            fadeChart();
            setTimeout(updateChart, 150);
        }

        // Initialize active button style for time range
        timeRangeButtons.forEach((btn) => {
            const isActive = btn.dataset.range === currentTimeRange;
            btn.classList.toggle('bg-cyan-700', isActive);
            btn.classList.toggle('text-white', isActive);
            btn.setAttribute('aria-pressed', String(isActive));
        });

        // -------------------------------------
        // 2. API Data Fetching (lazy secondary panels)
        // -------------------------------------
        let secondaryPanelsLoaded = false;

        function ensureSecondaryPanels() {
            if (secondaryPanelsLoaded) return;
            secondaryPanelsLoaded = true;
            // 次要面板按需懒加载：首屏只拉关键数据，减少外部访问首字节等待。
            Promise.allSettled([fetchWatchNotes(), fetchNoonReviewHistory()]);
        }

        async function fetchData() {
            // 首屏关键路径：余额 + 持仓
            const [balanceOk, positionsOk] = await Promise.all([
                fetchBalance(),
                fetchOpenPositions(),
            ]);
            const coreOk = Boolean(balanceOk && positionsOk);
            // 次要面板空闲时再拉
            if (typeof requestIdleCallback === 'function') {
                requestIdleCallback(() => ensureSecondaryPanels(), { timeout: 2000 });
            } else {
                setTimeout(ensureSecondaryPanels, 0);
            }
            if (coreOk) {
                updateLastUpdated();
            }
            return coreOk;
        }

        async function fetchBalance() {
            const requestSeq = ++balanceRequestSeq;
            const requestedRange = currentTimeRange;
            if (balanceAbortController) {
                balanceAbortController.abort();
            }
            balanceAbortController = typeof AbortController === 'function' ? new AbortController() : null;
            try {
                const fetchOptions = balanceAbortController ? { signal: balanceAbortController.signal } : {};
                const response = await fetch(`/api/balance-history?time_range=${requestedRange}`, fetchOptions);
                if (!response.ok) throw new Error(`HTTP error! status: ${response.status}`);

                const data = await response.json();
                if (requestSeq !== balanceRequestSeq) return false;
                if (data && data.length > 0) {
                    const latestTime = data[data.length - 1].time;
                    if (lastRequestedTimeRange !== requestedRange || latestTime > lastFetchTime) {
                        lastFetchTime = latestTime;
                        lastRequestedTimeRange = requestedRange;
                        balanceData = data;
                        logToTerminal(`接收到 ${data.length} 条最新余额数据`);
                        analyzeAndDisplay();
                    }
                } else {
                    if (lastRequestedTimeRange !== requestedRange) {
                        lastRequestedTimeRange = requestedRange;
                        lastFetchTime = 0;
                        balanceData = [];
                        resetBalanceDisplay();
                    }
                    logToTerminal("未获取到余额数据", "warn");
                }
                return true;
            } catch (error) {
                if (error && error.name === 'AbortError') return false;
                console.error("Fetch balance error:", error);
                logToTerminal(`余额获取失败: ${error.message}`, "error");
                return false;
            }
        }

        // -------------------------------------
        // 3. Core Calculation Engine
        // -------------------------------------
        function analyzeAndDisplay() {
            if (balanceData.length === 0) return;

            // Display Data (Keep "Current Balance" as Actual Wallet Balance)
            const initialBalance = balanceData[0].value;
            const currentBalance = balanceData[balanceData.length - 1].value;
            // Note: For display consistency in Risk Monitor, we will use Equity Peak

            // --- Metric Calculation (Use Cumulative Equity) ---
            // Data Preprocessing: Use cumulative_equity for all strategy metrics
            const metricData = balanceData.map(d => ({
                time: d.time,
                val: (d.cumulative_equity !== undefined && d.cumulative_equity !== null) ? d.cumulative_equity : d.value
            }));

            const initialEquity = metricData[0].val;
            const currentEquity = metricData[metricData.length - 1].val;

            let peakEquity = metricData[0].val;
            let peakTime = metricData[0].time;
            let currentDDStart = null;

            let maxDDRatio = 0;
            let maxDDPeakTime = null;
            let maxDDPeakVal = null;
            let maxDDTroughTime = null;

            for (const d of metricData) {
                if (d.val > peakEquity) {
                    peakEquity = d.val;
                    peakTime = d.time;
                    currentDDStart = null;
                } else if (d.val < peakEquity) {
                    if (currentDDStart === null) currentDDStart = peakTime;
                } else {
                    currentDDStart = null;
                }

                const ddRatio = peakEquity > 0 ? (peakEquity - d.val) / peakEquity : 0;
                if (ddRatio > maxDDRatio) {
                    maxDDRatio = ddRatio;
                    maxDDPeakTime = peakTime;
                    maxDDPeakVal = peakEquity;
                    maxDDTroughTime = d.time;
                }
            }

            // 1. Drawdown (Current) - Based on Equity
            const drawdown = peakEquity > 0 ? ((peakEquity - currentEquity) / peakEquity) * 100 : 0;
            const maxDD = maxDDRatio * 100;
            const lastTime = metricData[metricData.length - 1].time;
            const ddMinutes = currentDDStart ? Math.max(0, Math.round((lastTime - currentDDStart) / 60000)) : 0;

            let recoveryMinutes = null;
            if (maxDDPeakTime !== null && maxDDPeakVal !== null) {
                for (const d of metricData) {
                    if (d.time > maxDDPeakTime && d.val > maxDDPeakVal) {
                        recoveryMinutes = Math.max(0, Math.round((d.time - maxDDPeakTime) / 60000));
                        break;
                    }
                }
            }

            // 2. Velocity - Based on Equity
            let velocity = 0;
            // 修正：从取最近10个点(10分钟)改为取最近60个点(1小时)，使数据更平滑真实
            const recentData = metricData.slice(-60);
            if (recentData.length > 1) {
                const diff = currentEquity - recentData[0].val;
                const timeDiffMinutes = (recentData[recentData.length-1].time - recentData[0].time) / 60000;
                // 如果时间跨度不足1小时(如刚启动)，依然通过公式归一化为时速
                velocity = timeDiffMinutes > 0 ? (diff / timeDiffMinutes) * 60 : 0;
            }

            // 3. Volatility & Performance Metrics - Based on Equity
            let sharpe = 0, calmar = 0, winRate = 0;
            if (maxDDRatio > 0 && maxDDPeakTime !== null && maxDDTroughTime !== null) {
                maxDDWindow = { start: maxDDPeakTime, end: maxDDTroughTime };
            } else {
                maxDDWindow = null;
            }

            if (metricData.length > 1) {
                const returns = [];
                for (let i = 1; i < metricData.length; i++) {
                    const prev = metricData[i-1].val;
                    if (prev !== 0) {
                        returns.push((metricData[i].val - prev) / prev);
                    } else {
                        returns.push(0);
                    }
                }

                if (returns.length > 0) {
                    const mean = returns.reduce((a, b) => a + b, 0) / returns.length;
                    const variance = returns.reduce((a, b) => a + Math.pow(b - mean, 2), 0) / returns.length;
                    // --- New Metrics ---

                    // Win Rate
                    const wins = returns.filter(r => r > 0).length;
                    winRate = (wins / returns.length) * 100;

                    // Sharpe (Annualized)
                    // Annualize factor based on data frequency
                    const timeSpan = metricData[metricData.length-1].time - metricData[0].time;
                    if (timeSpan > 0 && Math.sqrt(variance) > 0) {
                         // Estimate periods per year based on average interval or total span
                         const periodsPerYear = 31536000000 / (timeSpan / returns.length);
                         sharpe = (mean / Math.sqrt(variance)) * Math.sqrt(periodsPerYear);
                    }

                    // Calmar
                    const totalReturn = initialEquity !== 0 ? (currentEquity - initialEquity) / initialEquity : 0;
                    const years = timeSpan / 31536000000;
                    if (initialEquity !== 0 && years > 0 && maxDD > 0.0001) {
                        const annReturn = totalReturn / years;
                        const rawCalmar = annReturn / (maxDD / 100);
                        calmar = Number.isFinite(rawCalmar) ? rawCalmar : 0;
                    }
                }
            }

            const hourlySeries = buildHourlyEquitySeries(metricData);
            const volSeries = buildVolatilitySeries(hourlySeries, 24);
            const hourlyVol = computeSeriesVolatility(hourlySeries);

            // 4. Health Score
            const safeDrawdown = Number.isFinite(drawdown) ? drawdown : 0;
            const safeHourlyVol = Number.isFinite(hourlyVol) ? hourlyVol : 0;
            let score = 100 - (safeDrawdown * 5) - (safeHourlyVol * 2);
            score = Number.isFinite(score) ? Math.max(0, Math.min(100, score)) : 0;

            updateUI(
                { initialBalance, currentBalance, peakBalance: peakEquity },
                drawdown,
                maxDD,
                ddMinutes,
                recoveryMinutes,
                velocity,
                hourlyVol,
                score,
                sharpe,
                calmar,
                winRate
            );
            updateVolatilityMeta(volSeries);
            updateVolatilityChart(volSeries);
            updateChart();
        }

        // -------------------------------------
        // 4. UI Update
        // -------------------------------------
        function resetBalanceDisplay() {
            maxDDWindow = null;
            latestCurrentBalance = null;
            document.body.classList.remove('mood-down');

            const balanceEl = document.getElementById('disp-balance');
            if (balanceEl) balanceEl.textContent = '--';

            const changeEl = document.getElementById('disp-change');
            if (changeEl) {
                changeEl.textContent = '--';
                changeEl.className = 'text-l3 font-bold text-gray-400';
            }

            const rangeLabelMap = {'1h': '1H', '1d': '1D', '1w': '1W', '1m': '1M', '1y': '1Y'};
            const changeLabelEl = document.getElementById('disp-change-label');
            if (changeLabelEl) changeLabelEl.textContent = `${rangeLabelMap[currentTimeRange] || '1D'} Change`;

            updateLeverage(latestOpenPositionsData);

            const ddLimitEl = document.getElementById('disp-dd-limit');
            if (ddLimitEl) ddLimitEl.textContent = sharedFormatPct(DD_LIMIT_PCT, 1);

            const ddEl = document.getElementById('disp-dd');
            if (ddEl) {
                ddEl.textContent = '--';
                ddEl.className = 'text-l1 font-bold tracking-tighter text-gray-400';
            }

            const statusEl = document.getElementById('disp-dd-status');
            if (statusEl) {
                statusEl.textContent = '--';
                statusEl.className = 'risk-pill risk-safe self-center';
            }

            const bar = document.getElementById('bar-dd');
            if (bar) {
                bar.style.width = '0%';
                bar.style.background = '';
                bar.style.boxShadow = '';
            }

            const ddAmountEl = document.getElementById('disp-dd-amount');
            if (ddAmountEl) ddAmountEl.textContent = '--';
            const ddDurationEl = document.getElementById('disp-dd-duration');
            if (ddDurationEl) ddDurationEl.textContent = '--';
            const ddRecoveryEl = document.getElementById('disp-dd-recovery');
            if (ddRecoveryEl) ddRecoveryEl.textContent = '--';
            const maxDdEl = document.getElementById('disp-max-dd');
            if (maxDdEl) maxDdEl.textContent = '--';

            const velEl = document.getElementById('disp-velocity');
            if (velEl) velEl.textContent = '--';
            const volEl = document.getElementById('disp-vol');
            if (volEl) volEl.textContent = '--';
            const sharpeEl = document.getElementById('disp-sharpe');
            if (sharpeEl) sharpeEl.textContent = '--';
            const calmarEl = document.getElementById('disp-calmar');
            if (calmarEl) calmarEl.textContent = '--';
            const winrateEl = document.getElementById('disp-winrate');
            if (winrateEl) winrateEl.textContent = '--';

            const scoreEl = document.getElementById('disp-score');
            if (scoreEl) scoreEl.textContent = '--';
            const healthRing = document.getElementById('health-ring');
            if (healthRing) {
                healthRing.style.strokeDashoffset = 2 * Math.PI * 56;
                healthRing.style.stroke = '#64748b';
            }

            updateVolatilityMeta([]);
            updateVolatilityChart([]);
            updateChart();
        }

        function updateLeverage(openData) {
            const data = openData || latestOpenPositionsData;
            const levEl = document.getElementById('disp-leverage');
            if (!levEl) return;

            const summary = data && data.summary ? data.summary : {};
            const totalNotional = summary.total_notional;
            if (totalNotional == null) {
                levEl.textContent = '--';
                return;
            }

            const currentEquity = latestCurrentBalance;
            if (!Number.isFinite(currentEquity) || currentEquity <= 0) {
                levEl.textContent = '--';
                return;
            }

            const leverage = totalNotional / currentEquity;
            levEl.textContent = `${leverage.toFixed(2)}x`;
            if (leverage > 5) levEl.className = "text-l3 font-bold text-red-500";
            else if (leverage > 3) levEl.className = "text-l3 font-bold text-amber-400";
            else levEl.className = "text-l3 font-bold text-cyan-400";
        }

        function updateUI(balances, dd, maxDD, ddMinutes, recoveryMinutes, vel, vol, score, sharpe, calmar, winRate) {
            latestCurrentBalance = Number.isFinite(Number(balances.currentBalance))
                ? Number(balances.currentBalance)
                : null;

            // Main balance and change
            document.getElementById('disp-balance').textContent = formatUsd(balances.currentBalance, 2);
            const totalChange = balances.currentBalance - balances.initialBalance;
            const changeEl = document.getElementById('disp-change');
            changeEl.textContent = formatSignedMoney(totalChange, 2);
            changeEl.className = `text-l3 font-bold ${totalChange >= 0 ? 'text-green-400' : 'text-red-400'}`;
            document.body.classList.toggle('mood-down', totalChange < 0);

            // Re-calculate leverage once balance is valid
            if (latestOpenPositionsData) {
                updateLeverage(latestOpenPositionsData);
            }

            // Update change label based on current time range
            const rangeLabelMap = {'1h': '1H', '1d': '1D', '1w': '1W', '1m': '1M', '1y': '1Y'};
            document.getElementById('disp-change-label').textContent = `${rangeLabelMap[currentTimeRange] || '1D'} Change`;

            // Risk monitor
            const ddLimitEl = document.getElementById('disp-dd-limit');
            if (ddLimitEl) ddLimitEl.textContent = sharedFormatPct(DD_LIMIT_PCT, 1);

            const ddRatio = DD_LIMIT_PCT > 0 ? dd / DD_LIMIT_PCT : 0;
            const ddEl = document.getElementById('disp-dd');
            if (ddEl) ddEl.textContent = sharedFormatPct(dd, 2);

            const statusEl = document.getElementById('disp-dd-status');
            let statusText = 'SAFE';
            let statusClass = 'risk-safe';
            let ddColor = 'text-emerald-400';
            if (ddRatio >= 1) {
                statusText = 'STOP';
                statusClass = 'risk-danger';
                ddColor = 'text-red-400';
            } else if (ddRatio >= 0.8) {
                statusText = 'DANGER';
                statusClass = 'risk-danger';
                ddColor = 'text-red-400';
            } else if (ddRatio >= 0.5) {
                statusText = 'CAUTION';
                statusClass = 'risk-caution';
                ddColor = 'text-amber-400';
            }

            if (ddEl) ddEl.className = `text-l1 font-bold tracking-tighter ${ddColor}`;
            if (statusEl) {
                statusEl.textContent = statusText;
                statusEl.className = `risk-pill ${statusClass} self-center`;
            }

            const bar = document.getElementById('bar-dd');
            if (bar) {
                const barPct = Math.min(Math.max(ddRatio * 100, 0), 100);
                bar.style.width = `${barPct}%`;
                let barGradient = 'linear-gradient(90deg, #10b981, #059669)';
                let barGlow = '0 0 8px rgba(16, 185, 129, 0.4)';
                if (ddRatio >= 1) {
                    barGradient = 'linear-gradient(90deg, #dc2626, #b91c1c)';
                    barGlow = '0 0 10px rgba(220, 38, 38, 0.6)';
                } else if (ddRatio >= 0.8) {
                    barGradient = 'linear-gradient(90deg, #f97316, #dc2626)';
                    barGlow = '0 0 10px rgba(220, 38, 38, 0.45)';
                } else if (ddRatio >= 0.5) {
                    barGradient = 'linear-gradient(90deg, #f59e0b, #f97316)';
                    barGlow = '0 0 8px rgba(245, 158, 11, 0.4)';
                }
                bar.style.background = barGradient;
                bar.style.boxShadow = barGlow;
            }

            const ddAmountEl = document.getElementById('disp-dd-amount');
            if (ddAmountEl) {
                const ddAmount = Math.max(0, balances.peakBalance * (dd / 100));
                ddAmountEl.textContent = ddAmount > 0 ? formatUsd(-ddAmount, 2) : `-${formatUsd(0, 2)}`;
            }
            const ddDurationEl = document.getElementById('disp-dd-duration');
            if (ddDurationEl) ddDurationEl.textContent = formatMinutes(ddMinutes);
            const ddRecoveryEl = document.getElementById('disp-dd-recovery');
            if (ddRecoveryEl) ddRecoveryEl.textContent = formatMinutes(recoveryMinutes);
            if(document.getElementById('disp-max-dd')) document.getElementById('disp-max-dd').textContent = sharedFormatPct(maxDD, 2);

            // Metrics
            document.getElementById('disp-velocity').textContent = formatUsd(vel, 2);
            document.getElementById('disp-vol').textContent = sharedFormatPct(vol, 2);

            // Performance
            if(document.getElementById('disp-sharpe')) document.getElementById('disp-sharpe').textContent = sharpe.toFixed(2);
            if(document.getElementById('disp-calmar')) document.getElementById('disp-calmar').textContent = calmar.toFixed(2);
            if(document.getElementById('disp-winrate')) document.getElementById('disp-winrate').textContent = sharedFormatPct(winRate, 1);

            // Health score ring
            const scoreEl = document.getElementById('disp-score');
            scoreEl.textContent = score.toFixed(0);
            const healthRing = document.getElementById('health-ring');
            const circumference = 2 * Math.PI * 56; // 2 * pi * r
            const offset = circumference - (score / 100) * circumference;
            healthRing.style.strokeDashoffset = offset;
            if(score > 80) healthRing.style.stroke = '#10b981'; // green
            else if(score > 50) healthRing.style.stroke = '#f59e0b'; // yellow
            else healthRing.style.stroke = '#ef4444'; // red

        }
        
        // -------------------------------------
        // 5. Chart Rendering
        // -------------------------------------
        function buildHourlyEquitySeries(metricData) {
            if (!metricData || metricData.length === 0) return [];
            const hourly = [];
            let lastKey = null;
            for (const point of metricData) {
                const key = hourlyBucketFormatter.format(point.time);
                if (key !== lastKey) {
                    hourly.push({ time: point.time, val: point.val });
                    lastKey = key;
                } else {
                    hourly[hourly.length - 1] = { time: point.time, val: point.val };
                }
            }
            return hourly;
        }

        function computeSeriesVolatility(metricData) {
            if (!metricData || metricData.length < 2) return 0;
            const returns = [];
            for (let i = 1; i < metricData.length; i++) {
                const prev = metricData[i - 1].val;
                const ret = prev !== 0 ? (metricData[i].val - prev) / prev : 0;
                returns.push(ret);
            }
            if (returns.length === 0) return 0;
            const mean = returns.reduce((a, b) => a + b, 0) / returns.length;
            const variance = returns.reduce((a, b) => a + Math.pow(b - mean, 2), 0) / returns.length;
            return Math.sqrt(variance) * 100;
        }

        function buildVolatilitySeries(metricData, windowSize = 20) {
            if (!metricData || metricData.length < 2) return [];
            const returns = [];
            for (let i = 1; i < metricData.length; i++) {
                const prev = metricData[i - 1].val;
                const ret = prev !== 0 ? (metricData[i].val - prev) / prev : 0;
                returns.push(ret);
            }

            const series = [];
            for (let i = 0; i < returns.length; i++) {
                const start = Math.max(0, i - windowSize + 1);
                const slice = returns.slice(start, i + 1);
                const mean = slice.reduce((a, b) => a + b, 0) / slice.length;
                const variance = slice.reduce((a, b) => a + Math.pow(b - mean, 2), 0) / slice.length;
                const vol = Math.sqrt(variance) * 100;
                series.push({ x: metricData[i + 1].time, y: parseFloat(vol.toFixed(4)) });
            }
            return series;
        }

        function updateVolatilityChart(seriesData) {
            const container = document.querySelector("#volatility-spark");
            if (!container) return;

            if (!volSparkChart) {
                const isDark = document.documentElement.classList.contains('dark-mode');
                const options = {
                    chart: {
                        type: 'line',
                        height: 60,
                        sparkline: { enabled: true },
                        background: 'transparent'
                    },
                    theme: { mode: isDark ? 'dark' : 'light' },
                    series: [{ name: 'Volatility', data: seriesData || [] }],
                    stroke: { width: 2, curve: 'smooth', colors: ['#a855f7'] },
                    fill: { opacity: 0.25 },
                    tooltip: {
                        enabled: true,
                        x: {
                            formatter: function(value) {
                                return chartDateTimeFormatter.format(value);
                            }
                        },
                        y: { formatter: val => `${parseFloat(val).toFixed(2)}%` }
                    }
                };
                volSparkChart = new ApexCharts(container, options);
                volSparkChart.render();
            } else {
                volSparkChart.updateSeries([{ name: 'Volatility', data: seriesData || [] }]);
            }
        }

        function updateVolatilityMeta(seriesData) {
            const avgEl = document.getElementById('disp-vol-avg');
            const deltaEl = document.getElementById('disp-vol-delta');
            if (!avgEl || !deltaEl) return;

            if (!seriesData || seriesData.length === 0) {
                avgEl.textContent = '--%';
                deltaEl.textContent = '--';
                deltaEl.className = 'font-mono ml-1 text-gray-400';
                return;
            }

            const values = seriesData.map(p => p.y);
            const avg = values.reduce((a, b) => a + b, 0) / values.length;
            const latest = values[values.length - 1];
            const prev = values.length > 1 ? values[values.length - 2] : latest;
            const delta = latest - prev;

            avgEl.textContent = sharedFormatPct(avg, 2);
            deltaEl.textContent = sharedFormatPct(delta, 2, true);
            deltaEl.className = `font-mono ml-1 ${delta >= 0 ? 'text-red-400' : 'text-emerald-400'}`;
        }

        function updateChart() {
            // Get initial equity for percent calculation
            let initialEquity = null;
            if (balanceData.length > 0) {
                const first = balanceData[0];
                initialEquity = (first.cumulative_equity !== undefined && first.cumulative_equity !== null)
                    ? first.cumulative_equity : first.value;
            }

            const seriesData = balanceData.map(d => {
                let rawVal = d ? d.value : null;
                if ((currentView === 'equity' || currentView === 'percent') && d && d.cumulative_equity !== undefined && d.cumulative_equity !== null) {
                    rawVal = d.cumulative_equity;
                }
                const numericVal = (rawVal === null || rawVal === undefined) ? NaN : Number(rawVal);
                if (!Number.isFinite(numericVal)) {
                    return { x: d ? d.time : null, y: null };
                }
                let val = numericVal;
                // Convert to percentage if percent view
                if (currentView === 'percent') {
                    val = (initialEquity && initialEquity !== 0)
                        ? ((val - initialEquity) / initialEquity) * 100
                        : 0;
                }
                return { x: d.time, y: currentView === 'percent' ? Number(val.toFixed(4)) : Number(val.toFixed(2)) };
            });

            const numericSeries = seriesData
                .filter(p => p.y !== null && p.y !== undefined && Number.isFinite(Number(p.y)))
                .map(p => ({ x: p.x, y: Number(p.y) }));
            const transferMarkersRaw = balanceData.map((d, idx) => {
                const amount = Number(d.transfer_amount);
                if (!Number.isFinite(amount) || Math.abs(amount) < 1e-9) return null;
                const point = seriesData[idx];
                if (!point || point.y === null || !Number.isFinite(point.y)) return null;
                const count = Number(d.transfer_count || 0);
                return {
                    x: point.x,
                    y: point.y,
                    amount,
                    count: Number.isFinite(count) && count > 0 ? Math.floor(count) : 1
                };
            }).filter(Boolean);
            const maxTransferMarkers = 14;
            const transferMarkers = transferMarkersRaw.length > maxTransferMarkers
                ? transferMarkersRaw.filter((_, idx) => (
                    idx % Math.ceil(transferMarkersRaw.length / maxTransferMarkers) === 0
                    || idx === transferMarkersRaw.length - 1
                ))
                : transferMarkersRaw;
            const dailyTarget = getDailyTargetValue();
            const firstX = numericSeries.length > 0 ? numericSeries[0].x : null;
            const firstY = numericSeries.length > 0 ? numericSeries[0].y : null;
            const dayMs = 24 * 60 * 60 * 1000;
            const dailyTargetForPercent = initialEquity && initialEquity !== 0
                ? (dailyTarget / initialEquity) * 100
                : 0;
            const idealSeriesData = (firstX !== null && firstY !== null && dailyTarget >= 0)
                ? numericSeries.map((point) => {
                    const elapsedDays = Math.max(0, (point.x - firstX) / dayMs);
                    const idealValue = currentView === 'percent'
                        ? dailyTargetForPercent * elapsedDays
                        : firstY + dailyTarget * elapsedDays;
                    return {
                        x: point.x,
                        y: currentView === 'percent' ? Number(idealValue.toFixed(4)) : Number(idealValue.toFixed(2))
                    };
                })
                : [];
            const showIdeal = currentView === 'equity' && idealSeriesData.length > 0;
            const primaryName = currentView === 'percent' ? 'Return %' : 'Balance';
            const idealName = `Ideal (+$${dailyTarget.toLocaleString()}/day)`;
            const chartSeries = [
                { name: primaryName, type: 'area', data: seriesData },
                ...(showIdeal ? [{ name: idealName, type: 'line', data: idealSeriesData }] : [])
            ];

            const ddAnnotation = maxDDWindow ? {
                xaxis: [
                    {
                        x: maxDDWindow.start,
                        x2: maxDDWindow.end,
                        borderColor: '#dc2626',
                        fillColor: 'rgba(220, 38, 38, 0.12)',
                        opacity: 0.25
                    }
                ]
            } : { xaxis: [] };

            const formatValue = (val) => {
                if (currentView === 'percent') {
                    if (val > 0) return `+${val.toFixed(2)}%`;
                    if (val < 0) return `${val.toFixed(2)}%`;
                    return `0.00%`;
                }
                return `$${Number(val).toLocaleString(undefined, { maximumFractionDigits: 2 })}`;
            };
            const formatTransferMoney = (val) => (
                `$${Math.abs(Number(val)).toLocaleString(undefined, { maximumFractionDigits: 2 })}`
            );

            const lastPoint = numericSeries.length ? numericSeries[numericSeries.length - 1] : null;
            const peakPoint = numericSeries.reduce((max, p) => (max === null || p.y > max.y ? p : max), null);
            const baselineValue = currentView === 'percent'
                ? 0
                : (initialEquity !== null ? initialEquity : (numericSeries[0] ? numericSeries[0].y : null));

            let yMin = null;
            let yMax = null;
            const indexByX = new Map();
            numericSeries.forEach((p, idx) => {
                if (yMin === null || p.y < yMin) yMin = p.y;
                if (yMax === null || p.y > yMax) yMax = p.y;
                if (!indexByX.has(p.x)) indexByX.set(p.x, idx);
            });
            const totalPoints = numericSeries.length;
            const lastIndex = lastPoint ? indexByX.get(lastPoint.x) : null;
            const peakIndex = peakPoint ? indexByX.get(peakPoint.x) : null;
            const isNearRight = (idx) => idx !== null && idx >= Math.max(0, totalPoints - 3);
            const isNearLeft = (idx) => idx !== null && idx <= 1;
            const closeInX = lastIndex !== null && peakIndex !== null
                ? Math.abs(lastIndex - peakIndex) <= Math.max(2, Math.floor(totalPoints * 0.03))
                : false;
            const yRange = (yMin !== null && yMax !== null) ? (yMax - yMin) : 0;
            const closeInY = lastPoint && peakPoint && yRange > 0
                ? Math.abs(lastPoint.y - peakPoint.y) <= yRange * 0.08
                : false;

            let nowOffsetX = isNearRight(lastIndex) ? -72 : -44;
            if (isNearLeft(lastIndex)) nowOffsetX = -8;
            let peakOffsetX = isNearRight(peakIndex) ? -120 : -60;
            if (isNearLeft(peakIndex)) peakOffsetX = -8;
            let nowOffsetY = 12;
            let peakOffsetY = -14;
            if (closeInX || closeInY) {
                nowOffsetY = 22;
                peakOffsetY = -28;
                if (!isNearLeft(peakIndex) && !isNearRight(peakIndex)) {
                    peakOffsetX = -30;
                }
                if (!isNearLeft(lastIndex) && !isNearRight(lastIndex)) {
                    nowOffsetX = -54;
                }
                if (!isNearLeft(peakIndex) && !isNearLeft(lastIndex)) {
                    if (Math.abs(nowOffsetX - peakOffsetX) < 16) {
                        peakOffsetX = nowOffsetX - 20;
                    }
                }
            }

            const ddMidX = maxDDWindow ? (maxDDWindow.start + (maxDDWindow.end - maxDDWindow.start) / 2) : null;

            const annotations = {
                xaxis: ddAnnotation.xaxis || [],
                yaxis: [],
                points: []
            };

            if (baselineValue !== null && Number.isFinite(baselineValue)) {
                const baseLabel = currentView === 'percent'
                    ? 'BASE 0.00%'
                    : `BASE ${formatValue(baselineValue)}`;
                annotations.yaxis.push({
                    y: baselineValue,
                    borderColor: '#94a3b8',
                    strokeDashArray: 4,
                    label: {
                        text: baseLabel,
                        style: {
                            color: '#0f172a',
                            background: '#e2e8f0',
                            fontSize: '10px',
                            fontWeight: 700
                        },
                        offsetX: -12
                    }
                });
            }

            if (lastPoint) {
                annotations.points.push({
                    x: lastPoint.x,
                    y: lastPoint.y,
                    marker: { size: 4, fillColor: '#0ea5e9', strokeColor: '#0ea5e9' },
                    label: {
                        text: `NOW ${formatValue(lastPoint.y)}`,
                        borderColor: '#0ea5e9',
                        style: {
                            color: '#0f172a',
                            background: '#bae6fd',
                            fontSize: '10px',
                            fontWeight: 700
                        },
                        offsetY: nowOffsetY,
                        offsetX: nowOffsetX
                    }
                });
            }

            if (peakPoint && (!lastPoint || peakPoint.x !== lastPoint.x)) {
                annotations.points.push({
                    x: peakPoint.x,
                    y: peakPoint.y,
                    marker: { size: 4, fillColor: '#f59e0b', strokeColor: '#f59e0b' },
                    label: {
                        text: `PEAK ${formatValue(peakPoint.y)}`,
                        borderColor: '#f59e0b',
                        style: {
                            color: '#0f172a',
                            background: '#fde68a',
                            fontSize: '10px',
                            fontWeight: 700
                        },
                        offsetY: peakOffsetY,
                        offsetX: peakOffsetX
                    }
                });
            }

            for (const transfer of transferMarkers) {
                const isDeposit = transfer.amount > 0;
                const sign = isDeposit ? '+' : '-';
                const label = `${isDeposit ? 'IN' : 'OUT'} ${sign}${formatTransferMoney(transfer.amount)}${transfer.count > 1 ? ` x${transfer.count}` : ''}`;
                annotations.points.push({
                    x: transfer.x,
                    y: transfer.y,
                    marker: {
                        size: 3,
                        fillColor: isDeposit ? '#22c55e' : '#ef4444',
                        strokeColor: isDeposit ? '#22c55e' : '#ef4444'
                    },
                    label: {
                        text: label,
                        borderColor: isDeposit ? '#16a34a' : '#dc2626',
                        style: {
                            color: '#0f172a',
                            background: isDeposit ? '#bbf7d0' : '#fecaca',
                            fontSize: '10px',
                            fontWeight: 700
                        },
                        offsetY: isDeposit ? 14 : -14
                    }
                });
            }

            if (ddMidX !== null && yMax !== null) {
                annotations.points.push({
                    x: ddMidX,
                    y: yMax,
                    marker: { size: 0, strokeWidth: 0, fillColor: 'transparent' },
                    label: {
                        text: 'MAX_DD',
                        borderColor: '#dc2626',
                        style: {
                            color: '#111827',
                            background: '#fecaca',
                            fontSize: '10px',
                            fontWeight: 700
                        },
                        offsetY: 8
                    }
                });
            }

            const finalAnnotations = showMarkers ? annotations : { xaxis: [], yaxis: [], points: [] };

            // Determine y-axis formatter based on view
            const yAxisFormatter = currentView === 'percent'
                ? (val => `${val >= 0 ? '+' : ''}${parseFloat(val).toFixed(2)}%`)
                : (val => `$${parseFloat(val).toLocaleString()}`);

            if (!chart) {
                const isDark = document.documentElement.classList.contains('dark-mode');
                const themeMode = isDark ? 'dark' : 'light';
                const gridColor = isDark ? '#334155' : '#e2e8f0';

                const options = {
                    chart: { type: 'area', height: '100%', background: 'transparent', toolbar: { show: false } },
                    theme: { mode: themeMode },
                    series: chartSeries,
                    xaxis: {
                        type: 'datetime',
                        labels: {
                            style: { colors: '#64748b', fontSize: '10px' },
                            formatter: function(value, timestamp) {
                                const d = new Date(timestamp);
                                // For longer time ranges, show date + time
                                if (['1w', '1m', '1y'].includes(currentTimeRange)) {
                                    return chartDateTimeFormatter.format(timestamp);
                                }
                                // For shorter ranges, show time but date at midnight
                                if (d.getHours() === 0 && d.getMinutes() === 0) {
                                    return chartDateFormatter.format(timestamp);
                                }
                                return chartTimeFormatter.format(timestamp);
                            }
                        }
                    },
                    yaxis: { labels: { formatter: yAxisFormatter, style: { colors: '#64748b', fontSize: '10px' } } },
                    stroke: {
                        curve: 'smooth',
                        width: showIdeal ? [2, 3] : [2],
                        dashArray: showIdeal ? [0, 7] : [0],
                        colors: showIdeal ? ['#0ea5e9', '#8b5cf6'] : ['#0ea5e9']
                    },
                    fill: {
                        type: showIdeal ? ['gradient', 'solid'] : ['gradient'],
                        opacity: showIdeal ? [0.5, 1] : [0.5],
                        gradient: { shadeIntensity: 1, opacityFrom: 0.5, opacityTo: 0.1, stops: [0, 90, 100] }
                    },
                    colors: showIdeal ? ['#0ea5e9', '#8b5cf6'] : ['#0ea5e9'],
                    markers: { size: 0, hover: { size: 5 } },
                    dataLabels: { enabled: false },
                    grid: { borderColor: gridColor, strokeDashArray: 2 },
                    annotations: finalAnnotations,
                    legend: {
                        show: true,
                        position: 'top',
                        horizontalAlign: 'left',
                        labels: { colors: isDark ? '#cbd5e1' : '#475569' }
                    },
                    tooltip: {
                        x: {
                            formatter: function(value) {
                                return chartTooltipFormatter.format(value);
                            }
                        }
                    }
                };
                chart = new ApexCharts(document.querySelector("#chart-container"), options);
                chart.render();
            } else {
                chart.updateOptions({
                    series: chartSeries,
                    yaxis: { labels: { formatter: yAxisFormatter, style: { colors: '#64748b', fontSize: '10px' } } },
                    annotations: finalAnnotations,
                    stroke: {
                        curve: 'smooth',
                        width: showIdeal ? [2, 3] : [2],
                        dashArray: showIdeal ? [0, 7] : [0],
                        colors: showIdeal ? ['#0ea5e9', '#8b5cf6'] : ['#0ea5e9']
                    },
                    fill: {
                        type: showIdeal ? ['gradient', 'solid'] : ['gradient'],
                        opacity: showIdeal ? [0.5, 1] : [0.5],
                        gradient: { shadeIntensity: 1, opacityFrom: 0.5, opacityTo: 0.1, stops: [0, 90, 100] }
                    },
                    colors: showIdeal ? ['#0ea5e9', '#8b5cf6'] : ['#0ea5e9']
                });
            }
        }

        function fadeChart() {
            const container = document.getElementById('chart-container');
            if (!container) return;
            container.classList.add('fade-swap');
            setTimeout(() => container.classList.remove('fade-swap'), 160);
        }
        
        // -------------------------------------
        // 6. Utility & Initialization
        // -------------------------------------
        function logToTerminal(message, type = "info") {
            const logEl = document.getElementById('system-log');
            if (!logEl) return;
            const time = new Date().toLocaleTimeString();
            let color = "text-cyan-400";
            if (type === "error") color = "text-red-400";
            if (type === "warn") color = "text-yellow-400";

            const entry = document.createElement('div');
            entry.className = `terminal-text ${color}`;
            entry.textContent = `${time} - ${message}`;
            logEl.appendChild(entry);
            while (logEl.childElementCount > MAX_SYSTEM_LOG_NODES && logEl.firstElementChild) {
                logEl.removeChild(logEl.firstElementChild);
            }
            logEl.scrollTop = logEl.scrollHeight;
        }

        function formatMinutes(minutes) {
            if (minutes === null || minutes === undefined || !Number.isFinite(minutes)) return '--';
            if (minutes <= 0) return '0m';
            const total = Math.round(minutes);
            const h = Math.floor(total / 60);
            const m = total % 60;
            if (h <= 0) return `${m}m`;
            return `${h}h ${m}m`;
        }

        function formatNumber(val, digits = 2) {
            if (val === null || val === undefined || Number.isNaN(Number(val))) return '--';
            return Number(val).toLocaleString(undefined, { maximumFractionDigits: digits });
        }

        function formatMoney(val, digits = 0) {
            return formatUsd(val, digits);
        }

        function formatSignedMoney(val, digits = 0) {
            if (val === null || val === undefined || val === '' || !Number.isFinite(Number(val))) return '--';
            const num = Number(val);
            if (num >= 0) {
                return `+${formatUsd(num, digits)}`;
            }
            return formatUsd(num, digits);
        }

        function formatPct(val, digits = 2, showPlus = false) {
            return sharedFormatPct(val, digits, showPlus);
        }


        async function fetchWatchNotes() {
            try {
                const response = await fetch('/api/watch-notes?limit=100');
                if (!response.ok) {
                    throw new Error(`HTTP error! status: ${response.status}`);
                }
                const data = await response.json();
                renderWatchNotes(data.items || []);
            } catch (error) {
                console.error("Watch notes fetch error:", error);
                logToTerminal(`观察列表获取失败: ${error.message}`, "warn");
            }
        }

        async function addWatchNote() {
            const symbolInputEl = document.getElementById('watch-symbol-input');
            if (!symbolInputEl) return;

            const symbol = String(symbolInputEl.value || '').trim().toUpperCase();
            if (!symbol) {
                global.showToast('请输入 Symbol', 'warn');
                return;
            }

            try {
                const response = await adminFetch('/api/watch-notes', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ symbol })
                });
                const payload = await response.json().catch(() => ({}));
                if (!response.ok) {
                    throw new Error(payload.detail || `HTTP error! status: ${response.status}`);
                }

                symbolInputEl.value = '';
                if (payload.exists_today) {
                    logToTerminal(`${symbol} 今日已存在`, "warn");
                    global.showToast(`${symbol} 今日已存在`, 'warn');
                } else {
                    logToTerminal(`已记录观察: ${symbol}`);
                    global.showToast(`${symbol} 已加入明日观察`, 'success');
                }
                await fetchWatchNotes();
            } catch (error) {
                logToTerminal(`观察记录失败: ${error.message}`, "error");
                global.showToast(`观察记录失败: ${error.message}`, 'error');
            }
        }

        async function deleteWatchNote(noteId) {
            const safeId = Number(noteId);
            if (!Number.isFinite(safeId) || safeId <= 0) {
                return;
            }

            try {
                const response = await adminFetch(`/api/watch-notes/${safeId}`, {
                    method: 'DELETE'
                });
                const payload = await response.json().catch(() => ({}));
                if (!response.ok) {
                    throw new Error(payload.detail || `HTTP error! status: ${response.status}`);
                }

                logToTerminal(`已删除观察记录 #${safeId}`);
                global.showToast('已删除观察记录', 'success');
                await fetchWatchNotes();
            } catch (error) {
                logToTerminal(`删除观察记录失败: ${error.message}`, "error");
                global.showToast(`删除失败: ${error.message}`, 'error');
            }
        }

        const watchNotesListEl = document.getElementById('watch-notes-list');
        if (watchNotesListEl) {
            watchNotesListEl.addEventListener('click', (event) => {
                const btn = event.target.closest('button[data-action="delete-watch-note"]');
                if (!btn) return;
                const symbol = btn.dataset.symbol || '';
                const label = symbol ? `${symbol}` : `#${btn.dataset.noteId}`;
                if (!global.confirm(`确定删除观察币种 ${label} 吗？`)) return;
                deleteWatchNote(btn.dataset.noteId);
            });
        }

        function renderWatchNotes(items) {
            const listEl = document.getElementById('watch-notes-list');
            const countEl = document.getElementById('watch-note-count');
            if (!listEl) return;

            const safeItems = Array.isArray(items) ? items : [];
            if (countEl) countEl.textContent = String(safeItems.length);

            if (!safeItems.length) {
                listEl.replaceChildren(htmlToFragment('<div class="text-[11px] text-gray-500">暂无记录</div>'));
                return;
            }

            const html = safeItems.map((item) => {
                const id = Number(item.id) || 0;
                const symbol = escapeHtml(item.symbol || '--');
                const notedAt = escapeHtml(item.noted_at || '--');

                return `
                    <div class="flex items-center justify-between p-2 rounded border border-gray-800/80 bg-black/20">
                        <div class="min-w-0">
                            <div class="text-sm font-mono font-bold text-cyan-400 truncate">${symbol}</div>
                            <div class="text-[10px] text-gray-500">${notedAt}</div>
                        </div>
                        <button
                            type="button"
                            data-action="delete-watch-note"
                            data-note-id="${id}"
                            data-symbol="${symbol}"
                            aria-label="删除观察币种 ${symbol}"
                            class="ml-3 px-3 py-1.5 min-h-[36px] inline-flex items-center justify-center rounded border border-rose-500/20 text-rose-400 text-[11px] font-bold hover:bg-rose-500/10 transition-colors"
                        >
                            删除
                        </button>
                    </div>
                `;
            }).join('');
            listEl.replaceChildren(htmlToFragment(html));
        }

        async function fetchNoonReviewHistory() {
            try {
                const response = await fetch('/api/noon-loss-review-history?limit=14');
                if (!response.ok) {
                    throw new Error(`HTTP error! status: ${response.status}`);
                }
                const data = await response.json();
                latestNoonReviewHistoryData = data || { rows: [] };
                renderNoonReviewHistory(data);
            } catch (error) {
                console.error("Noon review history fetch error:", error);
                logToTerminal(`复盘历史获取失败: ${error.message}`, "warn");
                latestNoonReviewHistoryData = { rows: [] };
                expandedNoonReviewDate = null;
                renderNoonReviewHistory(latestNoonReviewHistoryData);
            }
        }

        function toggleNoonReviewDetail(snapshotDate) {
            const key = String(snapshotDate || '');
            if (!key) return;
            expandedNoonReviewDate = expandedNoonReviewDate === key ? null : key;
            renderNoonReviewHistory(latestNoonReviewHistoryData);
        }

        function renderNoonReviewHistory(payload) {
            const tbody = document.getElementById('daily-review-history-body');
            const cardsEl = document.getElementById('daily-review-history-cards');
            const emptyEl = document.getElementById('daily-review-history-empty');
            const deltaSumEl = document.getElementById('daily-review-delta-sum');
            if (!tbody && !cardsEl) return;

            const isMobile = mobileMediaQuery.matches;
            const rows = payload && Array.isArray(payload.rows) ? payload.rows : [];
            const reviewedRows = rows.filter((row) => Boolean(row && row.review_time));
            const summary = (payload && payload.summary && typeof payload.summary === 'object') ? payload.summary : null;
            const hasAllHistorySum = summary && Number.isFinite(Number(summary.delta_sum_all));
            const deltaSum = hasAllHistorySum
                ? Number(summary.delta_sum_all || 0)
                : reviewedRows.reduce((acc, row) => acc + Number(row.delta_loss_total || 0), 0);
            const reviewedCountAll = hasAllHistorySum
                ? Number(summary.reviewed_count_all || 0)
                : reviewedRows.length;
            if (deltaSumEl) {
                if (!reviewedCountAll) {
                    deltaSumEl.textContent = 'Σ Delta(All) -- (0)';
                    deltaSumEl.className = 'text-[10px] text-gray-500';
                } else {
                    const sign = deltaSum >= 0 ? '+' : '';
                    deltaSumEl.textContent = `Σ Delta(All) ${sign}${deltaSum.toFixed(2)} U (${reviewedCountAll})`;
                    deltaSumEl.className = `text-[10px] ${deltaSum >= 0 ? 'text-emerald-400 font-bold' : 'text-rose-400 font-bold'}`;
                }
            }
            if (expandedNoonReviewDate && !rows.some(r => String(r.snapshot_date || '') === expandedNoonReviewDate)) {
                expandedNoonReviewDate = null;
            }

            if (!rows.length) {
                if (tbody) tbody.replaceChildren();
                if (cardsEl) cardsEl.replaceChildren();
                if (emptyEl) {
                    emptyEl.textContent = '暂无历史复盘数据';
                    emptyEl.classList.remove('hidden');
                }
                return;
            }

            if (emptyEl) emptyEl.classList.add('hidden');

            const getRowModel = (row) => {
                const rawDate = String(row.snapshot_date || '');
                const snapshotDate = escapeHtml(rawDate || '--');
                const noonLossCount = Number(row.noon_loss_count || 0);
                const noonCut = Number(row.noon_cut_loss_total || 0);
                const reviewReady = Boolean(row.review_time);
                const holdLoss = Number(row.hold_loss_total || 0);
                const delta = Number(row.delta_loss_total || 0);
                const deltaPct = Number(row.review_pct_of_balance || 0);
                const notCutCount = Number(row.not_cut_count || 0);
                const isExpanded = expandedNoonReviewDate === rawDate;
                const details = Array.isArray(row.rows) ? row.rows : [];
                const hasDetails = details.length > 0;
                const caret = isExpanded ? '▼' : '▶';

                let conclusion = '等待复盘';
                let conclusionClass = 'text-gray-500';
                if (reviewReady) {
                    if (noonLossCount <= 0) {
                        conclusion = '无午间风险';
                        conclusionClass = 'text-gray-400';
                    } else if (notCutCount <= 0) {
                        conclusion = '已处理/离场';
                        conclusionClass = 'text-emerald-300';
                    } else if (delta > 0) {
                        conclusion = '不砍更差';
                        conclusionClass = 'text-emerald-300';
                    } else if (delta < 0) {
                        conclusion = '不砍更好';
                        conclusionClass = 'text-rose-300';
                    } else {
                        conclusion = '结果接近';
                        conclusionClass = 'text-gray-300';
                    }
                }

                const deltaClass = !reviewReady
                    ? 'text-gray-500'
                    : (delta > 0 ? 'text-emerald-400 font-bold' : (delta < 0 ? 'text-rose-400 font-bold' : 'text-gray-300'));
                const holdClass = !reviewReady
                    ? 'text-gray-500'
                    : (holdLoss < 0 ? 'text-rose-400' : 'text-emerald-400');
                const sortedDetails = [...details].sort((a, b) => (
                    Math.abs(Number(b.delta_loss || 0)) - Math.abs(Number(a.delta_loss || 0))
                ));

                return {
                    rawDate,
                    snapshotDate,
                    noonLossCount,
                    noonCut,
                    reviewReady,
                    holdLoss,
                    delta,
                    deltaPct,
                    notCutCount,
                    isExpanded,
                    hasDetails,
                    caret,
                    conclusion,
                    conclusionClass,
                    deltaClass,
                    holdClass,
                    sortedDetails,
                };
            };

            if (isMobile && cardsEl) {
                if (tbody) tbody.replaceChildren();
                const cardsHtml = rows.map((row) => {
                    const m = getRowModel(row);
                    const detailHtml = !m.hasDetails
                        ? ''
                        : `
                            <div class="${m.isExpanded ? 'mt-3 pt-2 border-t border-gray-800/80 space-y-2' : 'hidden'}">
                                ${m.sortedDetails.map((d) => {
                                    const symbol = escapeHtml(d.symbol || '--');
                                    const status = escapeHtml(d.status || '--');
                                    const side = escapeHtml(d.side || '--');
                                    const noonLossVal = Number(d.noon_loss || 0);
                                    const nightLossVal = Number(d.night_loss || 0);
                                    const deltaVal = Number(d.delta_loss || 0);
                                    const deltaColor = deltaVal > 0
                                        ? 'text-emerald-300 font-bold'
                                        : (deltaVal < 0 ? 'text-rose-300 font-bold' : 'text-gray-300');
                                    const statusLabel = status === 'not_cut'
                                        ? '<span class="text-amber-300">NOT_CUT</span>'
                                        : '<span class="text-gray-500">CLOSED</span>';
                                    return `
                                        <div class="p-2 rounded bg-black/30 border border-gray-800/70 text-[11px]">
                                            <div class="flex items-center justify-between mb-1">
                                                <span class="font-mono font-bold text-gray-200">${symbol} <span class="text-gray-400 font-normal">${side}</span></span>
                                                <span>${statusLabel}</span>
                                            </div>
                                            <div class="grid grid-cols-3 gap-2 font-mono">
                                                <div><span class="text-gray-500 block text-[10px]">Noon</span><span class="${noonLossVal < 0 ? 'text-rose-300' : 'text-emerald-300'}">${noonLossVal >= 0 ? '+' : ''}${noonLossVal.toFixed(2)} U</span></div>
                                                <div><span class="text-gray-500 block text-[10px]">Hold</span><span class="${nightLossVal < 0 ? 'text-rose-300' : 'text-emerald-300'}">${nightLossVal >= 0 ? '+' : ''}${nightLossVal.toFixed(2)} U</span></div>
                                                <div class="text-right"><span class="text-gray-500 block text-[10px]">Delta</span><span class="${deltaColor}">${deltaVal >= 0 ? '+' : ''}${deltaVal.toFixed(2)} U</span></div>
                                            </div>
                                        </div>
                                    `;
                                }).join('')}
                            </div>
                        `;

                    return `
                        <div class="p-3 rounded-lg border border-gray-800/80 bg-black/20">
                            <div class="flex items-center justify-between gap-2 pb-2 border-b border-gray-800/70">
                                ${m.hasDetails ? `
                                    <button type="button" data-snapshot-date="${escapeHtml(m.rawDate)}" aria-expanded="${m.isExpanded}" class="font-mono text-xs font-bold text-gray-200 hover:text-cyan-400 inline-flex items-center gap-1 min-h-[36px]">
                                        <span class="text-gray-500">${m.caret}</span>
                                        <span>${m.snapshotDate}</span>
                                    </button>
                                ` : `<span class="font-mono text-xs font-bold text-gray-200">${m.snapshotDate}</span>`}
                                <span class="text-xs font-bold ${m.conclusionClass}">${m.conclusion}</span>
                            </div>
                            <div class="grid grid-cols-2 gap-x-4 gap-y-1.5 mt-2 text-[11px]">
                                <div class="flex justify-between"><span class="text-gray-500">Noon Cnt</span><span class="font-mono ${m.noonLossCount > 0 ? 'text-amber-300' : 'text-emerald-400'}">${m.noonLossCount}</span></div>
                                <div class="flex justify-between"><span class="text-gray-500">Not Cut</span><span class="font-mono ${m.reviewReady ? (m.notCutCount > 0 ? 'text-amber-300' : 'text-emerald-400') : 'text-gray-500'}">${m.reviewReady ? m.notCutCount : '--'}</span></div>
                                <div class="flex justify-between"><span class="text-gray-500">Noon Cut</span><span class="font-mono ${m.noonCut < 0 ? 'text-rose-300' : 'text-emerald-400'}">${m.noonCut >= 0 ? '+' : ''}${m.noonCut.toFixed(2)} U</span></div>
                                <div class="flex justify-between"><span class="text-gray-500">Hold PnL</span><span class="font-mono ${m.holdClass}">${m.reviewReady ? `${m.holdLoss >= 0 ? '+' : ''}${m.holdLoss.toFixed(2)} U` : '--'}</span></div>
                                <div class="flex justify-between"><span class="text-gray-500">Delta PnL</span><span class="font-mono ${m.deltaClass}">${m.reviewReady ? `${m.delta >= 0 ? '+' : ''}${m.delta.toFixed(2)} U` : '--'}</span></div>
                                <div class="flex justify-between"><span class="text-gray-500">Delta %</span><span class="font-mono ${m.reviewReady ? (m.deltaPct < 0 ? 'text-rose-300' : 'text-emerald-300') : 'text-gray-500'}">${m.reviewReady ? sharedFormatPct(m.deltaPct, 2, true) : '--'}</span></div>
                            </div>
                            ${detailHtml}
                        </div>
                    `;
                }).join('');
                cardsEl.replaceChildren(htmlToFragment(cardsHtml));
                createIconsIn(cardsEl);
                return;
            }

            if (cardsEl) cardsEl.replaceChildren();
            if (!tbody) return;

            const rowsHtml = rows.map((row) => {
                const m = getRowModel(row);
                const detailBody = !m.hasDetails
                    ? '<div class="text-[11px] text-gray-500">暂无币种明细</div>'
                    : `
                        <div class="overflow-x-auto" tabindex="0" role="region" aria-label="${m.snapshotDate} 币种复盘明细">
                            <table class="w-full text-[11px] min-w-[680px]">
                                <caption class="sr-only">${m.snapshotDate} 币种复盘明细</caption>
                                <thead class="text-gray-500 uppercase tracking-wide">
                                    <tr>
                                        <th scope="col" class="px-2 py-1 text-left">Symbol</th>
                                        <th scope="col" class="px-2 py-1 text-left">Status</th>
                                        <th scope="col" class="px-2 py-1 text-right">Noon Cut PnL</th>
                                        <th scope="col" class="px-2 py-1 text-right">Hold PnL</th>
                                        <th scope="col" class="px-2 py-1 text-right">Delta PnL</th>
                                        <th scope="col" class="px-2 py-1 text-left">Side</th>
                                    </tr>
                                </thead>
                                <tbody class="divide-y divide-gray-800/70">
                                    ${m.sortedDetails.map((d) => {
                                        const symbol = escapeHtml(d.symbol || '--');
                                        const status = escapeHtml(d.status || '--');
                                        const side = escapeHtml(d.side || '--');
                                        const noonLossVal = Number(d.noon_loss || 0);
                                        const nightLossVal = Number(d.night_loss || 0);
                                        const deltaVal = Number(d.delta_loss || 0);
                                        const deltaColor = deltaVal > 0
                                            ? 'text-emerald-300 font-bold'
                                            : (deltaVal < 0 ? 'text-rose-300 font-bold' : 'text-gray-300');
                                        const statusLabel = status === 'not_cut'
                                            ? '<span class="text-amber-300">NOT_CUT</span>'
                                            : '<span class="text-gray-500">CLOSED</span>';

                                        return `
                                            <tr>
                                                <td class="px-2 py-1 font-mono text-gray-300">${symbol}</td>
                                                <td class="px-2 py-1">${statusLabel}</td>
                                                <td class="px-2 py-1 text-right font-mono ${noonLossVal < 0 ? 'text-rose-300' : 'text-emerald-300'}">${noonLossVal >= 0 ? '+' : ''}${noonLossVal.toFixed(2)} U</td>
                                                <td class="px-2 py-1 text-right font-mono ${nightLossVal < 0 ? 'text-rose-300' : 'text-emerald-300'}">${nightLossVal >= 0 ? '+' : ''}${nightLossVal.toFixed(2)} U</td>
                                                <td class="px-2 py-1 text-right font-mono ${deltaColor}">${deltaVal >= 0 ? '+' : ''}${deltaVal.toFixed(2)} U</td>
                                                <td class="px-2 py-1 text-gray-400 font-mono">${side}</td>
                                            </tr>
                                        `;
                                    }).join('')}
                                </tbody>
                            </table>
                        </div>
                    `;

                return `
                    <tr class="hover:bg-white/5 transition-colors ${m.hasDetails ? 'cursor-pointer' : ''}" ${m.hasDetails ? `data-snapshot-date="${escapeHtml(m.rawDate)}"` : ''}>
                        <td class="px-2 py-2 font-mono text-gray-300">${m.hasDetails ? `<span class="mr-1 text-gray-500">${m.caret}</span>` : ''}${m.snapshotDate}</td>
                        <td class="px-2 py-2 text-right font-mono ${m.noonLossCount > 0 ? 'text-amber-300' : 'text-emerald-400'}">${m.noonLossCount}</td>
                        <td class="px-2 py-2 text-right font-mono ${m.noonCut < 0 ? 'text-rose-300' : 'text-emerald-400'}">${m.noonCut >= 0 ? '+' : ''}${m.noonCut.toFixed(2)} U</td>
                        <td class="px-2 py-2 text-right font-mono ${m.holdClass}">${m.reviewReady ? `${m.holdLoss >= 0 ? '+' : ''}${m.holdLoss.toFixed(2)} U` : '--'}</td>
                        <td class="px-2 py-2 text-right font-mono ${m.deltaClass}">${m.reviewReady ? `${m.delta >= 0 ? '+' : ''}${m.delta.toFixed(2)} U` : '--'}</td>
                        <td class="px-2 py-2 text-right font-mono ${m.reviewReady ? (m.deltaPct < 0 ? 'text-rose-300' : 'text-emerald-300') : 'text-gray-500'}">${m.reviewReady ? sharedFormatPct(m.deltaPct, 2, true) : '--'}</td>
                        <td class="px-2 py-2 text-right font-mono ${m.reviewReady ? (m.notCutCount > 0 ? 'text-amber-300' : 'text-emerald-400') : 'text-gray-500'}">${m.reviewReady ? m.notCutCount : '--'}</td>
                        <td class="px-2 py-2 ${m.conclusionClass}">${m.conclusion}</td>
                    </tr>
                    <tr class="${m.isExpanded ? '' : 'hidden'} bg-black/25">
                        <td colspan="8" class="px-2 py-2">
                            ${detailBody}
                        </td>
                    </tr>
                `;
            }).join('');
            tbody.replaceChildren(htmlToFragment(rowsHtml));
            createIconsIn(tbody);
        }

        const dailyReviewHistoryBodyEl = document.getElementById('daily-review-history-body');
        const dailyReviewHistoryCardsEl = document.getElementById('daily-review-history-cards');
        const handleReviewHistoryToggle = (event) => {
            const trigger = event.target.closest('[data-snapshot-date]');
            if (!trigger) return;
            const snapshotDate = trigger.dataset.snapshotDate;
            if (snapshotDate) {
                toggleNoonReviewDetail(snapshotDate);
            }
        };
        if (dailyReviewHistoryBodyEl) {
            dailyReviewHistoryBodyEl.addEventListener('click', handleReviewHistoryToggle);
        }
        if (dailyReviewHistoryCardsEl) {
            dailyReviewHistoryCardsEl.addEventListener('click', handleReviewHistoryToggle);
        }

        async function fetchOpenPositions() {
            const requestSeq = ++openPositionsRequestSeq;
            if (openPositionsAbortController) {
                openPositionsAbortController.abort();
            }
            openPositionsAbortController = typeof AbortController === 'function' ? new AbortController() : null;

            try {
                const params = new URLSearchParams();
                if (latestOpenPositionsVersion !== null) {
                    params.set('since_version', String(latestOpenPositionsVersion));
                }
                const suffix = params.toString() ? `?${params.toString()}` : '';
                const fetchOptions = openPositionsAbortController ? { signal: openPositionsAbortController.signal } : {};
                const response = await fetch(`/api/open-positions${suffix}`, fetchOptions);
                if (!response.ok) {
                    throw new Error(`HTTP error! status: ${response.status}`);
                }
                const data = await response.json();
                if (requestSeq !== openPositionsRequestSeq) return false;

                if (typeof data.version === 'number') {
                    latestOpenPositionsVersion = data.version;
                }
                if (data.incremental === true && data.changed === false) {
                    return true;
                }
                if (data.incremental === true && data.changed === true) {
                    latestOpenPositionsData = {
                        as_of: data.as_of,
                        price_as_of: data.price_as_of,
                        stale: data.stale,
                        positions: data.positions || [],
                        summary: data.summary || {},
                    };
                    renderOpenPositions(latestOpenPositionsData);
                    return true;
                }
                latestOpenPositionsData = data;
                renderOpenPositions(data);
                return true;
            } catch (error) {
                if (error && error.name === 'AbortError') return false;
                console.error("Open positions fetch error:", error);
                logToTerminal(`持仓获取失败: ${error.message}`, "warn");
                // Only toast on manual actions or critical failures, avoiding spam on auto-refresh
                // global.showToast(`持仓数据更新失败`, 'warn');
                return false;
            }
        }

        function toggleOpenPositionsMobile() {
            openPositionsMobileExpanded = !openPositionsMobileExpanded;
            renderOpenPositions(latestOpenPositionsData || { positions: [], summary: {} });
        }

        const openPositionsMobileToggleBtn = document.getElementById('open-positions-mobile-toggle');
        if (openPositionsMobileToggleBtn) {
            openPositionsMobileToggleBtn.addEventListener('click', toggleOpenPositionsMobile);
        }

        async function toggleLongTerm(symbol, orderId, isLongTerm) {
            try {
                const response = await adminFetch('/api/positions/set-long-term', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        symbol,
                        order_id: Number(orderId) || 0,
                        is_long_term: Boolean(isLongTerm),
                    })
                });
                if (response.ok) {
                    const status = isLongTerm ? '长期' : '普通';
                    logToTerminal(`${symbol} 已标记为${status}持仓`);
                    global.showToast(`${symbol} 已标记为${status}持仓`, 'success');
                    // 立即局部更新 UI 而不是全量刷新
                    await fetchOpenPositions();
                } else {
                    throw new Error("更新失败");
                }
            } catch (error) {
                logToTerminal(`设置失败: ${error.message}`, "error");
                global.showToast(`设置失败: ${error.message}`, 'error');
                await fetchOpenPositions(); // 失败则恢复状态
            }
        }
        global.toggleLongTerm = toggleLongTerm;

        function handleLongTermChange(event) {
            const target = event.target;
            if (!target || target.dataset.action !== 'toggle-long-term') return;
            const symbol = target.dataset.symbol;
            const orderId = Number(target.dataset.orderId) || 0;
            const isChecked = target.checked;
            toggleLongTerm(symbol, orderId, isChecked);
        }

        const positionsTbodyEl = document.getElementById('open-positions-body');
        const positionsMobileEl = document.getElementById('open-positions-mobile');
        if (positionsTbodyEl) {
            positionsTbodyEl.addEventListener('change', handleLongTermChange);
        }
        if (positionsMobileEl) {
            positionsMobileEl.addEventListener('change', handleLongTermChange);
        }

        function renderOpenPositions(openData) {
            const tbody = document.getElementById('open-positions-body');
            const mobileContainer = document.getElementById('open-positions-mobile');
            const mobileToggleWrap = document.getElementById('open-positions-mobile-toggle-wrap');
            const mobileToggleBtn = document.getElementById('open-positions-mobile-toggle');
            const emptyEl = document.getElementById('open-positions-empty');
            const isMobile = mobileMediaQuery.matches;
            const summary = openData && openData.summary ? openData.summary : {};
            const positions = openData && openData.positions ? openData.positions : [];
            const profitAlertThresholdPct = Number(summary.profit_alert_threshold_pct || 20);
            const priceStatus = document.getElementById('open-price-status');
            if (priceStatus) {
                priceStatus.textContent = openData?.stale ? '· 行情过期或缺失' : '';
                priceStatus.title = openData?.price_as_of ? `最早行情时间：${openData.price_as_of}` : '';
            }

            if (!positions.length) {
                if (tbody) tbody.replaceChildren();
                if (mobileContainer) mobileContainer.replaceChildren();
                if (emptyEl) emptyEl.classList.remove('hidden');
                if (mobileToggleWrap) mobileToggleWrap.classList.add('hidden');
            } else {
                if (emptyEl) emptyEl.classList.add('hidden');
            }

            const sortedPositions = [...positions].sort((a, b) => {
                const aTime = Date.parse(String(a.entry_time || '').replace(' ', 'T')) || 0;
                const bTime = Date.parse(String(b.entry_time || '').replace(' ', 'T')) || 0;
                return bTime - aTime;
            });
            const hasMoreOnMobile = sortedPositions.length > OPEN_POSITIONS_MOBILE_COLLAPSE_LIMIT;

            const buildPositionViewModel = (pos) => {
                const safeSymbol = escapeHtml(pos.symbol || '--');
                const safeSide = escapeHtml(pos.side || '--');
                const safeEntryTime = escapeHtml(pos.entry_time || '--');
                const safeHoldingTime = escapeHtml(pos.holding_time || '--');
                const sideClass = pos.side === 'LONG'
                    ? 'text-emerald-400 border-emerald-500/30'
                    : 'text-rose-400 border-rose-500/30';
                const pnlVal = Number(pos.unrealized_pnl);
                const pnlClass = pnlVal >= 0 ? 'text-emerald-400' : 'text-rose-400';
                const pnlPctVal = Number(pos.unrealized_pnl_pct);
                const isProfitAlertHit = Number.isFinite(pnlPctVal) && pnlPctVal >= profitAlertThresholdPct;
                const isProfitAlerted = pos.profit_alerted === true;
                const profitAlertBadge = isProfitAlertHit
                    ? `<span class="text-[10px] bg-amber-900/30 text-amber-300 px-1 rounded">≥${profitAlertThresholdPct.toFixed(0)}%</span>`
                    : '';
                const notifiedBadge = isProfitAlerted
                    ? '<span class="text-[10px] bg-emerald-900/30 text-emerald-300 px-1 rounded">已提醒</span>'
                    : '';
                const isStale = (pos.holding_minutes || 0) > 2880;
                const isLongTerm = pos.is_long_term === true;
                const incompleteBadge = pos.is_incomplete
                    ? '<span class="text-[10px] bg-amber-900/30 text-amber-300 px-1 rounded">明细不完整</span>'
                    : '';
                const priceBadge = pos.price_stale
                    ? `<span class="text-[10px] bg-amber-900/30 text-amber-300 px-1 rounded" title="${escapeHtml(pos.price_as_of || '行情时间未知')}">${pos.mark_price == null ? '行情缺失' : '行情过期'}</span>`
                    : '';
                const rowOpacity = isLongTerm ? 'opacity-60' : '';
                const holdingStyle = isStale && !isLongTerm ? 'text-orange-400 font-bold' : 'text-xs font-mono';
                const holdingIcon = isLongTerm
                    ? '<i data-lucide="timer" aria-hidden="true" class="w-3 h-3 inline mr-1 text-cyan-400"></i>'
                    : (isStale ? '<i data-lucide="alert-triangle" aria-hidden="true" class="w-3 h-3 inline mr-1 text-orange-400"></i>' : '');
                const safeOrderId = Number(pos.order_id) || 0;

                return {
                    pos,
                    safeSymbol,
                    safeSide,
                    safeEntryTime,
                    safeHoldingTime,
                    sideClass,
                    pnlClass,
                    profitAlertBadge,
                    notifiedBadge,
                    isLongTerm,
                    incompleteBadge,
                    priceBadge,
                    rowOpacity,
                    holdingStyle,
                    holdingIcon,
                    safeOrderId,
                };
            };

            if (positions.length > 0) {
                if (!isMobile) {
                    if (mobileContainer) mobileContainer.replaceChildren();
                    if (tbody) {
                        const desktopRows = sortedPositions.map((rawPos) => {
                            const m = buildPositionViewModel(rawPos);
                            const pos = m.pos;
                            return `
                                <tr class="table-row hover:bg-white/5 transition-colors border-b border-gray-800 ${m.rowOpacity}">
                                    <td class="px-6 py-4 font-bold text-cyan-400">
                                        ${m.safeSymbol}
                                        ${m.incompleteBadge}
                                        ${m.priceBadge}
                                        ${m.isLongTerm ? '<span class="text-[10px] bg-cyan-900/40 text-cyan-400 px-1 rounded ml-1">LT</span>' : ''}
                                        ${m.notifiedBadge}
                                    </td>
                                    <td class="px-6 py-4">
                                        <span class="${m.sideClass} text-xs border px-1 rounded">${m.safeSide}</span>
                                    </td>
                                    <td class="px-6 py-4 text-xs font-mono">${m.safeEntryTime}</td>
                                    <td class="px-6 py-4 ${m.holdingStyle}">
                                        ${m.holdingIcon}${m.safeHoldingTime}
                                    </td>
                                    <td class="px-6 py-4 text-right font-mono">${formatNumber(pos.entry_price, 3)}</td>
                                    <td class="px-6 py-4 text-right font-mono">${formatNumber(pos.mark_price, 3)}</td>
                                    <td class="px-6 py-4 text-right font-mono">${formatMoney(pos.notional, 0)}</td>
                                    <td class="px-6 py-4 text-right font-mono ${m.pnlClass}">${formatSignedMoney(pos.unrealized_pnl, 0)}</td>
                                    <td class="px-6 py-4 text-right font-mono ${m.pnlClass}">
                                        <span>${formatPct(pos.unrealized_pnl_pct, 2)}</span>
                                        ${m.profitAlertBadge}
                                    </td>
                                    <td class="px-6 py-4 text-center">
                                        <input type="checkbox"
                                               data-action="toggle-long-term"
                                               data-symbol="${m.safeSymbol}"
                                               data-order-id="${m.safeOrderId}"
                                               aria-label="标记${m.safeSymbol}为长期持仓"
                                               ${m.isLongTerm ? 'checked' : ''}
                                               class="w-4 h-4 rounded border-gray-700 bg-gray-800 text-cyan-600 focus:ring-cyan-500 cursor-pointer">
                                    </td>
                                </tr>
                            `;
                        });
                        tbody.replaceChildren(htmlToFragment(desktopRows.join('')));
                        createIconsIn(tbody);
                    }
                    if (mobileToggleWrap) mobileToggleWrap.classList.add('hidden');
                } else {
                    if (tbody) tbody.replaceChildren();
                    if (mobileContainer) {
                        const mobileVisiblePositions = !openPositionsMobileExpanded
                            ? sortedPositions.slice(0, OPEN_POSITIONS_MOBILE_COLLAPSE_LIMIT)
                            : sortedPositions;
                        const mobileCards = mobileVisiblePositions.map((rawPos) => {
                            const m = buildPositionViewModel(rawPos);
                            const pos = m.pos;
                            return `
                                <div class="p-4 bg-gray-800/30 border border-gray-700 rounded-lg ${m.rowOpacity}">
                                    <div class="flex justify-between items-start mb-3">
                                        <div>
                                            <div class="font-bold text-cyan-400 flex items-center gap-2">
                                                ${m.safeSymbol}
                                                ${m.incompleteBadge}
                                                ${m.priceBadge}
                                                ${m.isLongTerm ? '<span class="text-[10px] bg-cyan-900/40 text-cyan-400 px-1 rounded">LT</span>' : ''}
                                                ${m.notifiedBadge}
                                            </div>
                                            <div class="text-[10px] text-gray-500 mt-1">${m.safeEntryTime}</div>
                                        </div>
                                        <div class="flex flex-col items-end gap-1">
                                            <span class="${m.sideClass} text-[10px] border px-1.5 py-0.5 rounded font-bold">${m.safeSide}</span>
                                            <div class="flex items-center gap-1">
                                                <span class="${m.pnlClass} text-xs font-bold font-mono">${formatPct(pos.unrealized_pnl_pct, 2)}</span>
                                                ${m.profitAlertBadge}
                                            </div>
                                        </div>
                                    </div>

                                    <div class="space-y-2 text-xs">
                                        <div class="flex justify-between">
                                            <span class="text-gray-500">Unrealized PnL</span>
                                            <span class="${m.pnlClass} font-mono font-bold">${formatSignedMoney(pos.unrealized_pnl, 0)}</span>
                                        </div>
                                        <div class="flex justify-between">
                                            <span class="text-gray-500">Notional</span>
                                            <span class="text-gray-300 font-mono">${formatMoney(pos.notional, 0)}</span>
                                        </div>
                                        <div class="flex justify-between">
                                            <span class="text-gray-500">Price</span>
                                            <span class="text-gray-400 font-mono">${formatNumber(pos.entry_price, 3)} → ${formatNumber(pos.mark_price, 3)}</span>
                                        </div>
                                        <div class="flex justify-between items-center">
                                            <span class="text-gray-500">Holding</span>
                                            <span class="${m.holdingStyle} font-mono">${m.holdingIcon}${m.safeHoldingTime}</span>
                                        </div>
                                        <div class="flex justify-between items-center pt-2 border-t border-gray-800/50">
                                            <span class="text-gray-500">Long-term</span>
                                            <input type="checkbox"
                                                   data-action="toggle-long-term"
                                                   data-symbol="${m.safeSymbol}"
                                                   data-order-id="${m.safeOrderId}"
                                                   aria-label="标记${m.safeSymbol}为长期持仓"
                                                   ${m.isLongTerm ? 'checked' : ''}
                                                   class="w-4 h-4 rounded border-gray-700 bg-gray-800 text-cyan-600 focus:ring-cyan-500 cursor-pointer">
                                        </div>
                                    </div>
                                </div>
                            `;
                        });
                        mobileContainer.replaceChildren(htmlToFragment(mobileCards.join('')));
                        createIconsIn(mobileContainer);
                    }
                    if (mobileToggleWrap && mobileToggleBtn) {
                        if (hasMoreOnMobile) {
                            mobileToggleWrap.classList.remove('hidden');
                            mobileToggleBtn.textContent = openPositionsMobileExpanded
                                ? '收起'
                                : `展开全部 (${sortedPositions.length})`;
                        } else {
                            mobileToggleWrap.classList.add('hidden');
                        }
                    }
                }
            }

            // Leverage
            const totalNotional = summary.total_notional;
            const totalUpnl = summary.total_unrealized_pnl;
            const netExposure = summary.net_exposure;

            updateLeverage(openData);

            // --- Exposure Metrics ---
            const totalNotionalEl = document.getElementById('open-total-notional');
            const longNotionalEl = document.getElementById('open-long-notional');
            const shortNotionalEl = document.getElementById('open-short-notional');
            const totalUpnlEl = document.getElementById('open-total-upnl');
            const netExposureEl = document.getElementById('open-net-exposure');
            const totalCountEl = document.getElementById('open-total-count');
            const symbolCountEl = document.getElementById('open-symbol-count');
            const longCountEl = document.getElementById('open-long-count');
            const shortCountEl = document.getElementById('open-short-count');
            const avgHoldEl = document.getElementById('open-avg-hold');
            const top1El = document.getElementById('open-conc-top1');
            const top3El = document.getElementById('open-conc-top3');
            const hhiEl = document.getElementById('open-conc-hhi');
            const listEl = document.getElementById('open-concentration-list');

            if (totalNotionalEl) totalNotionalEl.innerText = formatMoney(totalNotional, 0);
            if (longNotionalEl) longNotionalEl.innerText = formatMoney(summary.long_notional, 0);
            if (shortNotionalEl) shortNotionalEl.innerText = formatMoney(summary.short_notional, 0);
            if (totalUpnlEl) {
                totalUpnlEl.innerText = formatSignedMoney(totalUpnl, 0);
                totalUpnlEl.className = `text-l3 font-bold ${totalUpnl >= 0 ? 'text-emerald-400' : 'text-rose-400'}`;
            }
            if (netExposureEl) netExposureEl.innerText = formatSignedMoney(netExposure, 0);

            // Risk Check: Symbol Count > 5 (Matching Backend "Sleep Risk" Logic)
            const uniqueSymbolCount = new Set(positions.map(p => p.symbol)).size;

            if (totalCountEl) {
                totalCountEl.innerText = positions.length;
            }

            if (symbolCountEl) {
                symbolCountEl.innerText = uniqueSymbolCount;

                // Visual Alert for Symbols > 5
                if (uniqueSymbolCount > 5) {
                    symbolCountEl.className = "text-amber-400 font-bold pulse-text";
                    if (symbolCountEl.parentElement && symbolCountEl.parentElement.firstChild) {
                        symbolCountEl.parentElement.firstChild.textContent = "Symbols(!): ";
                    }
                } else {
                    symbolCountEl.className = "text-gray-300";
                    if (symbolCountEl.parentElement && symbolCountEl.parentElement.firstChild) {
                        symbolCountEl.parentElement.firstChild.textContent = "Symbols: ";
                    }
                }
            }

            if (longCountEl) longCountEl.innerText = summary.long_count || 0;
            if (shortCountEl) shortCountEl.innerText = summary.short_count || 0;
            if (avgHoldEl) avgHoldEl.innerText = summary.avg_holding_time || '--';
            if (top1El) top1El.innerText = formatPct(summary.concentration_top1 == null ? null : summary.concentration_top1 * 100, 1);
            if (top3El) top3El.innerText = formatPct(summary.concentration_top3 == null ? null : summary.concentration_top3 * 100, 1);
            if (hhiEl) hhiEl.innerText = formatNumber(summary.concentration_hhi, 3);

            if (listEl) {
                if (!positions.length) {
                    listEl.innerHTML = `<div class=\"text-[11px] text-gray-500\">暂无仓位</div>`;
                } else if (totalNotional == null) {
                    listEl.innerHTML = '<div class="text-[11px] text-gray-500">行情不完整</div>';
                } else {
                    const symbolTotals = {};
                    positions.forEach(pos => {
                        const symbol = pos.symbol || '--';
                        symbolTotals[symbol] = (symbolTotals[symbol] || 0) + (pos.notional || 0);
                    });
                    const topSymbols = Object.entries(symbolTotals)
                        .sort((a, b) => b[1] - a[1])
                        .slice(0, 5);

                    listEl.innerHTML = topSymbols.map(([symbol, value]) => {
                        const safeSymbol = escapeHtml(symbol);
                        const share = totalNotional > 0 ? (value / totalNotional) : 0;
                        const pct = (share * 100).toFixed(1);
                        return `
                            <div class="space-y-1">
                                <div class="flex items-center justify-between text-xs">
                                    <span class="text-white font-mono">${safeSymbol}</span>
                                    <span class="text-gray-400 font-mono">${pct}%</span>
                                </div>
                                <div class="h-1.5 bg-gray-800 rounded-full overflow-hidden">
                                    <div class="h-full bg-amber-400" style="width: ${pct}%"></div>
                                </div>
                            </div>
                        `;
                    }).join('');
                }
            }

            // Risk Protocol Updates
            const staleEl = document.getElementById('proto-stale');
            const lossEl = document.getElementById('proto-loss');
            const capEl = document.getElementById('proto-cap');
            const dailyLossCountEl = document.getElementById('daily-recent-loss-count');
            const dailyStopLossTotalEl = document.getElementById('daily-stop-loss-total');
            const dailyStopLossPctEl = document.getElementById('daily-stop-loss-pct');
            const dailyStopLossSnapshotTimeEl = document.getElementById('daily-stop-loss-snapshot-time');
            const dailyStopLossNoteEl = document.getElementById('daily-stop-loss-note');
            const dailyReviewNoteEl = document.getElementById('daily-review-note');

            const recentLossCount = Number(summary.recent_loss_count || 0);
            const stopLossTotal = Number(summary.recent_loss_total_if_stop_now || 0);
            const stopLossPct = Number(summary.recent_loss_pct_of_balance || 0);
            const noonSnapshotReady = summary.recent_loss_snapshot_ready === true;
            const noonSnapshotTime = summary.recent_loss_snapshot_time || '--';
            const noonReviewReady = summary.noon_review_snapshot_ready === true;
            const noonReviewNotCutCount = Number(summary.noon_review_not_cut_count || 0);
            const noonReviewDeltaPnl = Number(summary.noon_review_delta_loss_total || 0);

            if (dailyLossCountEl) {
                dailyLossCountEl.innerText = String(recentLossCount);
                dailyLossCountEl.className = `text-[12px] font-mono ${
                    !noonSnapshotReady ? 'text-gray-500' : (recentLossCount > 0 ? 'text-rose-400 font-bold' : 'text-emerald-400')
                }`;
            }

            if (dailyStopLossTotalEl) {
                dailyStopLossTotalEl.innerText = `${stopLossTotal.toFixed(2)} U`;
                dailyStopLossTotalEl.className = `text-[12px] font-mono ${
                    !noonSnapshotReady ? 'text-gray-500' : (stopLossTotal > 0 ? 'text-rose-400 font-bold' : 'text-emerald-400')
                }`;
            }

            if (dailyStopLossPctEl) {
                dailyStopLossPctEl.innerText = `${stopLossPct.toFixed(2)}%`;
                dailyStopLossPctEl.className = `text-[12px] font-mono ${
                    !noonSnapshotReady ? 'text-gray-500' : (stopLossPct > 0 ? 'text-rose-400 font-bold' : 'text-emerald-400')
                }`;
            }

            if (dailyStopLossSnapshotTimeEl) {
                dailyStopLossSnapshotTimeEl.innerText = noonSnapshotReady
                    ? noonSnapshotTime
                    : `等待 ${noonLossCheckTimeLabel} 快照`;
                dailyStopLossSnapshotTimeEl.className = `text-[11px] font-mono ${noonSnapshotReady ? 'text-gray-300' : 'text-gray-500'}`;
            }

            if (dailyStopLossNoteEl) {
                if (!noonSnapshotReady) {
                    dailyStopLossNoteEl.innerText = `今日午间快照未生成（${noonLossCheckTimeLabel} 自动记录）`;
                    dailyStopLossNoteEl.className = "text-[11px] text-gray-500 mt-1";
                } else if (recentLossCount > 0) {
                    dailyStopLossNoteEl.innerText = `建议全部止损，预计总亏损 ${stopLossTotal.toFixed(2)} U（占余额 ${stopLossPct.toFixed(2)}%）`;
                    dailyStopLossNoteEl.className = "text-[11px] text-rose-300 mt-1";
                } else {
                    dailyStopLossNoteEl.innerText = "午间快照正常：无浮亏仓位触发";
                    dailyStopLossNoteEl.className = "text-[11px] text-emerald-300 mt-1";
                }
            }

            if (dailyReviewNoteEl) {
                if (!noonReviewReady) {
                    dailyReviewNoteEl.innerText = `夜间复盘未生成（${noonReviewTimeLabel} 自动记录），请看左侧对比表。`;
                    dailyReviewNoteEl.className = "text-[11px] text-gray-500 mt-1";
                } else if (!noonSnapshotReady) {
                    dailyReviewNoteEl.innerText = "今日无午间快照，左侧对比表仅供历史参考。";
                    dailyReviewNoteEl.className = "text-[11px] text-gray-400 mt-1";
                } else if (noonReviewNotCutCount <= 0) {
                    dailyReviewNoteEl.innerText = "今日复盘：午间风险币已处理或离场，详见左侧对比表。";
                    dailyReviewNoteEl.className = "text-[11px] text-emerald-300 mt-1";
                } else if (noonReviewDeltaPnl > 0) {
                    dailyReviewNoteEl.innerText = `今日复盘：不砍更差，PnL 低了 ${noonReviewDeltaPnl.toFixed(2)} U（看左侧明细）。`;
                    dailyReviewNoteEl.className = "text-[11px] text-emerald-300 mt-1";
                } else if (noonReviewDeltaPnl < 0) {
                    dailyReviewNoteEl.innerText = `今日复盘：不砍更好，PnL 高出 ${Math.abs(noonReviewDeltaPnl).toFixed(2)} U（看左侧明细）。`;
                    dailyReviewNoteEl.className = "text-[11px] text-rose-300 mt-1";
                } else {
                    dailyReviewNoteEl.innerText = "今日复盘：两种处理结果接近，详见左侧对比表。";
                    dailyReviewNoteEl.className = "text-[11px] text-gray-300 mt-1";
                }
            }

            // Check Stale (> 48h = 2880 mins)
            let hasStale = positions.some(p => !p.is_long_term && (p.holding_minutes || 0) > 2880);
            if (staleEl) {
                if (hasStale) {
                     staleEl.innerText = "WARNING";
                     staleEl.className = "px-2 py-1 rounded text-[10px] font-bold bg-rose-500/10 text-rose-400 border border-rose-500/20 animate-pulse";
                } else {
                     staleEl.innerText = "PASS";
                     staleEl.className = "px-2 py-1 rounded text-[10px] font-bold bg-emerald-500/10 text-emerald-400 border border-emerald-500/20";
                }
            }

            // Check Recent Loss (24h)
            if (lossEl) {
                if (!noonSnapshotReady) {
                     lossEl.innerText = `WAIT ${noonLossCheckTimeLabel}`;
                     lossEl.className = "px-2 py-1 rounded text-[10px] font-bold bg-gray-800 text-gray-500 border border-gray-700";
                } else if (recentLossCount > 0) {
                     lossEl.innerText = recentLossCount + " FAILED";
                     lossEl.className = "px-2 py-1 rounded text-[10px] font-bold bg-rose-500/10 text-rose-400 border border-rose-500/20 animate-pulse";
                } else {
                     lossEl.innerText = "PASS";
                     lossEl.className = "px-2 py-1 rounded text-[10px] font-bold bg-emerald-500/10 text-emerald-400 border border-emerald-500/20";
                }
            }

            // Check Cap (> 5 Symbols)
            if (capEl) {
                 if (uniqueSymbolCount > 5) {
                     capEl.innerText = "RISK: " + uniqueSymbolCount;
                     capEl.className = "px-2 py-1 rounded text-[10px] font-bold bg-amber-500/10 text-amber-400 border border-amber-500/20 animate-pulse";
                 } else {
                     capEl.innerText = "PASS";
                     capEl.className = "px-2 py-1 rounded text-[10px] font-bold bg-emerald-500/10 text-emerald-400 border border-emerald-500/20";
                 }
            }
        }

        const HIDDEN_UPDATE_INTERVAL = 120000; // 2 minutes when tab is backgrounded
        let updateTimer = null;
        let lastSuccessfulFetch = 0;
        let pollInFlight = false;

        function clearUpdateTimer() {
            if (updateTimer !== null) {
                clearTimeout(updateTimer);
                updateTimer = null;
            }
        }

        function getPollingInterval() {
            return document.visibilityState === 'hidden'
                ? HIDDEN_UPDATE_INTERVAL
                : UPDATE_INTERVAL;
        }

        function scheduleNextFetch(delay = getPollingInterval()) {
            clearUpdateTimer();
            updateTimer = setTimeout(() => {
                updateTimer = null;
                runPollCycle();
            }, delay);
        }

        async function runPollCycle() {
            if (pollInFlight) return;
            pollInFlight = true;
            clearUpdateTimer();
            try {
                const coreOk = await fetchData();
                if (coreOk) {
                    lastSuccessfulFetch = Date.now();
                }
            } catch (error) {
                console.error("Polling cycle error:", error);
                logToTerminal(`轮询异常: ${error.message}`, "error");
            } finally {
                pollInFlight = false;
                scheduleNextFetch(getPollingInterval());
            }
        }

        function handleVisibilityChange() {
            if (document.visibilityState === 'visible') {
                const elapsed = Date.now() - lastSuccessfulFetch;
                if (lastSuccessfulFetch === 0 || elapsed >= UPDATE_INTERVAL) {
                    runPollCycle();
                } else {
                    scheduleNextFetch(Math.max(1000, UPDATE_INTERVAL - elapsed));
                }
            } else {
                scheduleNextFetch(HIDDEN_UPDATE_INTERVAL);
            }
        }

        const onViewportChange = debounce(() => {
            if (latestOpenPositionsData) {
                renderOpenPositions(latestOpenPositionsData);
            }
            if (latestNoonReviewHistoryData && Array.isArray(latestNoonReviewHistoryData.rows) && latestNoonReviewHistoryData.rows.length > 0) {
                renderNoonReviewHistory(latestNoonReviewHistoryData);
            }
        }, 100);
        if (typeof mobileMediaQuery.addEventListener === 'function') {
            mobileMediaQuery.addEventListener('change', onViewportChange);
        } else if (typeof mobileMediaQuery.addListener === 'function') {
            mobileMediaQuery.addListener(onViewportChange);
        }

        document.addEventListener('visibilitychange', handleVisibilityChange);

        function startUpdateCycle() {
            runPollCycle();
        }

        // --- Start ---
        logToTerminal("监控系统初始化...");
        startUpdateCycle();
})(window);

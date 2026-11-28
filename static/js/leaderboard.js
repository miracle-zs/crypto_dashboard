(()=>{(function(J){"use strict";var ne,oe;let{escapeHtml:Rt,fetchJson:jt,initThemeToggle:qt,isDesktopViewport:M,watchDesktopViewport:Ot,setupTablistKeyboard:K}=J,$=typeof Rt=="function"?Rt:t=>String(t!=null?t:""),F=document.getElementById("btn-refresh"),P=document.getElementById("status-text"),se=document.getElementById("last-updated"),Dt=document.getElementById("metric-top"),Vt=document.getElementById("metric-date"),Ut=document.getElementById("metric-time"),G=document.getElementById("gainers-title"),Y=document.getElementById("losers-title"),Q=document.getElementById("leaderboard-body"),X=document.getElementById("leaderboard-cards"),Z=document.getElementById("losers-body"),tt=document.getElementById("losers-cards"),mt={7:{summary:document.getElementById("rebound-7-summary"),window:document.getElementById("rebound-7-window"),body:document.getElementById("rebound-7-body"),cards:document.getElementById("rebound-7-cards")},30:{summary:document.getElementById("rebound-30-summary"),window:document.getElementById("rebound-30-window"),body:document.getElementById("rebound-30-body"),cards:document.getElementById("rebound-30-cards")},60:{summary:document.getElementById("rebound-60-summary"),window:document.getElementById("rebound-60-window"),body:document.getElementById("rebound-60-body"),cards:document.getElementById("rebound-60-cards")},365:{summary:document.getElementById("rebound-365-summary"),window:document.getElementById("rebound-365-window"),body:document.getElementById("rebound-365-body"),cards:document.getElementById("rebound-365-cards")}},pt=document.getElementById("losers-hit-summary"),ft=document.getElementById("losers-hit-symbols"),yt=document.getElementById("metric2-summary"),bt=document.getElementById("metric2-hit-symbols"),ht=document.getElementById("metric2-sample-note"),gt=document.getElementById("metric2-continuation-pool"),R=document.getElementById("metric2-body"),j=document.getElementById("metric2-cards"),xt=document.getElementById("metric3-summary"),_t=document.getElementById("metric3-sample-note"),$t=document.getElementById("metric3-dist-label"),vt=document.getElementById("metric3-dist-neg"),Ct=document.getElementById("metric3-dist-mid"),Et=document.getElementById("metric3-dist-pos"),q=document.getElementById("metric3-body"),O=document.getElementById("metric3-cards"),et=document.getElementById("metrics-history-body"),nt=document.getElementById("metrics-history-cards"),A=document.getElementById("snapshot-date"),I=document.getElementById("btn-mobile-gainers"),H=document.getElementById("btn-mobile-losers"),Wt=document.getElementById("panel-gainers"),zt=document.getElementById("panel-losers"),Tt=Array.from(document.querySelectorAll("[data-metric-tab]")),Jt={m2:document.getElementById("metric-panel-m2"),m3:document.getElementById("metric-panel-m3"),history:document.getElementById("metric-panel-history")},Bt=Array.from(document.querySelectorAll("[data-rebound-tab]")),Kt={7:document.getElementById("rebound-panel-7"),30:document.getElementById("rebound-panel-30"),60:document.getElementById("rebound-panel-60"),365:document.getElementById("rebound-panel-365")},Gt=document.querySelector(".leaderboard-main");typeof qt=="function"&&qt(),J.lucide&&typeof J.lucide.createIcons=="function"&&Gt&&J.lucide.createIcons({nodes:[Gt],attrs:{"stroke-width":1.6}});let D=null,V=null,wt,It,U,ot={};async function st(t){if(typeof jt=="function")return jt(t);let e=await fetch(t);if(!e.ok)throw new Error(`HTTP ${e.status}`);return e.json()}function C(t,e,o,n){let r=$(n);M()?t&&(t.innerHTML=`<tr><td class="px-4 py-6 text-center text-slate-500" colspan="${o}">${r}</td></tr>`):e&&(e.innerHTML=`<div class="text-center text-xs text-slate-500 py-4">${r}</div>`)}function dt(t){if(t==null||t==="")return"--";let e=Number(t);return Number.isFinite(e)?e>=1e9?`${(e/1e9).toFixed(2)}B`:e>=1e6?`${(e/1e6).toFixed(1)}M`:e>=1e3?`${(e/1e3).toFixed(1)}K`:e.toFixed(0):"--"}function Nt(t){if(t==null||t==="")return"--";let e=Number(t);return Number.isFinite(e)?`${e>=0?"+":""}${e.toFixed(2)}%`:"--"}function B(t){if(t==null||t==="")return"--";let e=Number(t);return!Number.isFinite(e)||e<=0?"--":e>=1e3?e.toLocaleString(void 0,{maximumFractionDigits:2}):e>=1?e.toFixed(4):e.toFixed(6)}function h(t){if(t==null||t==="")return"--";let e=Number(t);return Number.isFinite(e)?`${e.toFixed(2)}%`:"--"}function N(t){return Nt(t)}function rt(t){if(t==null||t==="")return"rank-flat";let e=Number(t);return Number.isFinite(e)?e<0?"rank-down":e>0?"rank-up":"rank-flat":"rank-flat"}function at(t){let e=t!=="losers";Wt&&Wt.classList.toggle("mobile-board-hidden",!e),zt&&zt.classList.toggle("mobile-board-hidden",e),I&&(I.classList.toggle("active",e),I.setAttribute("aria-selected",String(e))),H&&(H.classList.toggle("active",!e),H.setAttribute("aria-selected",String(!e)))}function Yt(t,e){t&&(e?t.removeAttribute("hidden"):t.setAttribute("hidden","until-found"))}function ct(t){Tt.forEach(e=>{let o=e.dataset.metricTab===t;e.classList.toggle("active",o),e.setAttribute("aria-selected",String(o)),e.setAttribute("tabindex",o?"0":"-1")}),Object.entries(Jt).forEach(([e,o])=>{Yt(o,e===t)})}function it(t){let e=String(t);Bt.forEach(o=>{let n=o.dataset.reboundTab===e;o.setAttribute("aria-selected",String(n)),o.setAttribute("tabindex",n?"0":"-1")}),Object.entries(Kt).forEach(([o,n])=>{Yt(n,o===e)})}function Qt(t){if(!pt||!ft)return;let e=Number((t==null?void 0:t.hits)||0),o=Number((t==null?void 0:t.base_count)||0),n=(t==null?void 0:t.prev_snapshot_date)||"--",r=Array.isArray(t==null?void 0:t.symbols)?t.symbols.filter(Boolean):[];if(o<=0){pt.textContent="\u547D\u4E2D --/-- \xB7 \u6982\u7387 --",ft.textContent="\u547D\u4E2D symbols: --\uFF08\u7F3A\u5C11\u524D\u4E00\u65E5\u6DA8\u5E45\u699C\u5FEB\u7167\uFF09";return}pt.textContent=`\u547D\u4E2D ${e}/${o} \xB7 \u6982\u7387 ${h(t==null?void 0:t.probability_pct)}`,ft.textContent=`\u5BF9\u6BD4 ${n} \u6DA8\u5E45\u699C \xB7 \u547D\u4E2D symbols: ${r.length?r.join(", "):"--"}`}function kt(t){var b,w,v;if(!yt||!bt||!ht||!gt||!R||!j)return;wt=t,R.innerHTML="",j.innerHTML="";let e=(t==null?void 0:t.base_snapshot_date)||"--",o=Number((t==null?void 0:t.sample_size)||0),n=Number((t==null?void 0:t.evaluated_count)||0),r=Number((t==null?void 0:t.hits)||0),u=Number(t==null?void 0:t.threshold_pct),m=Array.isArray(t==null?void 0:t.details)?t.details:[],d=Array.isArray(t==null?void 0:t.hit_symbols)?t.hit_symbols:[];if(n<=0){yt.textContent="\u547D\u4E2D --/-- \xB7 \u6982\u7387 --",bt.textContent="\u547D\u4E2D symbols: --",ht.textContent=o>0?`\u57FA\u4E8E ${e} \u6DA8\u5E45\u699CTop${o} \xB7 \u5F53\u524D\u5FEB\u7167\u7F3A\u5C11\u6709\u6548\u6B21\u65E5\u6DA8\u8DCC\u5E45`:"\u6837\u672C\u4FE1\u606F: \u7F3A\u5C11\u524D\u4E00\u65E5\u6DA8\u5E45\u699C\u5FEB\u7167",gt.textContent="\u5EF6\u7EED\u4E0A\u6DA8\u6C60: --",C(R,j,5,"\u6682\u65E0\u6B21\u65E5\u8DCC\u7834 -10% \u7EDF\u8BA1\u6570\u636E");return}yt.textContent=`\u547D\u4E2D ${r}/${n} \xB7 \u6982\u7387 ${h(t==null?void 0:t.probability_pct)}`,bt.textContent=`\u547D\u4E2D symbols: ${d.length?d.map(s=>`${s.symbol}(${N(s.next_change_pct)})`).join(", "):"--"}`,ht.textContent=`\u57FA\u4E8E ${e} \u6DA8\u5E45\u699CTop${o} \xB7 \u6709\u6548\u6837\u672C ${n} \xB7 \u9608\u503C ${N(u)}`;let f=Array.isArray((b=t==null?void 0:t.continuation_pool)==null?void 0:b.rows)?t.continuation_pool.rows:[],y=f.slice(0,8).map(s=>{let p=(s==null?void 0:s.symbol)||"--",g=N(s==null?void 0:s.next_change_pct),x=s!=null&&s.today_gainer_rank?`#${s.today_gainer_rank}`:"-";return`${p}(${g},\u4ECA\u65E5\u699C\u4F4D${x})`}),l=Number(((w=t==null?void 0:t.continuation_pool)==null?void 0:w.still_up_count)||f.length||0),a=Number(((v=t==null?void 0:t.continuation_pool)==null?void 0:v.still_in_gainers_top_count)||0);if(gt.textContent=f.length>0?`\u5EF6\u7EED\u4E0A\u6DA8\u6C60: ${l} \u4E2A\uFF08\u4ECD\u5728\u4ECA\u65E5\u6DA8\u5E45\u699C ${a} \u4E2A\uFF09 \xB7 ${y.join(", ")}`:"\u5EF6\u7EED\u4E0A\u6DA8\u6C60: 0 \u4E2A",m.length===0){C(R,j,5,"\u6682\u65E0\u660E\u7EC6\u6570\u636E");return}let c=M(),i=document.createDocumentFragment();m.forEach(s=>{let p=s.is_hit?'<span class="metric-hit-badge">YES</span>':'<span class="metric-miss-badge">NO</span>',g=Number(s.next_change_pct)<=u?"rank-down":"rank-flat",x=$(s.prev_rank||"--"),E=$(s.symbol||"--"),T=N(s.prev_change_pct),L=N(s.next_change_pct);if(c){let _=document.createElement("tr");_.innerHTML=`
                    <td class="px-4 py-3 font-mono">${x}</td>
                    <td class="px-4 py-3 font-semibold">${E}</td>
                    <td class="px-4 py-3 text-right font-mono">${T}</td>
                    <td class="px-4 py-3 text-right font-mono ${g}">${L}</td>
                    <td class="px-4 py-3">${p}</td>
                `,i.appendChild(_)}else{let _=document.createElement("div");_.className="mobile-row",_.innerHTML=`
                    <div class="flex justify-between items-center mb-2">
                        <span class="font-mono text-xs">\u6628\u6392 #${x}</span>
                        ${p}
                    </div>
                    <div class="font-bold">${E}</div>
                    <div class="mt-1 text-xs text-slate-500">\u6628\u65E5\u6DA8\u5E45: ${T}</div>
                    <div class="mt-1 text-xs ${g}">\u6B21\u65E5\u6DA8\u8DCC: ${L}</div>
                `,i.appendChild(_)}}),c?R.appendChild(i):j.appendChild(i)}function Lt(t){if(!xt||!_t||!$t||!vt||!Ct||!Et||!q||!O)return;It=t,q.innerHTML="",O.innerHTML="";let e=(t==null?void 0:t.base_snapshot_date)||"--",o=Number((t==null?void 0:t.sample_size)||0),n=Number((t==null?void 0:t.evaluated_count)||0),r=Array.isArray(t==null?void 0:t.details)?t.details:[];if(n<=0){xt.textContent="\u4E0B\u8DCC\u5360\u6BD4 -- \xB7 <-10%\u5360\u6BD4 -- \xB7 >+10%\u5360\u6BD4 --",_t.textContent=o>0?`\u57FA\u4E8E ${e} \u6DA8\u5E45\u699CTop${o} \xB7 \u5F53\u524D\u5FEB\u7167\u7F3A\u5C1148h\u6709\u6548\u6837\u672C`:"\u6837\u672C\u4FE1\u606F: \u7F3A\u5C11\u4E24\u5929\u524D\u6DA8\u5E45\u699C\u5FEB\u7167",$t.textContent="--",vt.style.width="0%",Ct.style.width="0%",Et.style.width="0%",C(q,O,5,"\u6682\u65E0 48H \u6DA8\u8DCC\u7EDF\u8BA1\u6570\u636E");return}_t.textContent=`\u57FA\u4E8E ${e} \u6DA8\u5E45\u699CTop${o} \xB7 \u6709\u6548\u6837\u672C ${n}`;let u=r.map(s=>{var p;return Number((p=s.change_pct)!=null?p:s.return_pct)}).filter(s=>Number.isFinite(s)),m=u.filter(s=>s<0).length,d=u.filter(s=>s<-10).length,f=u.filter(s=>s>=-10&&s<=10).length,y=u.filter(s=>s>10).length,l=n>0?m*100/n:0,a=n>0?d*100/n:0,c=n>0?f*100/n:0,i=n>0?y*100/n:0;if(xt.textContent=`\u4E0B\u8DCC\u5360\u6BD4 ${h(l)} \xB7 <-10%\u5360\u6BD4 ${h(a)} \xB7 >+10%\u5360\u6BD4 ${h(i)}`,vt.style.width=`${a.toFixed(2)}%`,Ct.style.width=`${c.toFixed(2)}%`,Et.style.width=`${i.toFixed(2)}%`,$t.textContent=`<-10% ${d} \xB7 -10~+10% ${f} \xB7 >+10% ${y}`,r.length===0){C(q,O,5,"\u6682\u65E0 48H \u660E\u7EC6\u6570\u636E");return}let b=[...r].sort((s,p)=>{var E,T;let g=Number((E=s==null?void 0:s.change_pct)!=null?E:s==null?void 0:s.return_pct),x=Number((T=p==null?void 0:p.change_pct)!=null?T:p==null?void 0:p.return_pct);return Number.isFinite(g)&&Number.isFinite(x)?g-x:Number.isFinite(g)?-1:Number.isFinite(x)?1:Number((s==null?void 0:s.prev_rank)||9999)-Number((p==null?void 0:p.prev_rank)||9999)}),w=M(),v=document.createDocumentFragment();b.forEach(s=>{var W,z;let p=Number((W=s.change_pct)!=null?W:s.return_pct),g=Number.isFinite(p)?p<0?"rank-down":p>0?"rank-up":"rank-flat":"rank-flat",x=$(s.prev_rank||"--"),E=$(s.symbol||"--"),T=B(s.entry_price),L=B(s.current_price),_=N((z=s.change_pct)!=null?z:s.return_pct);if(w){let k=document.createElement("tr");k.innerHTML=`
                    <td class="px-4 py-3 font-mono">${x}</td>
                    <td class="px-4 py-3 font-semibold">${E}</td>
                    <td class="px-4 py-3 text-right font-mono">${T}</td>
                    <td class="px-4 py-3 text-right font-mono">${L}</td>
                    <td class="px-4 py-3 text-right font-mono ${g}">${_}</td>
                `,v.appendChild(k)}else{let k=document.createElement("div");k.className="mobile-row",k.innerHTML=`
                    <div class="flex justify-between items-center mb-2">
                        <span class="font-mono text-xs">\u6628\u6392 #${x}</span>
                        <span class="${g} font-bold">${_}</span>
                    </div>
                    <div class="font-bold">${E}</div>
                    <div class="mt-1 text-xs text-slate-500">\u8FDB\u573A\u4EF7: ${T}</div>
                    <div class="mt-1 text-xs text-slate-500">48h\u4EF7: ${L}</div>
                    <div class="mt-1 text-xs ${g}">48h\u6DA8\u8DCC\u5E45: ${_}</div>
                `,v.appendChild(k)}}),w?q.appendChild(v):O.appendChild(v)}function Mt(t){if(!et||!nt)return;if(U=Array.isArray(t)?t:[],et.innerHTML="",nt.innerHTML="",U.length===0){C(et,nt,6,"\u6682\u65E0\u5386\u53F2\u6307\u6807\u6570\u636E");return}let e=M(),o=document.createDocumentFragment();U.forEach(n=>{let r=$(n.snapshot_date||"--"),u=h(n.m1_prob_pct),m=h(n.m2_prob_pct),d=h(n.m3_lt_neg10_pct),f=h(n.m3_gt_pos10_pct),y=Number(n.m3_eval_count||0);if(e){let l=document.createElement("tr");l.innerHTML=`
                    <td class="px-4 py-3 font-mono">${r}</td>
                    <td class="px-4 py-3 text-right font-mono">${u}</td>
                    <td class="px-4 py-3 text-right font-mono">${m}</td>
                    <td class="px-4 py-3 text-right font-mono">${d}</td>
                    <td class="px-4 py-3 text-right font-mono">${f}</td>
                    <td class="px-4 py-3 text-right font-mono">${y}</td>
                `,o.appendChild(l)}else{let l=document.createElement("div");l.className="mobile-row",l.innerHTML=`
                    <div class="flex justify-between items-center mb-2">
                        <span class="font-mono text-xs">${r}</span>
                        <span class="text-xs text-slate-500">\u6837\u672C ${y}</span>
                    </div>
                    <div class="mt-1 text-xs text-slate-500">M1 \u8FDB\u8DCC\u5E45\u699C: ${u}</div>
                    <div class="mt-1 text-xs text-slate-500">M2 \u6B21\u65E5&lt;-10%: ${m}</div>
                    <div class="mt-1 text-xs text-slate-500">M3 &lt;-10%: ${d}</div>
                    <div class="mt-1 text-xs text-slate-500">M3 &gt;+10%: ${f}</div>
                `,o.appendChild(l)}}),e?et.appendChild(o):nt.appendChild(o)}async function Xt(){try{let t=await st("/api/leaderboard/metrics-history?limit=30");Mt(Array.isArray(t.rows)?t.rows:[])}catch(t){Mt([])}}function Ht(t){if(!Q||!X)return;if(D=Array.isArray(t)?t:[],Q.innerHTML="",X.innerHTML="",D.length===0){C(Q,X,7,"\u6682\u65E0\u6DA8\u5E45\u699C\u6570\u636E");return}let e=M(),o=document.createDocumentFragment();D.forEach((n,r)=>{var a,c;let u=n.is_held?'<span class="held-badge">\u5DF2\u6301\u4ED3</span>':"",m=rt(n.drawdown_from_7d_high_pct),d=rt(n.drawdown_from_window_high_pct),f=$(n.symbol||"--"),y=Nt(n.change),l=Number.isFinite(Number(n.change))?Number(n.change)<0?"rank-down":"rank-up":"rank-flat";if(e){let i=document.createElement("tr");i.innerHTML=`
                    <td class="px-4 py-3 font-mono">${r+1}</td>
                    <td class="px-4 py-3 font-semibold">${f} ${u}</td>
                    <td class="px-4 py-3 text-right font-mono">${B((a=n.last_price)!=null?a:n.price)}</td>
                    <td class="px-4 py-3 text-right ${l} font-bold">${y}</td>
                    <td class="px-4 py-3 text-right font-mono ${m}">${h(n.drawdown_from_7d_high_pct)}</td>
                    <td class="px-4 py-3 text-right font-mono ${d}">${h(n.drawdown_from_window_high_pct)}</td>
                    <td class="px-4 py-3 text-right font-mono">${dt(n.volume)}</td>
                `,o.appendChild(i)}else{let i=document.createElement("div");i.className="mobile-row",i.innerHTML=`
                    <div class="flex justify-between items-center mb-2">
                        <span class="font-mono text-xs">#${r+1}</span>
                        <span class="${l} font-bold">${y}</span>
                    </div>
                    <div class="font-bold">${f} ${u}</div>
                    <div class="mobile-core">
                        <div>
                            <div class="k">Price</div>
                            <div class="v">${B((c=n.last_price)!=null?c:n.price)}</div>
                        </div>
                        <div>
                            <div class="k">Change</div>
                            <div class="v ${l}">${y}</div>
                        </div>
                        <div>
                            <div class="k">24h Vol</div>
                            <div class="v">${dt(n.volume)}</div>
                        </div>
                    </div>
                    <details class="mobile-more">
                        <summary>\u5C55\u5F00\u8BE6\u60C5</summary>
                        <div class="mt-1 text-xs ${m}">\u8DDD7\u65E5\u9AD8\u70B9: ${h(n.drawdown_from_7d_high_pct)}</div>
                        <div class="mt-1 text-xs ${d}">\u8DDD\u7EDF\u8BA1\u7A97\u53E3\u9AD8\u70B9: ${h(n.drawdown_from_window_high_pct)}</div>
                    </details>
                `,o.appendChild(i)}}),e?Q.appendChild(o):X.appendChild(o)}function At(t){if(!Z||!tt)return;if(V=Array.isArray(t)?t:[],Z.innerHTML="",tt.innerHTML="",V.length===0){C(Z,tt,6,"\u6682\u65E0\u8DCC\u5E45\u699C\u6570\u636E");return}let e=M(),o=document.createDocumentFragment();V.forEach((n,r)=>{var c,i;let u=n.is_held?'<span class="held-badge">\u5DF2\u6301\u4ED3</span>':"",m=$(n.symbol||"--"),d=$(n.prev_gainer_rank||"--"),f=n.was_prev_gainer_top?`<span class="reversal-badge">\u6628\u6DA8#${d}</span>`:'<span class="text-xs text-slate-400">--</span>',y=n.was_prev_gainer_top?`\u662F (\u6628\u6DA8#${d})`:"\u5426",l=Nt(n.change),a=Number.isFinite(Number(n.change))?Number(n.change)>0?"rank-up":"rank-down":"rank-flat";if(e){let b=document.createElement("tr");b.innerHTML=`
                    <td class="px-4 py-3 font-mono">${r+1}</td>
                    <td class="px-4 py-3 font-semibold">${m} ${u}</td>
                    <td class="px-4 py-3 text-right font-mono">${B((c=n.last_price)!=null?c:n.price)}</td>
                    <td class="px-4 py-3 text-right ${a} font-bold">${l}</td>
                    <td class="px-4 py-3 text-right font-mono">${dt(n.volume)}</td>
                    <td class="px-4 py-3">${f}</td>
                `,o.appendChild(b)}else{let b=document.createElement("div");b.className="mobile-row",b.innerHTML=`
                    <div class="flex justify-between items-center mb-2">
                        <span class="font-mono text-xs">#${r+1}</span>
                        <span class="${a} font-bold">${l}</span>
                    </div>
                    <div class="font-bold">${m} ${u}</div>
                    <div class="mobile-core">
                        <div>
                            <div class="k">Price</div>
                            <div class="v">${B((i=n.last_price)!=null?i:n.price)}</div>
                        </div>
                        <div>
                            <div class="k">Change</div>
                            <div class="v ${a}">${l}</div>
                        </div>
                        <div>
                            <div class="k">24h Vol</div>
                            <div class="v">${dt(n.volume)}</div>
                        </div>
                    </div>
                    <details class="mobile-more">
                        <summary>\u5C55\u5F00\u8BE6\u60C5</summary>
                        <div class="mt-1 text-xs text-slate-500">\u6628\u6DA8\u5E45\u699CTop10: ${y}</div>
                    </details>
                `,o.appendChild(b)}}),e?Z.appendChild(o):tt.appendChild(o)}function Zt(t,e){let o=mt[t];if(!(o!=null&&o.body)||!(o!=null&&o.cards))return;let n=Array.isArray(e)?e:[];ot[t]=n;let r=o.body,u=o.cards,m=`low_${t}d`,d=`low_${t}d_at_utc`,f=`rebound_${t}d_pct`;if(r.innerHTML="",u.innerHTML="",n.length===0){C(r,u,8,`\u6682\u65E0 ${t}D \u53CD\u5F39\u699C\u6570\u636E`);return}let y=M(),l=document.createDocumentFragment();n.forEach((a,c)=>{var W,z,k;let i=Number(t)===7,b=(W=a[m])!=null?W:i?a.low_14d:void 0,w=(z=a[d])!=null?z:i?a.low_14d_at_utc:void 0,v=(k=a[f])!=null?k:i?a.rebound_14d_pct:void 0,s=Number(v),p=Number.isFinite(s)?s>=0?"rank-up":"rank-down":"rank-flat",g=rt(a.drawdown_from_7d_high_pct),x=rt(a.drawdown_from_window_high_pct),E=a.is_held?'<span class="held-badge">\u5DF2\u6301\u4ED3</span>':"",T=$(a.rank||c+1),L=$(a.symbol||"--"),_=$(w||"--");if(y){let S=document.createElement("tr");S.innerHTML=`
                    <td class="px-4 py-3 font-mono">${T}</td>
                    <td class="px-4 py-3 font-semibold">${L} ${E}</td>
                    <td class="px-4 py-3 text-right font-mono">${B(b)}</td>
                    <td class="px-4 py-3 text-right font-mono">${B(a.current_price)}</td>
                    <td class="px-4 py-3 text-right ${p} font-bold">${N(v)}</td>
                    <td class="px-4 py-3 text-right font-mono ${g}">${h(a.drawdown_from_7d_high_pct)}</td>
                    <td class="px-4 py-3 text-right font-mono ${x}">${h(a.drawdown_from_window_high_pct)}</td>
                    <td class="px-4 py-3 text-right font-mono">${_}</td>
                `,l.appendChild(S)}else{let S=document.createElement("div");S.className="mobile-row",S.innerHTML=`
                    <div class="flex justify-between items-center mb-2">
                        <span class="font-mono text-xs">#${T}</span>
                        <span class="${p} font-bold">${N(v)}</span>
                    </div>
                    <div class="font-bold">${L} ${E}</div>
                    <div class="mobile-core">
                        <div>
                            <div class="k">${t}D Low</div>
                            <div class="v">${B(b)}</div>
                        </div>
                        <div>
                            <div class="k">Current</div>
                            <div class="v">${B(a.current_price)}</div>
                        </div>
                        <div>
                            <div class="k">Rebound</div>
                            <div class="v ${p}">${N(v)}</div>
                        </div>
                    </div>
                    <details class="mobile-more">
                        <summary>\u5C55\u5F00\u8BE6\u60C5</summary>
                        <div class="mt-2 text-xs text-slate-500">\u4F4E\u70B9\u65E5\u671F(UTC): ${_}</div>
                        <div class="mt-1 text-xs ${g}">\u8DDD7\u65E5\u9AD8\u70B9: ${h(a.drawdown_from_7d_high_pct)}</div>
                        <div class="mt-1 text-xs ${x}">\u8DDD\u7EDF\u8BA1\u7A97\u53E3\u9AD8\u70B9: ${h(a.drawdown_from_window_high_pct)}</div>
                    </details>
                `,l.appendChild(S)}}),y?r.appendChild(l):u.appendChild(l)}function te(t){let e=mt[t];!(e!=null&&e.summary)||!(e!=null&&e.window)||!(e!=null&&e.body)||!(e!=null&&e.cards)||(e.summary.textContent="Loading...",e.window.textContent="\u6B63\u5728\u52A0\u8F7D\u53CD\u5F39\u5FEB\u7167...",e.body.innerHTML="",e.cards.innerHTML="",C(e.body,e.cards,8,`\u6B63\u5728\u52A0\u8F7D ${t}D \u53CD\u5F39\u5FEB\u7167...`))}let lt=0,ut=[7,30,60,365],St={7:0,30:0,60:0,365:0};async function Ft(t,e){var l,a;let o=mt[t];if(!(o!=null&&o.summary)||!(o!=null&&o.window)||!(o!=null&&o.body)||!(o!=null&&o.cards))return;let n=++St[t],r=o.summary,u=o.window,m=o.body,d=o.cards;te(t);let f=`${t}d`,y=e?`/api/rebound-${f}?date=${encodeURIComponent(e)}`:`/api/rebound-${f}`;try{let c=await st(y);if(n!==St[t])return;if(!c.ok){delete ot[t];let w=c.message||`\u6682\u65E0${t}D\u53CD\u5F39\u5FEB\u7167`;r.textContent="Top -- \xB7 --",u.textContent=w,m.innerHTML="",d.innerHTML="",C(m,d,8,w);return}let i=(a=(l=c.top_count)!=null?l:c.top)!=null?a:Array.isArray(c.rows)?c.rows.length:0,b=Number(i||0);r.textContent=`Top ${b} \xB7 ${c.snapshot_date||"--"} ${(c.snapshot_time||"").split(" ").slice(1).join(" ")||"--"}`,u.textContent=`Window ${c.window_start_utc||"--"} UTC \u2192 snapshot`,Zt(t,Array.isArray(c.rows)?c.rows:[])}catch(c){if(n!==St[t])return;delete ot[t];let i=`\u52A0\u8F7D\u5931\u8D25: ${c.message||c}`;r.textContent="Top -- \xB7 --",u.textContent=i,m.innerHTML="",d.innerHTML="",C(m,d,8,i)}}async function de(){try{let t=await st("/api/leaderboard/dates?limit=120"),e=Array.isArray(t.dates)?t.dates:[];A.innerHTML='<option value="">LATEST</option>';let o=document.createDocumentFragment();e.forEach(n=>{let r=document.createElement("option");r.value=n,r.textContent=n,o.appendChild(r)}),A.appendChild(o)}catch(t){P.textContent=`\u52A0\u8F7D\u65E5\u671F\u5217\u8868\u5931\u8D25: ${t.message||t}`}}function ee(){Dt.textContent="--",Vt.textContent="--",Ut.textContent="--",G&&(G.textContent="GAINERS TOP N"),Y&&(Y.textContent="LOSERS TOP N"),Ht([]),At([]),Qt(null),kt(null),Lt(null)}async function Pt(){var o,n,r,u;let t=++lt;F.disabled=!0,P.textContent="\u6B63\u5728\u8BFB\u53D6\u5FEB\u7167...",ut.forEach(te);let e=A.value;try{let m=e?`/api/leaderboard?date=${encodeURIComponent(e)}`:"/api/leaderboard",d=await st(m);if(t!==lt)return;if(!d.ok){P.textContent=`\u52A0\u8F7D\u5931\u8D25: ${d.message||d.reason||"unknown"}`,ee(),await Promise.all(ut.map(b=>Ft(b,e)));return}Dt.textContent=d.top,Vt.textContent=d.snapshot_date,Ut.textContent=(d.snapshot_time||"").split(" ").slice(1).join(" ")||"--";let f=Number((n=(o=d.gainers_top_count)!=null?o:d.top)!=null?n:0),y=Number((u=(r=d.losers_top_count)!=null?r:(d.losers_rows||[]).length)!=null?u:0);G&&(G.textContent=`GAINERS TOP ${f||"N"}`),Y&&(Y.textContent=`LOSERS TOP ${y||"N"}`),P.textContent=`\u5FEB\u7167\u65E5\u671F: ${d.snapshot_date} \xB7 \u8BA1\u7B97\u533A\u95F4: ${d.window_start_utc} UTC \u81F3\u5FEB\u7167\u65F6\u523B`,se.textContent=d.snapshot_time;let l=d.rows||[],a=d.losers_rows||[];Ht(l),At(a),Qt(d.losers_reversal||null);let c=d.next_day_drop_metric||null;c&&!c.continuation_pool&&(c.continuation_pool=d.continuation_pool||null),kt(c),Lt(d.change_48h_metric||d.short_48h_metric||d.hold_48h_metric||null);let i=()=>Promise.allSettled(ut.map(b=>Ft(b,e)));typeof requestIdleCallback=="function"?requestIdleCallback(()=>i(),{timeout:1500}):setTimeout(i,0)}catch(m){if(t!==lt)return;P.textContent=`\u8BF7\u6C42\u5F02\u5E38: ${m.message||m}`,ee(),setTimeout(()=>Promise.allSettled(ut.map(d=>Ft(d,e))),0)}finally{t===lt&&(F.disabled=!1)}}F==null||F.addEventListener("click",()=>{Pt(),Xt()}),A==null||A.addEventListener("change",Pt),I==null||I.addEventListener("click",()=>at("gainers")),H==null||H.addEventListener("click",()=>at("losers")),Tt.forEach(t=>{t.addEventListener("click",()=>ct(t.dataset.metricTab||"m2"))}),Bt.forEach(t=>{t.addEventListener("click",()=>it(t.dataset.reboundTab||"7"))}),Object.entries(Kt).forEach(([t,e])=>{e==null||e.addEventListener("beforematch",()=>it(t))}),Object.entries(Jt).forEach(([t,e])=>{e==null||e.addEventListener("beforematch",()=>ct(t))}),typeof K=="function"&&(K(I==null?void 0:I.parentElement,t=>{at(t===H?"losers":"gainers")}),K((ne=Bt[0])==null?void 0:ne.parentElement,t=>{it(t.dataset.reboundTab||"7")}),K((oe=Tt[0])==null?void 0:oe.parentElement,t=>{ct(t.dataset.metricTab||"m2")})),typeof Ot=="function"&&Ot(()=>{D!==null&&Ht(D),V!==null&&At(V),wt!==void 0&&kt(wt),It!==void 0&&Lt(It),U!==void 0&&Mt(U),Object.entries(ot).forEach(([t,e])=>{Zt(Number(t),e)})}),at("gainers"),it("7"),ct("m2"),(async()=>(await de(),await Promise.all([Pt(),Xt()])))()})(window);})();

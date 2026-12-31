(() => {
    const sseBadge = document.getElementById("sseBadge");
    const hdrLeader = document.getElementById("hdrLeader");
    const hdrQuorum = document.getElementById("hdrQuorum");
    const hdrTerm = document.getElementById("hdrTerm");
    const linksSvg = document.getElementById("linksSvg");
    const nodesLayer = document.getElementById("nodesLayer");
    const walRows = document.getElementById("walRows");
    const kvTableBody = document.getElementById("kvTableBody");
    const kvCount = document.getElementById("kvCount");
    const kvOutput = document.getElementById("kvOutput");
    const eventList = document.getElementById("eventList");
    const keyInput = document.getElementById("kvKey");
    const valueInput = document.getElementById("kvValue");
    const expectedInput = document.getElementById("kvExpected");
    const linearizableToggle = document.getElementById("linearizableToggle");
    const sparklineSvg = document.getElementById("sparklineSvg");
    const latencySummary = document.getElementById("latencySummary");

    const SVG_W = 760;
    const SVG_H = 400;

    function layoutPositions(count) {
        if (count === 1) return [{ x: SVG_W / 2, y: SVG_H / 2 }];
        if (count === 3) {
            return [
                { x: SVG_W / 2, y: 92 },
                { x: 185, y: 298 },
                { x: SVG_W - 185, y: 298 }
            ];
        }
        const cx = SVG_W / 2;
        const cy = SVG_H / 2 + 6;
        const rx = 250;
        const ry = 132;
        const pts = [];
        for (let i = 0; i < count; i++) {
            const angle = -Math.PI / 2 + (2 * Math.PI * i) / count;
            pts.push({ x: cx + rx * Math.cos(angle), y: cy + ry * Math.sin(angle) });
        }
        return pts;
    }

    function escapeHtml(str) {
        return String(str ?? "")
            .replaceAll("&", "&amp;")
            .replaceAll("<", "&lt;")
            .replaceAll(">", "&gt;")
            .replaceAll('"', "&quot;");
    }

    function fmtTime(ms) {
        return new Date(ms).toTimeString().slice(0, 8);
    }

    function render(state) {
        const maxTerm = state.nodes.reduce((m, n) => Math.max(m, n.currentTerm), 0);
        hdrLeader.textContent = state.leaderId || "—";
        hdrQuorum.textContent = `${state.quorumSize}/${state.clusterSize}`;
        hdrTerm.textContent = String(maxTerm);

        const positions = layoutPositions(state.nodes.length);
        renderTopology(state, positions);
        renderWalRows(state);
        renderKvTable(state.kv || {});
        renderSparkline(state.latenciesMs || []);
        renderEvents(state.events || []);
    }

    function renderTopology(state, positions) {
        const nodes = state.nodes;
        const svgParts = [];

        for (let i = 0; i < nodes.length; i++) {
            for (let j = i + 1; j < nodes.length; j++) {
                const a = nodes[i];
                const b = nodes[j];
                const p1 = positions[i];
                const p2 = positions[j];
                const partitioned = (a.partitionedFrom || []).includes(b.nodeId)
                    || (b.partitionedFrom || []).includes(a.nodeId);
                const dead = !a.alive || !b.alive;
                const leaderLink = !dead && !partitioned && (a.role === "LEADER" || b.role === "LEADER");

                let stroke = "rgba(148,163,184,0.34)";
                let dash = "";
                let width = "2";
                if (partitioned) {
                    stroke = "rgba(239,68,68,0.88)";
                    dash = 'stroke-dasharray="7 6"';
                    width = "2.5";
                } else if (dead) {
                    stroke = "rgba(100,116,139,0.22)";
                    dash = 'stroke-dasharray="4 6"';
                } else if (leaderLink) {
                    stroke = "rgba(16,185,129,0.68)";
                    width = "2.6";
                }

                svgParts.push(`<line x1="${p1.x}" y1="${p1.y}" x2="${p2.x}" y2="${p2.y}" stroke="${stroke}" stroke-width="${width}" ${dash}/>`);
                // Invisible wide clickable line to toggle pairwise link partition
                svgParts.push(`<line class="link-hit" data-a="${escapeHtml(a.nodeId)}" data-b="${escapeHtml(b.nodeId)}" data-part="${partitioned}" x1="${p1.x}" y1="${p1.y}" x2="${p2.x}" y2="${p2.y}" stroke="transparent" stroke-width="18"><title>${partitioned ? "Click to HEAL" : "Click to PARTITION"} ${escapeHtml(a.nodeId)} ↔ ${escapeHtml(b.nodeId)}</title></line>`);

                if (leaderLink) {
                    const from = a.role === "LEADER" ? p1 : p2;
                    const to = a.role === "LEADER" ? p2 : p1;
                    svgParts.push(`<circle r="4" fill="#34d399" opacity="0.9"><animateMotion dur="1.4s" repeatCount="indefinite" path="M${from.x},${from.y} L${to.x},${to.y}"/></circle>`);
                }
                if (partitioned) {
                    const mx = (p1.x + p2.x) / 2;
                    const my = (p1.y + p2.y) / 2;
                    svgParts.push(`<circle cx="${mx}" cy="${my}" r="10" fill="#450a0a" stroke="#ef4444" stroke-width="1.5"/>`);
                    svgParts.push(`<text x="${mx}" y="${my + 4}" text-anchor="middle" fill="#fca5a5" font-size="11" font-family="monospace">×</text>`);
                }
            }
        }
        linksSvg.innerHTML = svgParts.join("");

        nodesLayer.innerHTML = nodes.map((n, idx) => {
            const pos = positions[idx];
            const leftPct = (pos.x / SVG_W) * 100;
            const topPct = (pos.y / SVG_H) * 100;
            const roleClass = n.alive ? n.role : "DEAD";
            const isPartitioned = (n.partitionedFrom || []).length > 0;
            const killOrRestartBtn = n.alive
                ? `<button class="btn btn-xs btn-danger" data-action="kill" data-node="${escapeHtml(n.nodeId)}">Kill</button>`
                : `<button class="btn btn-xs btn-primary" data-action="restart" data-node="${escapeHtml(n.nodeId)}">Restart</button>`;
            const partBtn = isPartitioned
                ? `<button class="btn btn-xs btn-info" data-action="heal" data-node="${escapeHtml(n.nodeId)}">Heal</button>`
                : `<button class="btn btn-xs btn-warn" data-action="isolate" data-node="${escapeHtml(n.nodeId)}">Isolate</button>`;

            return `
                <div class="node-card role-${roleClass}" style="left:${leftPct}%; top:${topPct}%">
                    <div class="node-top">
                        <span class="node-name">${escapeHtml(n.nodeId)}</span>
                        <span class="role-badge badge-${roleClass}">${roleClass}</span>
                    </div>
                    <div class="node-meta">
                        <span>T:<strong>${n.currentTerm}</strong></span>
                        <span>Vote:<strong>${escapeHtml(n.votedFor || "—")}</strong></span>
                        <span>Cmt:<strong>${n.commitIndex}</strong></span>
                        <span>Snap:<strong>${n.baseIndex || 0}</strong></span>
                        <span>Log:<strong>${n.lastLogIndex}</strong></span>
                        <span>WAL:<strong>${n.walBytes}B</strong></span>
                    </div>
                    <div class="node-controls">
                        ${killOrRestartBtn}
                        ${partBtn}
                    </div>
                </div>
            `;
        }).join("");
    }

    function renderWalRows(state) {
        walRows.innerHTML = state.nodes.map(n => {
            const entries = n.recentEntries || [];
            const chips = entries.length === 0
                ? `<span class="badge-muted">${n.alive ? (n.baseIndex > 0 ? `(compacted ≤ ${n.baseIndex})` : "(empty log)") : "(node stopped)"}</span>`
                : entries.map(e => {
                    const cls = e.committed ? "" : " uncommitted";
                    let label = e.type === "NOOP"
                        ? `#${e.index} T${e.term} NOOP`
                        : e.type === "DELETE"
                            ? `#${e.index} T${e.term} DEL ${e.key}`
                            : e.type === "CAS"
                                ? `#${e.index} T${e.term} CAS ${e.key}->${e.value}`
                                : e.type === "INCR"
                                    ? `#${e.index} T${e.term} INCR ${e.key}`
                                    : `#${e.index} T${e.term} ${e.key}=${e.value}`;
                    return `<span class="wal-entry type-${e.type}${cls}" title="${escapeHtml(label)}">${escapeHtml(label)}</span>`;
                }).join("");
            return `
                <div class="wal-row">
                    <div class="wal-label">${escapeHtml(n.nodeId)}<small>cmt=${n.commitIndex} · base=${n.baseIndex || 0}</small></div>
                    <div class="wal-strip">${chips}</div>
                </div>
            `;
        }).join("");
    }

    function renderKvTable(kv) {
        const keys = Object.keys(kv).sort();
        kvCount.textContent = `${keys.length} key${keys.length === 1 ? "" : "s"}`;
        if (keys.length === 0) {
            kvTableBody.innerHTML = `<tr><td colspan="2" class="empty-cell">No committed keys yet</td></tr>`;
            return;
        }
        kvTableBody.innerHTML = keys.map(k =>
            `<tr><td>${escapeHtml(k)}</td><td>${escapeHtml(kv[k])}</td></tr>`
        ).join("");
    }

    function renderSparkline(samples) {
        if (!samples || samples.length === 0) {
            sparklineSvg.innerHTML = "";
            latencySummary.textContent = "No writes yet";
            return;
        }
        const max = Math.max(10, ...samples);
        const last = samples[samples.length - 1];
        const avg = (samples.reduce((a, b) => a + b, 0) / samples.length).toFixed(1);
        latencySummary.textContent = `last ${last}ms · avg ${avg}ms`;
        const w = 320, h = 42, pad = 4;
        const pts = samples.map((v, i) => {
            const x = samples.length === 1 ? w / 2 : (i / (samples.length - 1)) * (w - pad * 2) + pad;
            const y = h - pad - (v / max) * (h - pad * 2);
            return `${x.toFixed(1)},${y.toFixed(1)}`;
        }).join(" ");
        sparklineSvg.innerHTML = `<polyline fill="none" stroke="#38bdf8" stroke-width="2" stroke-linejoin="round" points="${pts}"/>`;
    }

    function renderEvents(events) {
        eventList.innerHTML = events.map(ev => `
            <li class="event-item kind-${escapeHtml(ev.kind)}">
                <span class="event-time">${fmtTime(ev.timestampMs)}</span>
                <span>${escapeHtml(ev.message)}</span>
            </li>
        `).join("");
    }

    async function postJson(url, payload) {
        const resp = await fetch(url, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: payload ? JSON.stringify(payload) : "{}"
        });
        return { ok: resp.ok, status: resp.status, data: await resp.json() };
    }

    linksSvg.addEventListener("click", (e) => {
        const hit = e.target.closest("line.link-hit");
        if (!hit) return;
        const { a, b, part } = hit.dataset;
        const url = part === "true" ? "/api/cluster/heal-link" : "/api/cluster/partition";
        postJson(url, { nodeA: a, nodeB: b });
    });

    nodesLayer.addEventListener("click", async (e) => {
        const btn = e.target.closest("button[data-action]");
        if (!btn) return;
        const { node, action } = btn.dataset;
        btn.disabled = true;
        try {
            const res = await postJson(`/api/nodes/${encodeURIComponent(node)}/${action}`);
            if (!res.ok) kvOutput.textContent = `Action ${action} on ${node} failed: ${res.data.error}`;
        } finally {
            btn.disabled = false;
        }
    });

    document.getElementById("healAllBtn").addEventListener("click", () => postJson("/api/cluster/heal"));

    document.getElementById("btnPut").addEventListener("click", async () => {
        const key = keyInput.value.trim();
        const value = valueInput.value;
        if (!key) { kvOutput.textContent = "Enter a key first."; return; }
        kvOutput.textContent = `PUT ${key}=${value} ...`;
        const { data: d } = await postJson("/api/kv/put", { key, value });
        kvOutput.textContent = d.success
            ? `OK · PUT ${key}=${value}\ncommitIndex=${d.commitIndex} · term=${d.term} · leader=${d.leaderHint} · ${d.latencyMs}ms`
            : `ERR · ${d.error}`;
    });

    document.getElementById("btnDelete").addEventListener("click", async () => {
        const key = keyInput.value.trim();
        if (!key) { kvOutput.textContent = "Enter a key first."; return; }
        kvOutput.textContent = `DELETE ${key} ...`;
        const { data: d } = await postJson("/api/kv/delete", { key });
        kvOutput.textContent = d.success
            ? `OK · DELETE ${key}\ncommitIndex=${d.commitIndex} · term=${d.term} · leader=${d.leaderHint} · ${d.latencyMs}ms`
            : `ERR · ${d.error}`;
    });

    document.getElementById("btnCas").addEventListener("click", async () => {
        const key = keyInput.value.trim();
        const expected = expectedInput.value;
        const value = valueInput.value;
        if (!key) { kvOutput.textContent = "Enter a key first."; return; }
        kvOutput.textContent = `CAS ${key} (${expected || "∅"} -> ${value}) ...`;
        const { data: d } = await postJson("/api/kv/cas", { key, expected, value });
        kvOutput.textContent = d.success
            ? `${d.conditionMatched ? "SWAPPED" : "NOT_SWAPPED"} · current='${d.resultValue}'\ncommitIndex=${d.commitIndex} · term=${d.term} · ${d.latencyMs}ms`
            : `ERR · ${d.error}`;
    });

    document.getElementById("btnIncr").addEventListener("click", async () => {
        const key = keyInput.value.trim();
        const delta = valueInput.value.trim() || "1";
        if (!key) { kvOutput.textContent = "Enter a key first."; return; }
        kvOutput.textContent = `INCR ${key} by ${delta} ...`;
        const { data: d } = await postJson("/api/kv/incr", { key, delta });
        kvOutput.textContent = d.success
            ? `OK · ${key} => ${d.resultValue}\ncommitIndex=${d.commitIndex} · term=${d.term} · ${d.latencyMs}ms`
            : `ERR · ${d.error}`;
    });

    document.getElementById("btnGet").addEventListener("click", async () => {
        const key = keyInput.value.trim();
        if (!key) { kvOutput.textContent = "Enter a key first."; return; }
        const lin = linearizableToggle.checked;
        kvOutput.textContent = `GET ${key} (linearizable=${lin}) ...`;
        const resp = await fetch(`/api/kv/get?key=${encodeURIComponent(key)}&linearizable=${lin}`);
        const d = await resp.json();
        if (d.error) kvOutput.textContent = `ERR · ${d.error}`;
        else if (d.found) kvOutput.textContent = `HIT · ${d.key} => ${d.value}\ncommitIndex=${d.commitIndex} · term=${d.term} · ${d.latencyMs}ms`;
        else kvOutput.textContent = `MISS · '${d.key}' not found (commitIndex=${d.commitIndex}, ${d.latencyMs}ms)`;
    });

    function connectSse() {
        const source = new EventSource("/api/events");
        source.onopen = () => {
            sseBadge.classList.remove("disconnected");
            sseBadge.innerHTML = `<span class="pulse"></span>SSE LIVE · 200ms`;
        };
        source.addEventListener("state", (event) => {
            try { render(JSON.parse(event.data)); } catch (err) { console.error(err); }
        });
        source.onerror = () => {
            sseBadge.classList.add("disconnected");
            sseBadge.innerHTML = `<span class="pulse"></span>Reconnecting...`;
        };
    }

    fetch("/api/state").then(r => r.json()).then(render).catch(() => {});
    connectSse();
})();

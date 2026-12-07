(() => {
    const sessionId = 's-' + Math.random().toString(36).slice(2, 10);
    const history = [];
    let historyIdx = -1;
    let tcpPort = 6380;

    // Tabs
    document.querySelectorAll('.nav-btn').forEach(btn => {
        btn.addEventListener('click', () => {
            document.querySelectorAll('.nav-btn').forEach(b => b.classList.remove('active'));
            document.querySelectorAll('.panel').forEach(p => p.classList.remove('active'));
            btn.classList.add('active');
            document.getElementById('tab-' + btn.dataset.tab).classList.add('active');
        });
    });

    // Inline redis-cli Console
    const cliTerminal = document.getElementById('cli-terminal');
    const cliInput = document.getElementById('cli-input');
    const cliOutput = document.getElementById('cli-output');
    const cliPrompt = document.getElementById('cli-prompt');
    const wireText = document.getElementById('wire-text');

    const COMMAND_HINTS = [
        'CONNECT', 'TRAFFIC', 'DISCONNECT',
        'PING', 'ECHO', 'INFO', 'DBSIZE', 'KEYS', 'SCAN', 'TYPE', 'TTL', 'PTTL', 'EXPIRE', 'PEXPIRE', 'PERSIST', 'DEL', 'EXISTS', 'RENAME', 'FLUSHDB', 'TIME',
        'SET', 'GET', 'MSET', 'MGET', 'SETNX', 'SETEX', 'GETDEL', 'APPEND', 'STRLEN', 'INCR', 'DECR', 'INCRBY', 'DECRBY', 'INCRBYFLOAT',
        'LPUSH', 'RPUSH', 'LPOP', 'RPOP', 'LRANGE', 'LLEN', 'LINDEX', 'LSET',
        'HSET', 'HGET', 'HMGET', 'HDEL', 'HEXISTS', 'HGETALL', 'HKEYS', 'HVALS', 'HLEN', 'HINCRBY',
        'SADD', 'SREM', 'SISMEMBER', 'SMEMBERS', 'SCARD', 'SPOP', 'SINTER', 'SUNION', 'SDIFF',
        'ZADD', 'ZREM', 'ZSCORE', 'ZRANK', 'ZREVRANK', 'ZRANGE', 'ZREVRANGE', 'ZCARD', 'ZINCRBY',
        'MULTI', 'EXEC', 'DISCARD', 'CLIENT'
    ];

    function clearTerminal() {
        cliOutput.innerHTML = '';
        wireText.textContent = 'ready';
        cliInput.focus();
    }

    async function execCmd(cmd) {
        const line = cmd.trim();
        if (!line) return;
        if (line.toLowerCase() === 'clear') {
            clearTerminal();
            return;
        }
        history.unshift(line);
        historyIdx = -1;
        const promptSnapshot = cliPrompt.textContent;

        try {
            const res = await fetch('/api/exec', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ command: line, sessionId })
            });
            const data = await res.json();
            appendLog(promptSnapshot, line, data);
            if (data.wireRequest || data.wireResponse) {
                wireText.textContent = `${data.wireRequest}  ->  ${data.wireResponse}`;
            }
            cliPrompt.textContent = data.inMulti
                ? `127.0.0.1:${tcpPort}(tx)>`
                : `127.0.0.1:${tcpPort}>`;
            refreshStats();
            refreshKeys();
        } catch (err) {
            appendLog(promptSnapshot, line, { ok: false, output: '(error) ' + err.message, latencyMicros: 0 });
        }
    }

    function appendLog(promptText, cmd, data) {
        const row = document.createElement('div');
        row.className = 'term-row';

        const head = document.createElement('div');
        head.className = 'term-head';
        head.innerHTML = `<span class="term-cmd-wrap"><span class="prompt">${esc(promptText)}</span><span class="term-cmd">${esc(cmd)}</span></span><span class="term-us">${data.latencyMicros} µs</span>`;

        const out = document.createElement('div');
        const cls = !data.ok || (data.output && data.output.startsWith('(error)')) ? 'out-err'
            : data.output === '(nil)' ? 'out-nil'
            : (data.output === 'OK' || data.output === 'PONG' || data.output === 'QUEUED') ? 'out-ok'
            : '';
        out.className = 'term-out ' + cls;
        out.textContent = data.output;

        row.appendChild(head);
        row.appendChild(out);
        cliOutput.appendChild(row);
        cliTerminal.scrollTop = cliTerminal.scrollHeight;
    }

    cliTerminal.addEventListener('click', () => {
        if (!window.getSelection().toString()) {
            cliInput.focus();
        }
    });

    cliInput.addEventListener('keydown', e => {
        if (e.key === 'Enter') {
            e.preventDefault();
            const v = cliInput.value;
            cliInput.value = '';
            execCmd(v);
        } else if (e.key === 'ArrowUp' && historyIdx + 1 < history.length) {
            cliInput.value = history[++historyIdx];
            e.preventDefault();
        } else if (e.key === 'ArrowDown') {
            cliInput.value = historyIdx > 0 ? history[--historyIdx] : (historyIdx = -1, '');
            e.preventDefault();
        } else if (e.ctrlKey && e.key.toLowerCase() === 'l') {
            e.preventDefault();
            clearTerminal();
        } else if (e.key === 'Tab') {
            e.preventDefault();
            const cur = cliInput.value.trim();
            if (cur && !cur.includes(' ')) {
                const upper = cur.toUpperCase();
                const match = COMMAND_HINTS.find(c => c.startsWith(upper));
                if (match) cliInput.value = match + ' ';
            }
        }
    });

    document.getElementById('btn-clear').addEventListener('click', clearTerminal);

    document.querySelectorAll('.link-cmd[data-cmd]').forEach(btn => {
        btn.addEventListener('click', () => {
            execCmd(btn.dataset.cmd);
            cliInput.focus();
        });
    });

    // Keys Sidebar & Header Meta
    async function refreshStats() {
        try {
            const s = await (await fetch('/api/stats')).json();
            tcpPort = s.tcpPort;
            document.getElementById('header-meta').textContent =
                `:${s.tcpPort} · ${s.mode} · ${s.activeConnections} vthreads / ${s.activeJvmThreads} OS threads · ${s.dbSize} keys · ${s.currentOpsPerSec.toLocaleString()} ops/s`;
            document.getElementById('st-cmds').textContent = s.totalCommands.toLocaleString();
            document.getElementById('st-lat').textContent = `${s.p50Micros}/${s.p99Micros}µs`;
            document.getElementById('st-mem').textContent = `${s.usedMemoryMb}M`;
            document.getElementById('bench-env').textContent =
                `keep-alive sockets · ${s.cpuCores} cores · Java ${s.javaVersion}` + (s.redisCompareAvailable ? ' · live Redis detected' : '');
        } catch (_) {}
    }

    async function refreshKeys() {
        try {
            const data = await (await fetch('/api/keys?limit=100')).json();
            document.getElementById('keys-count').textContent = `(${data.total})`;
            const list = document.getElementById('keys-list');
            if (!data.keys || !data.keys.length) {
                list.innerHTML = '<div class="empty" style="padding:14px">empty</div>';
                return;
            }
            list.innerHTML = data.keys.map(k => {
                const ttl = k.ttlMs === -1 ? '∞' : Math.ceil(k.ttlMs / 1000) + 's';
                const cmd = k.type === 'string' ? `GET ${k.key}`
                    : k.type === 'list' ? `LRANGE ${k.key} 0 -1`
                    : k.type === 'hash' ? `HGETALL ${k.key}`
                    : k.type === 'set' ? `SMEMBERS ${k.key}`
                    : `ZREVRANGE ${k.key} 0 -1 WITHSCORES`;
                return `<div class="key-item" data-cmd="${esc(cmd)}" title="${esc(k.preview)}">
                    <span class="key-name">${esc(k.key)}</span>
                    <span class="key-meta">${esc(k.type)} · ${ttl}</span>
                </div>`;
            }).join('');

            list.querySelectorAll('.key-item').forEach(el => {
                el.addEventListener('click', () => execCmd(el.dataset.cmd));
            });
        } catch (_) {}
    }

    document.getElementById('btn-refresh-keys').addEventListener('click', refreshKeys);

    // Benchmark (realistic keep-alive TCP connections)
    const btnBench = document.getElementById('btn-run-bench');
    const benchOut = document.getElementById('bench-results');

    btnBench.addEventListener('click', async () => {
        const payload = {
            workload: document.getElementById('bench-workload').value,
            clients: parseInt(document.getElementById('bench-clients').value, 10),
            opsPerClient: parseInt(document.getElementById('bench-ops').value, 10),
            pipeline: parseInt(document.getElementById('bench-pipeline').value, 10)
        };
        btnBench.disabled = true;
        benchOut.innerHTML = `<div class="empty">Running ${esc(payload.workload)} (${payload.clients} keep-alive clients × ${payload.opsPerClient} ops, P=${payload.pipeline})...</div>`;

        try {
            const data = await (await fetch('/api/benchmark', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(payload)
            })).json();

            if (data.error) {
                benchOut.innerHTML = `<div class="empty txt-err">${esc(data.error)}</div>`;
                return;
            }

            const maxOps = Math.max(...data.results.map(r => r.opsPerSec), 1);
            const vt = data.results.find(r => r.mode.includes('virtual'));
            const nio = data.results.find(r => r.mode.includes('nio'));
            let gainNote = '';
            if (vt && nio && nio.opsPerSec > 0) {
                const pct = Math.round(((vt.opsPerSec - nio.opsPerSec) / nio.opsPerSec) * 100);
                if (pct > 0) gainNote = ` · Virtual Threads +${pct}% vs NIO Event Loop`;
            }

            const bars = data.results.map(r => {
                const w = Math.max(4, Math.round((r.opsPerSec / maxOps) * 100));
                const cls = r.errors > 0 ? 'err' : r.mode.includes('virtual') ? 'primary' : '';
                const errTag = r.errors > 0 ? ` <span class="txt-err">(${r.errors}/${r.clients} clients starved)</span>` : '';
                return `<div class="bar-item">
                    <div class="bar-meta">
                        <span>${esc(r.target)}${errTag}</span>
                        <span>${r.opsPerSec.toLocaleString()} ops/s</span>
                    </div>
                    <div class="bar-bg"><div class="bar-fg ${cls}" style="width:${w}%"></div></div>
                </div>`;
            }).join('');

            const rows = data.results.map(r => `<tr>
                <td>${esc(r.target)}</td>
                <td>${r.totalOps.toLocaleString()}</td>
                <td>${r.elapsedSeconds}s</td>
                <td class="${r.errors > 0 ? 'txt-err' : 'txt-ok'}">${r.opsPerSec.toLocaleString()}/s</td>
                <td>${r.p50Micros}</td>
                <td>${r.p95Micros}</td>
                <td>${r.p99Micros}</td>
                <td class="${r.errors > 0 ? 'txt-err' : ''}">${r.errors}</td>
            </tr>`).join('');

            benchOut.innerHTML = `
                <div class="bench-note">${esc(data.workload)} · ${payload.clients} keep-alive clients · ${data.cpuCores} cores · Java ${esc(data.javaVersion)}${gainNote}</div>
                <div class="bars">${bars}</div>
                <table class="tbl">
                    <thead><tr><th>ENGINE</th><th>OPS</th><th>TIME</th><th>THROUGHPUT</th><th>P50 (µs)</th><th>P95 (µs)</th><th>P99 (µs)</th><th>STARVED</th></tr></thead>
                    <tbody>${rows}</tbody>
                </table>`;
        } catch (err) {
            benchOut.innerHTML = `<div class="empty txt-err">${esc(err.message)}</div>`;
        } finally {
            btnBench.disabled = false;
        }
    });

    function esc(s) {
        return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
    }

    refreshStats();
    refreshKeys();
    setInterval(refreshStats, 2500);
})();

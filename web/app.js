/* Draws the page from window.MR_RESULTS (real measurements, see scripts/collect_results.py). */
(function () {
  "use strict";
  const NS = "http://www.w3.org/2000/svg";
  const app = document.getElementById("app");
  let D = window.MR_RESULTS;
  let timers = [];

  // ---------- tiny DOM helpers
  function h(tag, attrs, ...kids) {
    const el = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) {
      if (v == null || v === false) continue;
      if (k === "class") el.className = v;
      else if (k === "html") el.innerHTML = v;
      else if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
      else el.setAttribute(k, v === true ? "" : v);
    }
    add(el, kids);
    return el;
  }
  function s(tag, attrs, ...kids) {
    const el = document.createElementNS(NS, tag);
    for (const [k, v] of Object.entries(attrs || {})) if (v != null) el.setAttribute(k, v);
    add(el, kids);
    return el;
  }
  function add(el, kids) {
    for (const k of kids.flat()) {
      if (k == null || k === false) continue;
      el.append(k.nodeType ? k : document.createTextNode(String(k)));
    }
  }
  const fmt = (n, d = 2) => Number(n).toLocaleString("en", { maximumFractionDigits: d, minimumFractionDigits: 0 });
  const secs = (n) => (n < 0.1 ? fmt(n * 1000, 0) + " ms" : fmt(n, 2) + " s");
  const rc = (p) => "r" + (p % 4);
  const rvar = (p) => `var(--c${p % 4})`;

  function section(id, num, title, sub, ...body) {
    return h("section", { id }, h("div", { class: "num" }, num), h("h2", {}, title), h("p", { class: "sub" }, sub), ...body);
  }
  function tabs(labels, current, onPick) {
    const row = h("div", { class: "row" });
    labels.forEach(([key, text]) => {
      row.append(h("button", { "aria-pressed": String(key === current), onclick: () => onPick(key) }, text));
    });
    return row;
  }

  // ---------- hero
  function hero() {
    const e = D.environment;
    const when = new Date(D.generated_at).toLocaleString("en", { dateStyle: "medium", timeStyle: "short" });
    document.getElementById("machine").innerHTML =
      `Recorded on <b>${esc(e.cpu_model)}</b> · <b>${e.cpus}</b> CPU${e.cpus > 1 ? "s" : ""} · Python ${esc(e.python)} · ${esc(e.system)} · ${esc(when)}`;
    const stats = [];
    if (D.tests) stats.push([`${D.tests.total - failed()}/${D.tests.total}`, `tests pass (${secs(D.tests.seconds)})`]);
    const best = bestRun();
    if (best) stats.push([`${fmt(best.speedup, 1)}x`, `faster than 1 worker (${best.label})`]);
    const names = ["crash", "hang", "error"].filter((k) => D.runs[k]);
    const ok = names.filter((k) => D.runs[k].correct).length;
    stats.push([`${ok}/${names.length}`, "injected failures recovered, same result"]);
    const c = D.scaling.runs.filter((r) => r.combiner).slice(-1)[0], n = D.scaling.runs.find((r) => !r.combiner);
    if (c && n) stats.push([`${fmt(n.shuffle_records / c.shuffle_records, 0)}x`, "fewer records shuffled with the combiner"]);
    const box = document.getElementById("stats");
    box.replaceChildren(...stats.map(([b, t]) => h("div", { class: "stat" }, h("b", {}, b), h("span", {}, t))));
  }
  const esc = (t) => String(t).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
  const failed = () => Object.values(D.tests.groups).flat().filter((t) => t.status !== "ok").length;
  const bestRun = () => D.scaling.runs.filter((r) => r.combiner).sort((a, b) => b.speedup - a.speedup)[0];

  // ---------- 1. pipeline, traced on one real line
  function pipeline() {
    const T = D.trace, R = T.reducers;
    const steps = [
      ["Input", "A text file is cut into splits. Each line goes to a map task.", () =>
        h("div", {}, h("div", { class: "line" }, T.line),
          h("p", { class: "sub", style: "margin:10px 0 0" }, `First line of ${T.file}. The inputs were ${T.files.join(", ")}.`))],
      ["Map", "The map function turns each line into (word, 1) pairs.", () =>
        h("div", { class: "chips" }, T.map_pairs.map(([k, v]) => h("span", { class: "chip" }, k, h("b", {}, v))))],
      ["Combine", "On the map side, equal words are added up before anything is sent. This is a mini reduce.", () => {
        const dup = new Set(T.combined.filter(([, v]) => v > 1).map(([k]) => k));
        return h("div", {}, h("div", { class: "chips" }, T.combined.map(([k, v]) => h("span", { class: "chip" + (dup.has(k) ? " dup" : "") }, k, h("b", {}, v)))),
          h("p", { class: "sub", style: "margin:10px 0 0" }, `${T.map_pairs.length} pairs became ${T.combined.length}.`));
      }],
      ["Partition", `Each word is sent to reducer CRC32(word) mod ${R}. The same word always lands on the same reducer.`, () =>
        h("div", { class: "chips" }, T.combined.map(([k]) => h("span", { class: "chip " + rc(T.words[k].partition) }, k, h("i", {}, "→ reducer " + T.words[k].partition))))],
      ["Reduce", `Each reducer adds up the counts of its words from every map task. Totals over all ${T.files.length} files:`, () => {
        const cols = h("div", { class: "cols" });
        for (let p = 0; p < R; p++) {
          const mine = T.combined.filter(([k]) => T.words[k].partition === p);
          cols.append(h("div", { class: "col", style: `border-color:${rvar(p)}` }, h("h4", {}, `Reducer ${p}`),
            mine.length ? h("div", { class: "chips" }, mine.map(([k]) => h("span", { class: "chip " + rc(p) }, k, h("b", {}, T.words[k].count))))
              : h("span", { class: "sub" }, "no word from this line")));
        }
        return cols;
      }],
    ];
    const stage = h("div", { class: "card stage", "aria-live": "polite" });
    const nav = h("div", { class: "steps" });
    let cur = 0;
    function draw() {
      nav.replaceChildren(...steps.map(([n], i) => h("button", { "aria-pressed": String(i === cur), onclick: () => { cur = i; draw(); } }, h("i", {}, i + 1), n)));
      stage.replaceChildren(h("h3", {}, steps[cur][0]), h("p", {}, steps[cur][1]), steps[cur][2]());
    }
    draw();
    return section("pipeline", "01", "One line, all the way through",
      "A real line from the input files, followed step by step. Click through the stages.", nav, stage);
  }

  // ---------- 2. processes
  function processes() {
    const L = D.linux;
    if (!L) return section("processes", "02", "Master and workers", "The /proc view needs Linux. It was not available on the machine that recorded this page.");
    const shared = new Set(L.shared_sockets);
    const state = (p) => `${p.state} (${p.state_text})`;
    const fds = (p) => Object.entries(p.fds).map(([k, v]) => `${v} ${k}`).join(", ");
    const socks = (p) => h("div", {}, p.sockets.map((x) => h("span", { class: "sock" + (shared.has(x) ? " shared" : "") }, x.replace("socket:", ""))));
    const box = (p, title, cls) => h("div", { class: "proc " + cls },
      h("h3", {}, h("span", { class: "pid" }, "PID " + p.pid), title),
      h("dl", { class: "kv" },
        h("div", {}, h("dt", {}, "Parent"), h("dd", {}, p.ppid)),
        h("div", {}, h("dt", {}, "State"), h("dd", {}, state(p))),
        h("div", {}, h("dt", {}, "Waiting in kernel"), h("dd", {}, p.wchan || "-")),
        h("div", {}, h("dt", {}, "Threads"), h("dd", {}, p.threads)),
        h("div", {}, h("dt", {}, "Memory (RSS)"), h("dd", {}, p.rss_kb ? fmt(p.rss_kb / 1024, 1) + " MB" : "-")),
        h("div", {}, h("dt", {}, "Open files"), h("dd", {}, fds(p)))),
      h("div", { style: "margin-top:8px" }, h("span", { class: "kv" }, h("dt", {}, "Sockets (inode)")), socks(p)));
    const gone = L.workers_gone.every(Boolean);
    return section("processes", "02", "Master and workers",
      "A job was started with one task hanging forever, then looked at through /proc, the way the OS sees it. Each worker is a real process with its own PID and memory.",
      h("div", { class: "tree" }, box(L.master, "master", "master"),
        h("div", { class: "workers" }, L.workers.map((w, i) => box(w, `worker ${i + 1}`, "")))),
      h("div", { class: "note" }, "Workers waiting on ", h("code", {}, "unix_stream_read_generic"),
        " are idle and blocked on their pipe. The worker in ", h("code", {}, "hrtimer_nanosleep"),
        " is the stuck one. Highlighted sockets are the master's pipe ends, inherited by the workers at fork."),
      h("div", { class: "note" }, h("b", {}, "Ctrl+C: "), `the master exited with code ${L.exit_code}` + (L.exit_code === 130 ? " (128 + SIGINT)" : "") +
        (gone ? ` and all ${L.workers.length} workers were gone right after. No orphans.` : ". Some workers were still alive.")));
  }

  // ---------- 3. shuffle matrix
  function shuffle() {
    const M = D.shuffle;
    if (!M) return "";
    const R = M[0].length, max = Math.max(...M.flat(), 1);
    const grid = h("div", { class: "heat", style: `grid-template-columns: 70px repeat(${R}, minmax(0,1fr))` });
    grid.append(h("div"));
    for (let r = 0; r < R; r++) grid.append(h("div", { class: "head" }, "reducer " + r));
    const cells = [];
    M.forEach((row, m) => {
      grid.append(h("div", { class: "rowh" }, "map " + m));
      row.forEach((v, r) => {
        const c = h("div", { class: "cell", "data-r": r, style: `background: color-mix(in srgb, ${rvar(r)} ${Math.round(8 + 72 * v / max)}%, var(--card)); color: var(--ink)` }, v);
        c.addEventListener("mouseenter", () => mark(r)); c.addEventListener("mouseleave", () => mark(-1));
        cells.push(c); grid.append(c);
      });
    });
    function mark(r) { cells.forEach((c) => c.classList.toggle("dim", r >= 0 && +c.dataset.r !== r)); }
    const total = M.flat().reduce((a, b) => a + b, 0);
    const empty = M.filter((row) => row.every((v) => v === 0)).length;
    return section("shuffle", "03", "The shuffle",
      "Every map task wrote one file per reducer. Each cell is the number of records in one of those real intermediate files. Reducer r reads column r.",
      h("div", { class: "card" }, grid),
      h("div", { class: "note" }, `${fmt(total, 0)} records in total after the combiner, from ${fmt(D.runs.normal.counters.map_output_records, 0)} produced by the map tasks.` +
        (empty ? ` The last map task is empty: the input is cut at fixed byte offsets, so the final split can hold no line start.` : "")));
  }

  // ---------- 4. failures with a replayable timeline
  function failures() {
    const names = [["normal", "No failure"], ["crash", "Worker crash"], ["hang", "Task hangs"], ["error", "Task raises an error"]].filter(([k]) => D.runs[k]);
    const holder = h("div");
    let cur = "crash", raf = 0;
    function draw() {
      cancelAnimationFrame(raf);
      const run = D.runs[cur], hist = run.history;
      const lanes = run.pids, laneH = 34, left = 76, W = 900, top = 22;
      const total = Math.max(...hist.map((e) => e.start + e.seconds)) * 1.02;
      const x = (t) => left + (t / total) * (W - left - 12);
      const H = top + lanes.length * laneH + 28;
      const svg = s("svg", { viewBox: `0 0 ${W} ${H}`, width: "100%", role: "img", "aria-label": "Task timeline per worker process", style: "min-width:560px" });
      for (let i = 0; i <= 5; i++) {
        const t = (total / 5) * i;
        svg.append(s("line", { x1: x(t), x2: x(t), y1: top - 4, y2: H - 22, stroke: "var(--line)" }), s("text", { x: x(t), y: H - 6, "text-anchor": i === 5 ? "end" : "middle" }, secs(t)));
      }
      lanes.forEach((pid, i) => svg.append(s("text", { x: left - 8, y: top + i * laneH + 20, "text-anchor": "end", class: "mono" }, "pid " + pid)));
      const bars = hist.map((e) => {
        const lane = lanes.indexOf(e.pid), bad = e.status !== "done";
        const col = bad ? "var(--fail)" : e.phase === "map" ? "var(--map)" : "var(--reduce)";
        const g = s("g", {});
        const w = Math.max(x(e.start + e.seconds) - x(e.start), 3);
        const rect = s("rect", { x: x(e.start), y: top + lane * laneH + 3, width: w, height: 24, rx: 5, fill: col, opacity: bad ? 1 : .9 });
        const label = w > 26 ? s("text", { x: x(e.start) + 5, y: top + lane * laneH + 19, class: "mono", style: "fill:#fff;font-size:11px" }, (e.phase === "map" ? "m" : "r") + e.task + (e.attempt > 1 || bad ? " a" + e.attempt : "")) : null;
        g.append(s("title", {}, `${e.phase} task ${e.task}, attempt ${e.attempt}: ${e.status}, ${secs(e.seconds)}`), rect);
        if (label) g.append(label);
        if (bad) g.append(s("text", { x: x(e.start) + w + 5, y: top + lane * laneH + 19, style: "fill:var(--fail);font-weight:600" }, e.status === "timeout" ? "timeout, killed" : e.status));
        svg.append(g);
        return { rect, label, e, w, x0: x(e.start) };
      });
      const cursor = s("line", { y1: top - 4, y2: H - 22, stroke: "var(--accent)", "stroke-width": 2, opacity: 0 });
      svg.append(cursor);

      function frame(t) { // t in seconds of recorded time
        bars.forEach((b) => {
          const frac = Math.min(Math.max((t - b.e.start) / b.e.seconds, 0), 1);
          b.rect.setAttribute("width", Math.max(b.w * frac, frac > 0 ? 2 : 0));
          if (b.label) b.label.setAttribute("opacity", frac > .6 ? 1 : 0);
        });
        cursor.setAttribute("x1", x(t)); cursor.setAttribute("x2", x(t));
      }
      const play = h("button", { onclick: () => {
        cursor.setAttribute("opacity", 1);
        const slow = Math.max(1, 4 / total); // tiny runs are slowed so a replay lasts about 4 s
        const t0 = performance.now();
        const tick = (now) => {
          const t = Math.min((now - t0) / 1000 / slow, total);
          frame(t);
          if (t < total) raf = requestAnimationFrame(tick); else cursor.setAttribute("opacity", 0);
        };
        raf = requestAnimationFrame(tick);
      } }, "▶ Replay");
      const c = run.counters;
      const hot = (k) => (k === "task_retries" || k === "workers_restarted") && c[k] > 0;
      const keys = ["map_tasks", "reduce_tasks", "task_retries", "workers_restarted", "map_output_records", "shuffle_records"];
      holder.replaceChildren(
        h("div", { class: "card" },
          h("div", { class: "row" }, h("span", { class: "grow" }, run.fault ? `Injected fault: ${run.fault}` : "Normal run, no fault injected"), play),
          h("div", { class: "gantt-wrap" }, svg),
          h("div", { class: "legend" }, h("span", {}, h("i", { style: "background:var(--map)" }), "map task"), h("span", {}, h("i", { style: "background:var(--reduce)" }), "reduce task"), h("span", {}, h("i", { style: "background:var(--fail)" }), "failed attempt"), h("span", {}, "m3 a2 = map task 3, attempt 2")),
          h("div", { class: "badges" }, h("span", { class: "badge " + (run.correct ? "ok" : "bad") }, run.correct ? "result identical to a plain Python count" : "RESULT DIFFERS"),
            h("span", { class: "badge" }, "total " + secs(run.seconds)), h("span", { class: "badge" }, run.pids.length + " worker processes used")),
          h("div", { class: "counters" }, keys.map((k) => h("div", { class: "counter" + (hot(k) ? " hot" : "") }, h("b", {}, fmt(c[k] || 0, 0)), h("span", {}, k))))));
    }
    const nav = h("div");
    function drawNav() { nav.replaceChildren(tabs(names, cur, (k) => { cur = k; drawNav(); draw(); })); }
    drawNav(); draw();
    const st = D.runs.settings;
    return section("failures", "04", "When things break",
      `The same job, ${fmt(st.input_mb, 0)} MB of text, ${st.num_workers} workers, with a failure injected on purpose. Each bar is one task attempt on one worker process.`,
      nav, h("div", { style: "height:12px" }), holder,
      h("div", { class: "note" }, h("b", {}, "Crash"), ": the master sees the process die at once and starts a new worker with a new PID. ",
        h("b", {}, "Hang"), `: nothing dies, so only the ${st.task_timeout} s timeout reveals it, which is why it costs far more time. In both cases the task is rerun and the result stays correct.`));
  }

  // ---------- 5. scaling
  function scaling() {
    const S = D.scaling, rows = [{ label: "Plain Python loop", seconds: S.sequential_seconds, base: true }, ...S.runs];
    const max = Math.max(...rows.map((r) => r.seconds));
    const bars = h("div", { class: "bars" }, rows.map((r) => {
      const col = r.base ? "var(--mute)" : r.combiner ? "var(--accent)" : "var(--c1)";
      return h("div", { class: "bar" }, h("div", {}, r.label),
        h("div", {}, h("div", { class: "track" }, h("div", { class: "fill", style: `width:${Math.max(r.seconds / max * 100, 4)}%;background:${col}` }, secs(r.seconds))),
          r.speedup ? h("div", { class: "extra" }, `${fmt(r.speedup, 2)}x vs 1 worker · ${fmt(r.map_tasks, 0)} map tasks`) : null));
    }));
    const one = S.runs.find((r) => r.workers === 1 && r.combiner), best = bestRun();
    const nc = S.runs.find((r) => !r.combiner), wc = S.runs.filter((r) => r.combiner).find((r) => nc && r.workers === nc.workers);
    const slower = best.seconds > S.sequential_seconds;
    return section("scaling", "05", "Does it scale?",
      `Word count on ${S.size_mb} MB of generated text (${fmt(S.distinct_words, 0)} distinct words). Median of ${S.repeat} runs per setting, and every run was checked against the real answer.`,
      h("div", { class: "card" }, bars),
      h("div", { class: "two" },
        wc && h("div", { class: "card" }, h("div", { class: "sub", style: "margin:0" }, `Combiner, ${nc.workers} workers`),
          h("div", { class: "big" }, `${fmt(nc.shuffle_records, 0)} → ${fmt(wc.shuffle_records, 0)}`), h("div", { class: "sub", style: "margin:0" }, `records shuffled, so ${fmt(nc.seconds / wc.seconds, 1)}x faster`)),
        h("div", { class: "card" }, h("div", { class: "sub", style: "margin:0" }, "Best distributed run"),
          h("div", { class: "big" }, `${fmt(best.speedup, 2)}x`), h("div", { class: "sub", style: "margin:0" }, `${best.label}, on ${D.environment.cpus} CPU${D.environment.cpus > 1 ? "s" : ""}`))),
      h("div", { class: "note warn" }, slower
        ? `Honest reading: the plain loop (${secs(S.sequential_seconds)}) beat every MapReduce run (best ${secs(best.seconds)}). Processes, pipes, sorting and files cost time. The framework pays off on structure and fault tolerance, not on this small job. Past ${D.environment.cpus} workers there is no more gain, since there are only ${D.environment.cpus} CPUs.`
        : `Going from 1 worker to ${best.workers} gave ${fmt(best.speedup, 2)}x. More workers than CPUs does not help.`));
  }

  // ---------- 6. k-means
  function kmeansView() {
    const K = D.kmeans, pts = K.points, steps = K.steps;
    const xs = pts.map((p) => p[0]), ys = pts.map((p) => p[1]);
    const x0 = Math.min(...xs) - 1.5, x1 = Math.max(...xs) + 1.5, y0 = Math.min(...ys) - 1.5, y1 = Math.max(...ys) + 1.5;
    const W = 600, Hh = (W * (y1 - y0)) / (x1 - x0);
    const X = (v) => ((v - x0) / (x1 - x0)) * W, Y = (v) => Hh - ((v - y0) / (y1 - y0)) * Hh;
    const svg = s("svg", { viewBox: `0 0 ${W} ${Hh}`, role: "img", "aria-label": "K-means clusters" });
    const dots = pts.map((p) => { const c = s("circle", { cx: X(p[0]), cy: Y(p[1]), r: 3.2, "fill-opacity": .75 }); svg.append(c); return c; });
    const overlay = s("g", {}); svg.append(overlay);
    const slider = h("input", { type: "range", min: 0, max: steps.length - 1, value: 0, "aria-label": "Iteration" });
    const info = h("div");
    function draw(i) {
      const st = steps[i];
      dots.forEach((d, j) => d.setAttribute("fill", rvar(st.assignment[j])));
      overlay.replaceChildren();
      for (let c = 0; c < st.centroids.length; c++) {
        const path = steps.slice(0, i + 1).map((q) => `${X(q.centroids[c][0])},${Y(q.centroids[c][1])}`).join(" ");
        if (i > 0) overlay.append(s("polyline", { points: path, fill: "none", stroke: rvar(c), "stroke-width": 2, "stroke-dasharray": "4 3" }));
        overlay.append(s("circle", { cx: X(st.centroids[c][0]), cy: Y(st.centroids[c][1]), r: 9, fill: "var(--card)", stroke: rvar(c), "stroke-width": 3.5 }));
      }
      const counts = st.centroids.map((_, c) => st.assignment.filter((a) => a === c).length);
      info.replaceChildren(
        h("p", {}, i === 0 ? "Start: three centroids picked from the data." : h("span", {}, `Iteration ${i}: one full MapReduce job.`, st.seconds ? ` ${secs(st.seconds)}, ${st.map_tasks} map tasks.` : "")),
        h("table", {}, h("tr", {}, h("th", {}, "cluster"), h("th", {}, "x"), h("th", {}, "y"), h("th", {}, "points")),
          st.centroids.map((c, k) => h("tr", {}, h("td", { style: `color:${rvar(k)}` }, "● " + k), h("td", {}, fmt(c[0], 3)), h("td", {}, fmt(c[1], 3)), h("td", {}, counts[k])))),
        h("p", { class: "sub", style: "margin-top:10px" }, st.shift == null ? "" : st.shift === 0 ? "Centroids did not move: converged." : `Largest centroid move: ${fmt(st.shift, 6)}`));
    }
    slider.addEventListener("input", () => draw(+slider.value));
    const play = h("button", { onclick: () => { let i = 0; slider.value = 0; draw(0); const id = setInterval(() => { i++; if (i >= steps.length) return clearInterval(id); slider.value = i; draw(i); }, 900); timers.push(id); } }, "▶ Play");
    draw(0);
    return section("kmeans", "06", "K-means as MapReduce",
      `${pts.length} points (data/points.csv). Each iteration is a full MapReduce job: map assigns every point to its nearest centroid, reduce computes the new centroids. It stops when they stop moving.`,
      h("div", { class: "card km" }, h("div", {}, svg, h("div", { class: "row", style: "margin-top:10px" }, play, h("div", { class: "grow" }, slider))), info));
  }

  // ---------- 7. tests
  function testsView() {
    if (!D.tests) return "";
    const g = D.tests.groups, nice = (n) => n.replace(/^Test/, "").replace(/([a-z])([A-Z])/g, "$1 $2");
    return section("tests", "07", "Tests",
      `${D.tests.total} unit tests, run for real in ${secs(D.tests.seconds)}. Each square is one test, hover to read its name. They include killing the master and counting the leftover processes.`,
      h("div", { class: "tests" }, Object.entries(g).map(([name, list]) =>
        h("div", { class: "card tg" }, h("h4", {}, h("span", {}, nice(name)), h("span", { class: "mono" }, list.length)),
          h("div", { class: "dots" }, list.map((t) => h("span", { class: "dot" + (t.status === "ok" ? "" : " fail"), title: t.name.replace(/^test_?/, "").replace(/_/g, " ") + ": " + t.status }, ""))))))
    );
  }

  // ---------- footer + loading your own results
  function footer() {
    const f = document.getElementById("foot");
    const input = h("input", { type: "file", accept: ".json,application/json", id: "pick" });
    input.addEventListener("change", async () => {
      try { D = JSON.parse(await input.files[0].text()); if (!D.schema) throw 0; render(); scrollTo(0, 0); } catch (e) { alert("This is not a results.json file."); }
    });
    f.replaceChildren(
      h("p", {}, "These numbers were measured by ", h("code", {}, "scripts/collect_results.py"), " on the machine named at the top. To see your own computer, run:"),
      h("p", {}, h("code", {}, "python3 scripts/collect_results.py"), "  then  ", h("code", {}, "python3 -m http.server -d web"), "  and open ", h("code", {}, "localhost:8000")),
      h("div", { class: "row" }, input, h("label", { class: "btn", for: "pick" }, "Load another results.json")));
  }

  function render() {
    timers.forEach(clearInterval); timers = [];
    hero();
    app.replaceChildren(pipeline(), processes(), shuffle(), failures(), scaling(), kmeansView(), testsView());
    footer();
  }

  if (!D) {
    app.replaceChildren(h("div", { class: "empty" }, "No results found. Run ", h("code", {}, "python3 scripts/collect_results.py"), " first."));
  } else render();
})();

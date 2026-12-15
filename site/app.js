"use strict";
const fmt = (n) => Number(n).toLocaleString("en-US");
const pct = (x) => (100 * x).toFixed(1) + " %";
const esc = (s) => String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const $ = (id) => document.getElementById(id);

function table(head, rows) {
  return "<table><tr>" + head.map((h) => `<th>${esc(h)}</th>`).join("") + "</tr>" +
    rows.map((r) => "<tr>" + r.map((c) => `<td>${esc(c)}</td>`).join("") + "</tr>").join("") + "</table>";
}

function bars(items, opts = {}) {
  // items: [{label, value, cls}] drawn as horizontal bars
  const w = 900, rowH = 24, left = opts.left || 200, max = Math.max(...items.map((i) => i.value)) || 1;
  const h = items.length * rowH + 10;
  let s = `<svg viewBox="0 0 ${w} ${h}" width="100%" role="img" aria-label="${esc(opts.title || "")}">`;
  items.forEach((it, i) => {
    const y = i * rowH + 5, bw = ((w - left - 120) * it.value) / max;
    s += `<text x="${left - 8}" y="${y + 15}" text-anchor="end">${esc(it.label)}</text>`;
    s += `<rect class="${it.cls || "bar-a"}" x="${left}" y="${y + 3}" width="${bw}" height="${rowH - 8}" rx="2"></rect>`;
    s += `<text x="${left + bw + 6}" y="${y + 15}">${esc(it.text || fmt(it.value))}</text>`;
  });
  return s + "</svg>";
}

fetch("report.json").then((r) => r.json()).then((d) => {
  const g = d.generated, b = d.batches, m = d.model, h = m.without_fakeable, rule = m.rule;
  const rejects = b[0].rejects + b[1].rejects;
  $("flow").innerHTML = [
    [fmt(g.lines), `lines in ${fmt(g.files)} files, written by the generator`],
    [fmt(d.bronze_rows), "lines kept in bronze, as they arrived"],
    [fmt(d.silver_rows), "unique events in silver after parsing and MERGE"],
    [fmt(rejects), `broken lines in silver/rejects (the generator broke ${fmt(g.broken)})`],
    [fmt(g.duplicates), "events the generator sent twice"],
    [d.timings_s.total + " s", `whole pipeline on ${d.spark_cores ? d.spark_cores + " Spark cores" : "local Spark"}, generator not counted`],
  ].map(([v, t]) => `<div class="card"><b>${esc(v)}</b><span>${esc(t)}</span></div>`).join("");
  $("batches").innerHTML = table(["Batch", "New files", "Lines", "Readable", "Duplicates in batch", "Rejects", "Inserted by MERGE", "Already in silver"],
    b.map((x) => [x.batch, x.new_files, fmt(x.lines), x.readable_events != null ? fmt(x.readable_events) : "-",
      x.duplicates_in_batch != null ? fmt(x.duplicates_in_batch) : "-", x.rejects != null ? fmt(x.rejects) : "-",
      x.merge_inserted != null ? fmt(x.merge_inserted) : "-", x.merge_already_there != null ? fmt(x.merge_already_there) : "-"]));

  $("models").innerHTML = `<p>${m.test_players} test players, ${m.test_bots} of them bots.</p>` + table(
    ["Method", "AUC", "Bots found", "Bots missed", "Humans flagged", "Precision", "Recall"],
    [["Random forest, all 12 features", m.auc_roc.toFixed(3), m.model.tp, m.model.fn, m.model.fp, pct(m.model.precision), pct(m.model.recall)],
     [`Random forest, ${h.features.length} timing features only`, h.auc_roc.toFixed(3), h.tp, h.fn, h.fp, pct(h.precision), pct(h.recall)],
     ["Hand rule: steady kills and a session over 2 h", "-", rule.tp, rule.fn, rule.fp, pct(rule.precision), pct(rule.recall)]]) +
    `<p class="note">The second model leaves out the features a bot owner could fake cheaply (chat, quests, deaths, trade partners, gold given away, zones). It keeps: ${esc(h.features.join(", "))}.</p>`;
  $("importance").innerHTML = "<h3>What the all-features model leans on</h3>" +
    bars(m.importance.map(([k, v]) => ({ label: k, value: v, text: (v * 100).toFixed(1) + " %" })), { title: "feature importance" });

  const mules = new Set(d.mules || []);
  $("receivers").innerHTML = "<h3>Accounts that received the most gold from flagged players</h3>" +
    bars(d.report.receivers.slice(0, 10).map((r) => ({ label: `${r.to_player} (${r.from_flagged} senders)`, value: r.gold_received,
      cls: mules.has(r.to_player) ? "bar-b" : "bar-c" })), { title: "gold receivers" }) +
    `<p class="note">Orange: one of the ${mules.size} mule accounts the generator planted. Grey: not planted.</p>`;
  $("loot").innerHTML = "<h3>Share of looted gold taken by flagged players, per day</h3>" +
    bars(d.report.loot_share.map((x) => ({ label: x.date, value: x.flagged / x.all, text: pct(x.flagged / x.all) })), { title: "loot share" }) +
    `<p class="note">The last date holds only events that arrived late, after the last day of play.</p>`;

  $("timetravel").innerHTML = "<p>Rows in silver/events at each version, read back with <code>versionAsOf</code>:</p>" +
    table(["Version", "Rows"], Object.entries(d.time_travel).map(([v, n]) => [v, fmt(n)]));
  $("history").innerHTML = table(["Table", "Version", "Operation", "Metrics"],
    d.report.history.map((x) => [x.table, x.version, x.operation, Object.entries(x.metrics).map(([k, v]) => `${k} ${fmt(v)}`).join(", ")]));

  $("top").innerHTML = table(["Player", "Bot score", "Events per active hour", "Kill gap variation", "Longest session (h)", "Chat share"],
    d.report.top_scores.map((x) => [x.player_id, x.p_bot.toFixed(3), x.events_per_active_hour.toFixed(0), x.kill_gap_cv.toFixed(2),
      x.longest_session_h.toFixed(1), pct(x.chat_share)]));
  $("foot").textContent = `Spark ${d.spark}, Python ${d.machine ? d.machine.python : "?"}, seed ${g.seed}, ${fmt(g.players)} players, ${g.days} days. Code: MIT licence.`;
}).catch((e) => { document.querySelector("main").textContent = "Could not read report.json: " + e; });

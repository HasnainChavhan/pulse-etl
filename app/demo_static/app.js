"use strict";
const $ = id => document.getElementById(id);
const sample = [
  {event_id:"e1", eventType:"purchase", ts:"2026-01-01T12:00:00Z", userId:"fictional-a", amt:"42.50", curr:"usd"},
  {event_id:"e2", event_type:"click", timestamp:1767268800, user_id:"fictional-b"},
  {event_id:"e1", eventType:"purchase", ts:"2026-01-01T12:00:00Z", userId:"fictional-a", amt:"42.50", curr:"usd"},
  {event_id:"e3", event_type:"purchase", timestamp:"not-a-date", user_id:"fictional-c", amount:"NaN"},
  {record_type:"transaction", transaction_id:"t1", user_id:"fictional-a", amount:10, currency:"INR", ts:"2026-01-01T12:00:00Z"},
  {record_type:"transaction", transaction_id:"t2", user_id:"fictional-a", amount:10, currency:"INR", ts:"2026-01-01T12:00:00Z"},
  {record_type:"pageview", sessionId:"s1", path:"/cart", ts:"2026-01-01T12:00:00Z"},
  {record_type:"pageview", sessionId:"s1", path:"/checkout", ts:"2026-01-01T12:00:00Z"}
];

function renderRows(rows) {
  const body = $("rows");
  body.replaceChildren();
  for (const row of rows) {
    let id = row.event_id;
    let detail = row.event_type;
    if (row.record_type === "transaction") {
      id = row.transaction_id;
      detail = "Transaction";
    } else if (row.record_type === "pageview") {
      id = row.session_id;
      detail = "Page view · " + row.path;
    }
    const amount = row.amount == null ? "—" : [row.currency, row.amount].join(" ").trim();
    const tr = document.createElement("tr");
    for (const value of [id, detail, row.timestamp, amount]) {
      const cell = document.createElement("td");
      cell.textContent = value ?? "—";
      tr.append(cell);
    }
    body.append(tr);
  }
  $("table").hidden = !rows.length;
}

const counters = ["received", "accepted", "rejected", "duplicates"];

function clearReport() {
  for (const id of counters) $(id).textContent = "—";
  $("summary").textContent = "";
  renderRows([]);
  $("rejections-heading").hidden = true;
  $("rejections").replaceChildren();
}

function reset() {
  $("input").value = JSON.stringify(sample, null, 2);
  clearReport();
  $("state").textContent = "Submit a batch to start.";
}

function showReport(data) {
  for (const id of counters) $(id).textContent = data[id];
  $("state").textContent = "Run " + data.run_id + " complete in " + data.duration_ms + " ms.";
  $("summary").textContent = data.flagged + " flagged · " + data.anomalies + " anomalies · " + data.persisted + " persisted";
  renderRows(data.rows);
  for (const rejection of data.rejections) {
    const item = document.createElement("li");
    item.textContent = "Row " + rejection.row + ": " + rejection.reason;
    $("rejections").append(item);
  }
  $("rejections-heading").hidden = !data.rejections.length;
}

async function run() {
  clearReport();
  let records;
  try {
    records = JSON.parse($("input").value);
    if (!Array.isArray(records) || records.length < 1 || records.length > 200) throw Error();
  } catch {
    $("state").textContent = "Enter a JSON array of 1–200 records.";
    return;
  }
  $("run").disabled = $("reset").disabled = $("input").readOnly = true;
  $("state").textContent = "Processing batch…";
  try {
    const response = await fetch("/api/transform", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({records})
    });
    if (response.status === 413) throw Error("Reduce the batch size to 256 KiB or less.");
    if (!response.ok) throw Error("The pipeline rejected this batch. Check the record format.");
    showReport(await response.json());
  } catch (error) {
    $("state").textContent = error.message;
  } finally {
    $("run").disabled = $("reset").disabled = $("input").readOnly = false;
  }
}

$("reset").addEventListener("click", reset);
$("run").addEventListener("click", run);
reset();

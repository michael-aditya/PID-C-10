"use strict";

const palette = ["#45d6cf", "#70a7ff", "#ffbf5b", "#d18bff", "#ff6d79", "#75d29a"];
const faultLabels = {
  missing_value: "Missing value",
  duplicate: "Duplicate",
  out_of_range: "Out of range",
  stuck_sensor: "Stuck sensor",
  inconsistent_format: "Inconsistent format",
  late_event: "Late event"
};
const $ = (selector) => document.querySelector(selector);
const number = (value, digits = 1) => value === null || value === undefined || value === ""
  ? "—"
  : Number(value).toLocaleString("id-ID", { maximumFractionDigits: digits });
const timeLabel = (value) => value ? new Date(value).toLocaleString("id-ID", { dateStyle: "short", timeStyle: "short" }) : "—";

function showError(message) {
  const element = $("#page-error");
  element.textContent = message;
  element.hidden = false;
}

async function getJson(url) {
  const response = await fetch(url, { headers: { Accept: "application/json" } });
  const payload = await response.json();
  if (!response.ok) throw new Error(payload.details || payload.error || `HTTP ${response.status}`);
  return payload;
}

function metricValue(row, key) {
  return row && row[key] !== undefined ? row[key] : null;
}

function renderMachines(payload) {
  const grid = $("#machine-grid");
  grid.replaceChildren();
  const alerts = payload.alerts || [];
  const maintenance = alerts.filter((alert) => alert.failure_code === "MAINTENANCE_DUE_RUL");
  const banners = $("#maintenance-alerts");
  banners.replaceChildren();
  maintenance.forEach((alert) => {
    const banner = document.createElement("div");
    banner.className = "maintenance-alert";
    banner.innerHTML = `<strong>MAINTENANCE DUE</strong> &nbsp;${alert.machine_id} diperkirakan mencapai batas kritis dalam ${number(alert.metric_value, 1)} jam (ambang 48 jam).`;
    banners.append(banner);
  });
  if (!payload.machines || payload.machines.length === 0) {
    grid.innerHTML = '<div class="empty-state">Belum ada data mesin pada warehouse.</div>';
    return;
  }
  payload.machines.forEach((machine) => {
    const state = String(machine.status || "UNKNOWN").toUpperCase();
    const health = machine.health_index;
    const rul = machine.rul_hours;
    const one = machine.window_1m || {};
    const ten = machine.window_10m || {};
    const card = document.createElement("article");
    card.className = `machine-card ${state === "DOWN" ? "down" : ""} ${rul !== null && rul !== undefined && Number(rul) < 48 ? "maintenance" : ""}`;
    const healthTone = health === null || health === undefined ? "" : Number(health) < 25 ? "critical" : Number(health) < 50 ? "warn" : "";
    card.innerHTML = `
      <div class="machine-top"><span class="machine-id">${machine.machine_id}</span><span class="status status-${state.toLowerCase()}">${state}</span></div>
      <div class="machine-kpis">
        <div><div class="kpi-label">HEALTH INDEX</div><div class="kpi-value">${number(health, 1)}<small> / 100</small></div><div class="health-track"><div class="health-fill ${healthTone}" style="width:${Math.max(0, Math.min(100, Number(health) || 0))}%"></div></div></div>
        <div><div class="kpi-label">ESTIMATED RUL</div><div class="kpi-value">${number(rul, 1)}<small> jam</small></div></div>
      </div>
      <div class="machine-metrics">
        <span>1m <strong>${number(metricValue(one, "avg_vibration_mms"), 2)} mm/s</strong></span>
        <span>10m <strong>${number(metricValue(ten, "avg_vibration_mms"), 2)} mm/s</strong></span>
        <span>Parts/h <strong>${number(metricValue(one, "parts_per_hour") ?? metricValue(ten, "parts_per_hour"), 0)}</strong></span>
      </div>
      <div class="machine-metrics">
        <span>Spindle <strong>${number(metricValue(one, "avg_spindle_temp_c") ?? metricValue(ten, "avg_spindle_temp_c"), 1)}°C</strong></span>
        <span>Load <strong>${number(metricValue(one, "avg_load_pct") ?? metricValue(ten, "avg_load_pct"), 1)}%</strong></span>
        <span>Updated <strong>${timeLabel(one.window_end || ten.window_end).split(",").pop() || "—"}</strong></span>
      </div>`;
    grid.append(card);
  });
  $("#last-updated").textContent = `Diperbarui ${timeLabel(payload.generated_at)}`;
}

function emptyChart(id, message) {
  $(id).innerHTML = `<div class="empty-state">${message}</div>`;
}

function makeLineChart(id, series, options = {}) {
  const container = $(id);
  if (!series.length || !series.some((item) => item.points.length)) {
    emptyChart(id, "Belum ada data historis pada rentang ini.");
    return;
  }
  const width = Math.max(360, container.clientWidth || 640);
  const height = 215;
  const pad = { top: 12, right: 20, bottom: 30, left: 42 };
  const points = series.flatMap((item) => item.points);
  const xValues = points.map((point) => point.x);
  const yValues = points.map((point) => point.y);
  if (options.threshold !== undefined) yValues.push(options.threshold);
  const minX = Math.min(...xValues);
  const maxX = Math.max(...xValues, minX + 1);
  const minY = options.minY !== undefined ? options.minY : Math.min(...yValues);
  const maxY = options.maxY !== undefined ? options.maxY : Math.max(...yValues, minY + 1);
  const x = (value) => pad.left + (value - minX) / (maxX - minX) * (width - pad.left - pad.right);
  const y = (value) => height - pad.bottom - (value - minY) / (maxY - minY) * (height - pad.top - pad.bottom);
  const yTicks = 4;
  let svg = `<svg viewBox="0 0 ${width} ${height}" preserveAspectRatio="none" xmlns="http://www.w3.org/2000/svg">`;
  for (let index = 0; index <= yTicks; index += 1) {
    const value = minY + (maxY - minY) * index / yTicks;
    const yy = y(value);
    svg += `<line class="chart-gridline" x1="${pad.left}" y1="${yy}" x2="${width - pad.right}" y2="${yy}"/><text class="chart-label" x="${pad.left - 7}" y="${yy + 3}" text-anchor="end">${number(value, 0)}</text>`;
  }
  if (options.threshold !== undefined) {
    const yy = y(options.threshold);
    svg += `<line class="chart-threshold" x1="${pad.left}" y1="${yy}" x2="${width - pad.right}" y2="${yy}"/><text class="chart-label" x="${width - pad.right - 2}" y="${yy - 5}" text-anchor="end">Critical ${number(options.threshold, 1)}</text>`;
  }
  series.forEach((item, index) => {
    const color = item.color || palette[index % palette.length];
    if (item.points.length > 1) {
      svg += `<polyline class="chart-series" stroke="${color}" points="${item.points.map((point) => `${x(point.x)},${y(point.y)}`).join(" ")}"/>`;
    }
    if (item.projection && item.projection.length > 1) {
      svg += `<polyline class="chart-projection" stroke="${color}" points="${item.projection.map((point) => `${x(point.x)},${y(point.y)}`).join(" ")}"/>`;
    }
    item.points.forEach((point) => {
      svg += `<circle class="chart-point" cx="${x(point.x)}" cy="${y(point.y)}" r="2.4" fill="${color}"><title>${item.name}: ${number(point.y, 2)}</title></circle>`;
    });
  });
  svg += `<text class="chart-label" x="${pad.left}" y="${height - 7}">${new Date(minX).toLocaleDateString("id-ID")}</text><text class="chart-label" x="${width - pad.right}" y="${height - 7}" text-anchor="end">${new Date(maxX).toLocaleDateString("id-ID")}</text></svg>`;
  const legend = series.map((item, index) => `<span style="color:${item.color || palette[index % palette.length]}">● ${item.name}</span>`).join("&nbsp;&nbsp;");
  container.innerHTML = svg + `<div class="small">${legend}</div>`;
}

function renderHistorical(payload) {
  $("#history-range").textContent = `${payload.start_date} — ${payload.end_date}`;
  const vibrationRows = payload.vibration_trends || [];
  const projectionByMachine = new Map((payload.projections || []).map((item) => [item.machine_id, item]));
  const primaryIds = ["CNC-03", "CNC-07", "CNC-09"];
  const vibrationSeries = primaryIds.map((machineId, index) => {
    const rows = vibrationRows.filter((row) => row.machine_id === machineId && row.avg_vibration_mms !== null);
    const projection = projectionByMachine.get(machineId);
    const points = rows.map((row) => ({ x: new Date(row.hour_start).getTime(), y: Number(row.avg_vibration_mms) }));
    if (projection && projection.rul_hours > 0) {
      points.push({ x: new Date(projection.projected_timestamp).getTime(), y: Number(projection.projected_vibration_mms) });
    }
    return {
      name: machineId,
      color: palette[index],
      points,
      projection: projection && projection.rul_hours > 0
        ? [
          { x: new Date(projection.current_timestamp).getTime(), y: Number(projection.current_vibration_mms) },
          { x: new Date(projection.projected_timestamp).getTime(), y: Number(projection.projected_vibration_mms) }
        ]
        : []
    };
  }).filter((item) => item.points.length);
  makeLineChart("#vibration-chart", vibrationSeries, { minY: 0, maxY: 8, threshold: payload.critical_vibration_threshold_mms });

  const dailyRows = payload.daily_health_trends || [];
  const dailyMachines = [...new Set(dailyRows.map((row) => row.machine_id))];
  const healthSeries = dailyMachines.map((machineId, index) => ({
    name: machineId,
    color: palette[index % palette.length],
    points: dailyRows.filter((row) => row.machine_id === machineId && row.avg_health_index !== null)
      .map((row) => ({ x: new Date(`${row.calendar_date}T12:00:00Z`).getTime(), y: Number(row.avg_health_index) }))
  }));
  makeLineChart("#health-chart", healthSeries, { minY: 0, maxY: 100 });
  renderRankings(payload.machine_rankings || []);
  renderProduction(payload.hourly_parts || []);
  renderDowntime(payload.downtime_events || []);
}

function renderRankings(rows) {
  const target = $("#ranking-chart");
  if (!rows.length) return emptyChart("#ranking-chart", "Belum ada data ranking.");
  const maxDown = Math.max(1, ...rows.map((row) => Number(row.unplanned_downtime_minutes) || 0));
  const maxAlerts = Math.max(1, ...rows.map((row) => Number(row.alert_count) || 0));
  target.innerHTML = rows.slice(0, 10).map((row) => `
    <div class="bar-row"><span>${row.machine_id}</span><div class="bar-track" title="${number(row.unplanned_downtime_minutes, 1)} menit downtime"><div class="bar-fill" style="width:${Math.max(0, Number(row.unplanned_downtime_minutes) || 0) / maxDown * 100}%"></div></div><span class="bar-value">${number(row.unplanned_downtime_minutes, 0)}m</span></div>
    <div class="bar-row"><span class="muted">Alerts</span><div class="bar-track"><div class="bar-fill" style="width:${Math.max(0, Number(row.alert_count) || 0) / maxAlerts * 100}%;background:var(--blue)"></div></div><span class="bar-value">${number(row.alert_count, 0)}</span></div>`).join("");
}

function renderProduction(rows) {
  const target = $("#production-chart");
  if (!rows.length) return emptyChart("#production-chart", "Belum ada data produksi historis.");
  target.innerHTML = `<div class="table-wrap"><table><thead><tr><th>Waktu</th><th>Mesin</th><th>Shift</th><th>Parts</th></tr></thead><tbody>${rows.slice(-120).reverse().map((row) => `<tr><td>${timeLabel(row.hour_start)}</td><td>${row.machine_id}</td><td>${row.production_shift || "—"}</td><td class="numeric">${number(row.parts_produced, 0)}</td></tr>`).join("")}</tbody></table></div>`;
}

function renderDowntime(rows) {
  const target = $("#downtime-table");
  if (!rows.length) return emptyChart("#downtime-table", "Belum ada event downtime.");
  target.innerHTML = `<table><thead><tr><th>Mesin</th><th>Kode</th><th>Mulai</th><th>Selesai</th><th>Durasi</th><th>Status</th></tr></thead><tbody>${rows.map((row) => `<tr><td>${row.machine_id}</td><td>${row.failure_code}</td><td>${timeLabel(row.start_time)}</td><td>${timeLabel(row.end_time)}</td><td class="numeric">${number(row.duration_minutes, 1)} m</td><td>${row.status}</td></tr>`).join("")}</tbody></table>`;
}

function renderDataQuality(payload) {
  const rows = payload.summary || [];
  const target = $("#dq-chart");
  if (!rows.length) return emptyChart("#dq-chart", "Belum ada ringkasan audit ETL.");
  target.innerHTML = `<div class="table-wrap"><table><thead><tr><th>Fault category</th><th>Disisipkan</th><th>Tertangkap</th><th>Unmatched</th><th>Catch rate</th></tr></thead><tbody>${rows.map((row) => `<tr><td>${faultLabels[row.fault_type] || row.fault_type}</td><td class="numeric">${number(row.injected_count, 0)}</td><td class="numeric">${number(row.caught_count, 0)}</td><td class="numeric">${number(row.unmatched_count, 0)}</td><td class="numeric">${row.catch_rate_pct === null ? "—" : `${number(row.catch_rate_pct, 2)}%`}</td></tr>`).join("")}</tbody></table></div>`;
  const totals = payload.totals || {};
  $("#dq-totals").innerHTML = `
    <div class="dq-total"><span>Disisipkan</span><strong>${number(totals.injected_count, 0)}</strong></div>
    <div class="dq-total"><span>Tertangkap ETL</span><strong>${number(totals.caught_count, 0)}</strong></div>
    <div class="dq-total"><span>Unmatched</span><strong>${number(totals.unmatched_count, 0)}</strong></div>`;
  const latest = rows.map((row) => row.processed_at).filter(Boolean).sort().pop();
  $("#dq-processed").textContent = latest ? `ETL terakhir: ${timeLabel(latest)}` : "Belum ada waktu proses ETL.";
}

async function refreshRealtime() {
  try {
    renderMachines(await getJson("/api/realtime"));
    $("#page-error").hidden = true;
  } catch (error) {
    showError(`Gagal memuat data real-time: ${error.message}`);
  }
}

async function refreshHistorical() {
  const end = new Date();
  const start = new Date(end.getTime() - 6 * 24 * 60 * 60 * 1000);
  try {
    renderHistorical(await getJson(`/api/historical?start=${start.toISOString().slice(0, 10)}&end=${end.toISOString().slice(0, 10)}`));
  } catch (error) {
    showError(`Gagal memuat data historis: ${error.message}`);
  }
}

async function refreshAudit() {
  try {
    renderDataQuality(await getJson("/api/data-quality"));
  } catch (error) {
    showError(`Gagal memuat audit data quality: ${error.message}`);
  }
}

$("#refresh-etl").addEventListener("click", async (event) => {
  const button = event.currentTarget;
  button.disabled = true;
  button.textContent = "Memicu ETL...";
  try {
    const response = await fetch("/api/trigger-etl", { method: "POST", headers: { Accept: "application/json" } });
    const payload = await response.json();
    if (!response.ok) throw new Error(payload.details || payload.error || `HTTP ${response.status}`);
    button.textContent = `ETL ${payload.state || "queued"}`;
    window.setTimeout(() => { button.textContent = "Trigger Manual ETL Refresh"; }, 4000);
  } catch (error) {
    showError(`Gagal memicu ETL: ${error.message}`);
    button.textContent = "Trigger Manual ETL Refresh";
  } finally {
    button.disabled = false;
  }
});

refreshRealtime();
refreshHistorical();
refreshAudit();
window.setInterval(refreshRealtime, 4000);

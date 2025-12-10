// static/app.js
document.addEventListener("DOMContentLoaded", () => {
  const src = document.getElementById("src");
  const dst = document.getElementById("dst");
  const out = document.getElementById("out");
  const go = document.getElementById("go");
  const clearBtn = document.getElementById("clear");
  const spinner = document.getElementById("spinner");
  const statusLine = document.getElementById("status-line");
  const mapEl = document.getElementById('map');
  const sparkAppsSelect = document.getElementById('spark-apps');
  const sparkRefreshBtn = document.getElementById('spark-refresh');
  const sparkStatus = document.getElementById('spark-status');
  const sparkJobsEl = document.getElementById('spark-jobs');
  const sparkStagesEl = document.getElementById('spark-stages');
  const sparkExecutorsEl = document.getElementById('spark-executors');
  const sparkStorageEl = document.getElementById('spark-storage');

  // Leaflet map variables
  let map = null;
  let routeLayer = null;
  let markerLayerGroup = null;

  function initMap() {
    if (!mapEl) return;
    try {
      console.log('initMap() called, Leaflet L exists:', typeof L !== 'undefined');
      map = L.map('map', { scrollWheelZoom: false }).setView([20.6, 78.9], 4);
      L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png', {
        maxZoom: 19,
        attribution: '&copy; OpenStreetMap contributors'
      }).addTo(map);

      markerLayerGroup = L.layerGroup().addTo(map);
    } catch (e) {
      console.warn('Leaflet not available', e);
    }
  }

  // --- Spark dashboard client ------------------------------------------------
  async function fetchJson(path) {
    try {
      const r = await fetch(path);
      if (!r.ok) throw new Error(`${r.status} ${r.statusText}`);
      return await r.json();
    } catch (e) {
      console.warn('Spark fetch failed', path, e);
      return null;
    }
  }

  async function loadSparkApplications() {
    if (!sparkAppsSelect) return;
    sparkStatus.textContent = 'Loading applications...';
    const apps = await fetchJson('/api/spark/applications');
    sparkAppsSelect.innerHTML = '';
    if (!apps || apps.error) {
      sparkStatus.textContent = 'No Spark applications found';
      const opt = document.createElement('option'); opt.text = '(none)'; sparkAppsSelect.appendChild(opt);
      return;
    }
    apps.forEach(a => {
      const opt = document.createElement('option');
      opt.value = a.id || a.appId || a.applicationId || a['id'];
      opt.text = a.name ? `${a.name} (${opt.value})` : (opt.value || JSON.stringify(a));
      sparkAppsSelect.appendChild(opt);
    });
    sparkStatus.textContent = `Found ${apps.length} application(s)`;
    // auto-trigger load for selected app
    loadSparkForSelectedApp();
  }

  async function renderList(el, items, mapper) {
    if (!el) return;
    if (!items || items.length === 0) { el.innerHTML = '(no data)'; return; }
    const lines = items.map(mapper);
    el.innerHTML = '<ul class="compact">' + lines.map(l=>`<li>${l}</li>`).join('') + '</ul>';
  }

  async function loadSparkForSelectedApp() {
    if (!sparkAppsSelect) return;
    const appId = sparkAppsSelect.value;
    if (!appId) return;
    sparkStatus.textContent = `Loading data for ${appId}...`;

    const [jobs, stages, executors, storage] = await Promise.all([
      fetchJson(`/api/spark/applications/${encodeURIComponent(appId)}/jobs`),
      fetchJson(`/api/spark/applications/${encodeURIComponent(appId)}/stages`),
      fetchJson(`/api/spark/applications/${encodeURIComponent(appId)}/executors`),
      fetchJson(`/api/spark/applications/${encodeURIComponent(appId)}/storage`),
    ]);

    renderList(sparkJobsEl, Array.isArray(jobs) ? jobs : [], j => `#${j.jobId || j.jobID || j.job_id || j.id} — ${j.status || j.stageIds || ''}`);
    renderList(sparkStagesEl, Array.isArray(stages) ? stages : [], s => `#${s.stageId || s.id} — ${s.name || s.attempts && s.attempts[0] && s.attempts[0].details || ''}`);
    renderList(sparkExecutorsEl, Array.isArray(executors) ? executors : [], e => `${e.id || e.executorId} — ${e.hostPort || e.hostPort || e.address || ''} — tasks: ${e.totalTasks ?? e.rddBlocks ?? ''}`);
    renderList(sparkStorageEl, Array.isArray(storage) ? storage : [], r => `${r.name || r.id || r.rddId} — partitions: ${r.numPartitions ?? r.blocks ?? ''}`);

    sparkStatus.textContent = `Loaded data for ${appId}`;
  }

  if (sparkRefreshBtn) sparkRefreshBtn.addEventListener('click', loadSparkApplications);
  if (sparkAppsSelect) sparkAppsSelect.addEventListener('change', loadSparkForSelectedApp);
  // initial load (best-effort)
  loadSparkApplications();

  // airports list from Flask (index.html)
  function setStatus(text, muted = false) {
    if (statusLine) {
      statusLine.textContent = text;
      statusLine.className = muted ? 'status muted' : 'status';
    }
  }

  function showSpinner() { if (spinner) { spinner.style.display = 'block'; spinner.setAttribute('aria-hidden','false'); } }
  function hideSpinner() { if (spinner) { spinner.style.display = 'none'; spinner.setAttribute('aria-hidden','true'); } }

  if (typeof airports !== 'undefined' && Array.isArray(airports)) {
    airports.forEach(a => {
      const o1 = document.createElement("option");
      o1.value = a;
      o1.text = a;
      src.appendChild(o1);

      const o2 = document.createElement("option");
      o2.value = a;
      o2.text = a;
      dst.appendChild(o2);
    });
  } else {
    setStatus("Error: airports list not loaded from backend.", true);
  }

  // initialize map (if Leaflet loaded)
  initMap();

  go.addEventListener("click", async () => {
    const s = src.value;
    const d = dst.value;

    if (!s || !d) {
      setStatus("Choose both source and destination", true);
      return;
    }

    // show loading state
    setStatus("Running optimization...", true);
    showSpinner();
    go.disabled = true;

    try {
      const res = await fetch("/optimize", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ source: s, destination: d })
      });

      const j = await res.json();
      // support both formats:
      // 1) { status: "ok", routes: [...] }
      // 2) [ {...}, {...} ]
      let routes;

      if (Array.isArray(j)) {
        routes = j;
      } else if (j.status === "ok" && Array.isArray(j.routes)) {
        routes = j.routes;
      } else {
        setStatus("Error from server: " + (j.error || JSON.stringify(j)), false);
        out.innerHTML = '';
        return;
      }

      if (!routes || routes.length === 0) {
        setStatus("No routes found.", true);
        out.innerHTML = '';
        return;
      }

      setStatus(`Found ${routes.length} routes`);

      // Build a nice HTML table
      let html = "<table class='result-table'>";
      html += "<tr><th>Flight ID</th><th>Route ID</th><th>Route</th><th>Score</th></tr>";

      routes.forEach(r => {
        const scoreVal = r.score;
        const score =
          scoreVal && scoreVal.toFixed
            ? scoreVal.toFixed(2)
            : (scoreVal !== undefined ? scoreVal : "-");

        const routeText = Array.isArray(r.route_sequence) ? r.route_sequence.join(' → ') : (r.route_sequence ?? '');

        html += `
          <tr>
            <td>${r.flight_id ?? ""}</td>
            <td>${r.route_id ?? ""}</td>
            <td>${routeText}</td>
            <td>${score}</td>
          </tr>
        `;
      });

      html += "</table>";
      out.innerHTML = html;

      // Plot the first (best) route on the map, if we have airport coordinates
      try {
        const best = routes[0];
        if (best && map && typeof airports_meta !== 'undefined') {
          const seq = Array.isArray(best.route_sequence) ? best.route_sequence : String(best.route_sequence || '').split('-').map(s=>s.trim()).filter(Boolean);
          const latlngs = [];
          markerLayerGroup.clearLayers();
          seq.forEach(code => {
            const meta = airports_meta && airports_meta[code];
            if (meta && meta.lat !== undefined && meta.lon !== undefined) {
              latlngs.push([meta.lat, meta.lon]);
              const m = L.marker([meta.lat, meta.lon]).bindPopup(`<strong>${code}</strong>`);
              markerLayerGroup.addLayer(m);
            }
          });
          if (routeLayer) { map.removeLayer(routeLayer); routeLayer = null; }
          if (latlngs.length >= 2) {
            routeLayer = L.polyline(latlngs, { color: '#0b63ff', weight: 4, opacity: 0.9 }).addTo(map);
            map.fitBounds(routeLayer.getBounds(), { padding: [40, 40] });
          } else if (latlngs.length === 1) {
            map.setView(latlngs[0], 8);
          }
        }
      } catch (e) {
        console.warn('Map plotting failed', e);
      }

    } catch (err) {
      setStatus("Error: " + err, false);
      out.innerHTML = '';
    } finally {
      go.disabled = false;
      hideSpinner();
    }
  });

  if (clearBtn) {
    clearBtn.addEventListener('click', () => {
      src.selectedIndex = 0;
      dst.selectedIndex = 0;
      out.innerHTML = '';
      setStatus('No results yet', true);
      hideSpinner();
    });
  }
});

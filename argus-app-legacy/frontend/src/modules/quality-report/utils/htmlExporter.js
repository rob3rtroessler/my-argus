/**
 * HTML Report Exporter
 * 
 * Generates a self-contained HTML file with:
 * - Summary histograms (D3.js)
 * - Explorer scatter plot (D3.js)
 * - Case list table
 * - Case detail modal
 * 
 * All styling matches the CMX theme.
 */

// ============================================================================
// MAIN EXPORT FUNCTION
// ============================================================================

export async function generateHTMLReport(ruleId, cases, stats) {
  const reportData = {
    ruleId,
    cases,
    stats,
    generatedAt: new Date().toISOString(),
  };

  const html = `
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Coding Quality Report - ${ruleId}</title>
  <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap-icons@1.11.1/font/bootstrap-icons.css">
  ${generateStyles()}
</head>
<body>
  <div id="app">
    <!-- Header -->
    <header class="app-header">
      <div class="app-brand">
        <svg class="logo" width="24" height="24" viewBox="0 0 584 423" fill="none" xmlns="http://www.w3.org/2000/svg">
          <g clip-path="url(#clip0)">
            <path d="M221.185 362.75L253.69 401.281V422.098H210.639C96.1273 422.098 1.12078 329.318 0.00209861 213.131C-1.11658 95.8094 92.6089 0 207.977 0H303.48L336.03 38.5947L336.165 59.4392H210.251C128.253 59.4392 59.8334 125.506 58.5884 208.701C57.3163 293.369 124.825 362.659 207.977 362.659L221.185 362.75Z" fill="#973DDA"/>
            <path d="M369.024 295.767V316.621H209.378C152.172 316.621 104.375 269.119 105.35 211.09C106.162 163.267 139.009 123.235 183.008 112.195L212.95 147.687V168.595H208.629C184.992 168.595 164.838 187.215 163.945 211.181C163.007 236.374 182.935 257.182 207.564 257.182H336.474L369.024 295.767Z" fill="#FE6E4E"/>
            <path d="M245.323 146.284L212.701 109.172H374.774C431.98 109.172 479.777 156.674 478.802 214.703C477.99 262.526 445.143 302.557 401.144 313.598L400.82 290.309L371.202 257.198H375.523C399.16 257.198 419.314 238.578 420.207 214.612C421.145 189.419 401.217 168.611 376.588 168.611H245.251L245.323 146.284Z" fill="#CFC17F"/>
            <path d="M253.606 362.75L289.656 401.281V422.098H372.456C486.967 422.098 581.974 329.318 583.093 213.131C584.211 95.8094 490.486 0 375.118 0H332.869L368.875 38.5947L368.739 59.4392H372.835C454.832 59.4392 523.252 125.506 524.497 208.701C525.769 293.369 458.261 362.659 375.109 362.659L253.597 362.75H253.606Z" fill="#DBACFF"/>
          </g>
          <defs>
            <clipPath id="clip0">
              <rect width="583.102" height="422.098" fill="white"/>
            </clipPath>
          </defs>
        </svg>
        CMX
      </div>
      <div class="tabs">
        <span class="tab active">Coding Quality Report</span>
      </div>
      <div class="header-spacer"></div>
      <div class="header-right">
        <span class="rule-badge">
          <i class="bi bi-file-earmark-ruled"></i>
          ${escapeHtml(ruleId)}
        </span>
        <span class="date-badge">${new Date().toLocaleDateString()}</span>
      </div>
    </header>

    <!-- Grid Container -->
    <div class="grid-container">
      <!-- ROW 1: Summary Tile (Full Width) -->
      <div class="grid-row">
        <div class="tile tile-full" id="summary-tile">
          <div class="tile-header">
            <div class="tile-header-left">
              <span class="tile-title">Summary</span>
            </div>
            <div class="tile-header-right">
              <span class="badge">${cases.length} cases</span>
            </div>
          </div>
          <div class="tile-body">
            <div class="histograms-container">
              <!-- Cases Card -->
              <div class="histogram-card cases-card" data-type="cases">
                <div class="histogram-card-header">
                  <span class="histogram-title">CASES</span>
                </div>
                <div class="cases-count-display">
                  <span class="cases-count-value">${cases.length}</span>
                </div>
              </div>
              <!-- Score Histograms -->
              <div class="histogram-card" data-type="total">
                <div class="histogram-card-header">
                  <span class="histogram-title">TOTAL</span>
                  <div class="histogram-kpis">
                    <div class="kpi"><span class="kpi-value" id="total-avg">--</span><span class="kpi-label">Avg</span></div>
                    <div class="kpi kpi-accept"><span class="kpi-value" id="total-accept">--%</span><span class="kpi-label">≥9.8</span></div>
                  </div>
                </div>
                <div id="histogram-total" class="histogram-chart"></div>
              </div>
              <div class="histogram-card" data-type="cpt">
                <div class="histogram-card-header">
                  <span class="histogram-title">CPT</span>
                  <div class="histogram-kpis">
                    <div class="kpi"><span class="kpi-value" id="cpt-avg">--</span><span class="kpi-label">Avg</span></div>
                    <div class="kpi kpi-accept"><span class="kpi-value" id="cpt-accept">--%</span><span class="kpi-label">≥9.8</span></div>
                  </div>
                </div>
                <div id="histogram-cpt" class="histogram-chart"></div>
              </div>
              <div class="histogram-card" data-type="icd">
                <div class="histogram-card-header">
                  <span class="histogram-title">ICD</span>
                  <div class="histogram-kpis">
                    <div class="kpi"><span class="kpi-value" id="icd-avg">--</span><span class="kpi-label">Avg</span></div>
                    <div class="kpi kpi-accept"><span class="kpi-value" id="icd-accept">--%</span><span class="kpi-label">≥9.8</span></div>
                  </div>
                </div>
                <div id="histogram-icd" class="histogram-chart"></div>
              </div>
              <div class="histogram-card" data-type="mod">
                <div class="histogram-card-header">
                  <span class="histogram-title">MOD</span>
                  <div class="histogram-kpis">
                    <div class="kpi"><span class="kpi-value" id="mod-avg">--</span><span class="kpi-label">Avg</span></div>
                    <div class="kpi kpi-accept"><span class="kpi-value" id="mod-accept">--%</span><span class="kpi-label">≥9.8</span></div>
                  </div>
                </div>
                <div id="histogram-mod" class="histogram-chart"></div>
              </div>
            </div>
          </div>
        </div>
      </div>

      <!-- ROW 2: Explorer + Case List (50/50) -->
      <div class="grid-row grid-row-split">
        <!-- Explorer Tile -->
        <div class="tile tile-half" id="explorer-tile">
          <div class="tile-header">
            <div class="tile-header-left">
              <span class="tile-title">Case Explorer</span>
            </div>
            <div class="tile-header-right">
              <span class="badge" id="explorer-count">${cases.length} cases</span>
              <div class="settings-dropdown">
                <button class="btn-icon-badge" id="settings-btn" title="Visualization Settings">
                  <i class="bi bi-sliders"></i>
                </button>
                <div class="settings-panel" id="settings-panel" style="display: none;">
                  <div class="settings-section">
                    <div class="settings-section-title">Axes</div>
                    <div class="settings-group">
                      <label class="settings-label">X-Axis</label>
                      <select class="settings-select" id="x-axis-select">
                        <option value="overall_final_category">Severity (Overall)</option>
                        <option value="icd_final_category">Severity (ICD)</option>
                        <option value="cpt_final_category">Severity (CPT)</option>
                        <option value="modifier_final_category">Severity (Modifier)</option>
                      </select>
                    </div>
                    <div class="settings-group">
                      <label class="settings-label">Y-Axis</label>
                      <select class="settings-select" id="y-axis-select">
                        <option value="total_new_score">Total Score</option>
                        <option value="icd_new_score">ICD Score</option>
                        <option value="cpt_new_score">CPT Score</option>
                        <option value="modifier_new_score">Modifier Score</option>
                      </select>
                    </div>
                  </div>
                  <div class="settings-divider"></div>
                  <div class="settings-section">
                    <div class="settings-section-title">Appearance</div>
                    <div class="settings-group">
                      <label class="settings-label">Color By</label>
                      <select class="settings-select" id="color-select">
                        <option value="overall_final_category">Severity (Overall)</option>
                        <option value="icd_final_category">Severity (ICD)</option>
                        <option value="cpt_final_category">Severity (CPT)</option>
                        <option value="modifier_final_category">Severity (Modifier)</option>
                      </select>
                    </div>
                  </div>
                  <div class="settings-divider"></div>
                  <div class="settings-section">
                    <div class="settings-toggle">
                      <input type="checkbox" id="aggregate-toggle" checked>
                      <label for="aggregate-toggle">Aggregate overlapping points</label>
                    </div>
                  </div>
                </div>
              </div>
            </div>
          </div>
          <div class="tile-body">
            <div id="explorer-chart"></div>
            <div class="explorer-footer">
              <div class="explorer-legend" id="explorer-legend">
                <!-- Populated by JS based on colorField -->
              </div>
              <div class="explorer-info" id="hover-info">Hover over points for details</div>
            </div>
          </div>
        </div>

        <!-- Case List Tile -->
        <div class="tile tile-half" id="caselist-tile">
          <div class="tile-header">
            <div class="tile-header-left">
              <span class="tile-title">Case List</span>
            </div>
            <div class="tile-header-right">
              <span class="badge" id="case-count">${cases.length} cases</span>
            </div>
          </div>
          <div class="tile-body">
            <div class="table-container">
              <table id="case-table">
                <thead>
                  <tr>
                    <th class="sortable" data-sort="case_id">Case ID</th>
                    <th class="sortable" data-sort="total_new_score">Total</th>
                    <th class="sortable" data-sort="cpt_new_score">CPT</th>
                    <th class="sortable" data-sort="icd_new_score">ICD</th>
                    <th class="sortable" data-sort="modifier_new_score">MOD</th>
                    <th class="sortable" data-sort="overall_final_category">Severity</th>
                  </tr>
                </thead>
                <tbody id="case-table-body">
                  <!-- Populated by JS -->
                </tbody>
              </table>
            </div>
          </div>
        </div>
      </div>
    </div>

    <!-- Case Detail Modal -->
    <div id="modal-overlay" class="modal-overlay" style="display: none;">
      <div class="modal-content">
        <div class="modal-header">
          <div class="modal-header-left">
            <span class="modal-header-accent"></span>
            <h3 id="modal-title">Case Details</h3>
          </div>
          <button class="modal-close" onclick="closeModal()" title="Close">&times;</button>
        </div>
        <div class="modal-body" id="modal-body">
          <!-- Populated by JS -->
        </div>
      </div>
    </div>
  </div>

  <!-- D3.js from CDN -->
  <script src="https://d3js.org/d3.v7.min.js"></script>
  
  <!-- Report Data -->
  <script>
    window.REPORT_DATA = ${JSON.stringify(reportData)};
  </script>
  
  <!-- Renderer -->
  <script>
${generateRendererScript()}
  </script>
</body>
</html>
`;

  // Download the file
  downloadFile(html, `quality-report-${ruleId}-${formatDate(new Date())}.html`);
}

// ============================================================================
// HELPER: Download file
// ============================================================================

function downloadFile(content, filename) {
  const blob = new Blob([content], { type: 'text/html;charset=utf-8' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
  URL.revokeObjectURL(url);
}

function formatDate(date) {
  return date.toISOString().split('T')[0];
}

// ============================================================================
// STYLES
// ============================================================================

function generateStyles() {
  return `
<style>
  :root {
    /* Brand Colors - matching CMX corporate */
    --cmx-purple: #973DDA;
    --cmx-lilac: #DBACFF;
    --cmx-coral: #FE6E4E;
    --cmx-gold: #CFC17F;
    
    /* Neutrals */
    --ink: #212529;
    --line: #e9ecef;
    --chip: #f8f9fa;
    --bg: #ffffff;
    --text: #212529;
    --text-muted: #6c757d;
    --border: #dee2e6;
    --white: #ffffff;
    --success: #198754;
    --warning: #ffc107;
    --danger: #dc3545;
    
    /* Tile accent system */
    --tile-accent: #973DDA;
    --accent-alpha: 8%;
    --accent-bd: 50%;
    --radius: 8px;
  }

  * {
    box-sizing: border-box;
    margin: 0;
    padding: 0;
  }

  html, body, #app {
    height: 100%;
    overflow: hidden;
  }

  body {
    font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif;
    background: var(--bg);
    color: var(--text);
    line-height: 1.5;
  }

  #app {
    display: flex;
    flex-direction: column;
  }

  /* ========== APP HEADER ========== */
  .app-header {
    height: 56px;
    background: var(--white);
    border-bottom: 2px solid;
    border-image: linear-gradient(90deg, var(--cmx-purple), var(--cmx-lilac)) 1;
    display: flex;
    align-items: center;
    gap: 16px;
    padding: 10px 16px;
    flex-shrink: 0;
  }
  
  .app-brand {
    font-weight: 700;
    letter-spacing: 0.5px;
    display: flex;
    align-items: center;
    gap: 0.5rem;
    color: var(--ink);
    text-decoration: none;
  }
  
  .app-brand .logo {
    width: 24px;
    height: 24px;
  }
  
  .tabs {
    display: flex;
    gap: 6px;
    margin-right: auto;
  }
  
  .tab {
    border: 1px solid #dee2e6;
    border-radius: 999px;
    padding: 6px 12px;
    background: #fff;
    color: #495057;
    font-weight: 500;
    font-size: 0.85rem;
    display: flex;
    align-items: center;
  }
  
  .tab.active {
    color: var(--cmx-purple);
    border-color: var(--cmx-purple);
    background: color-mix(in srgb, var(--cmx-purple) 12%, #fff);
  }
  
  .header-spacer {
    flex: 1;
  }

  .header-left {
    display: flex;
    align-items: center;
    gap: 16px;
  }

  .logo {
    font-size: 20px;
    font-weight: 700;
    letter-spacing: -0.5px;
  }

  .logo-cmx {
    color: var(--cmx-purple);
  }

  .logo-argus {
    color: var(--text-muted);
    font-weight: 400;
  }

  .header-divider {
    width: 1px;
    height: 24px;
    background: var(--border);
  }

  .page-title {
    font-size: 14px;
    font-weight: 500;
    color: var(--text);
  }

  .header-right {
    display: flex;
    align-items: center;
    gap: 12px;
  }

  .rule-badge {
    height: 32px;
    padding: 0 12px;
    display: inline-flex;
    align-items: center;
    gap: 8px;
    border: 1px solid var(--cmx-purple);
    border-radius: 6px;
    color: var(--cmx-purple);
    background: color-mix(in srgb, var(--cmx-purple) 12%, #fff);
    font-size: 0.85rem;
    font-weight: 600;
  }

  .date-badge {
    height: 32px;
    padding: 0 12px;
    display: inline-flex;
    align-items: center;
    border: 1px solid #dee2e6;
    border-radius: 6px;
    color: var(--text-muted);
    background: #fff;
    font-size: 0.85rem;
  }

  /* ========== GRID CONTAINER ========== */
  .grid-container {
    flex: 1;
    padding: 16px;
    display: flex;
    flex-direction: column;
    gap: 16px;
    overflow: hidden;
    min-height: 0;
    background: var(--white);
  }

  .grid-row {
    display: flex;
    gap: 12px;
  }

  .grid-row-split {
    flex: 1;
    min-height: 0;
  }

  /* ========== TILES ========== */
  .tile {
    --tile-bc: color-mix(in srgb, var(--tile-accent) var(--accent-bd), var(--line));
    background: var(--white);
    border-radius: var(--radius);
    border: 1px solid var(--tile-bc);
    box-shadow: none;
    display: flex;
    flex-direction: column;
    overflow: hidden;
  }

  .tile-full {
    width: 100%;
    height: 260px;
  }

  .tile-half {
    flex: 1;
    min-width: 0;
    min-height: 0;
  }

  .tile-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 10px 14px;
    background-color: color-mix(in srgb, var(--tile-accent) var(--accent-alpha), white);
    border-bottom: 1px solid color-mix(in srgb, var(--tile-accent) var(--accent-bd), transparent);
    flex-shrink: 0;
  }

  .tile-header-left {
    display: flex;
    align-items: center;
    gap: 10px;
  }

  /* tile-accent bar removed per design requirement */

  .tile-title {
    font-weight: 600;
    font-size: 13px;
    color: var(--text);
  }

  .tile-header-right {
    display: flex;
    align-items: center;
    gap: 8px;
  }

  .badge {
    background: var(--white);
    color: var(--text-muted);
    padding: 4px 10px;
    border-radius: 4px;
    border: 1px solid color-mix(in srgb, var(--tile-accent) var(--accent-bd), var(--line));
    font-size: 11px;
    font-weight: 500;
  }

  .tile-body {
    flex: 1;
    padding: 12px;
    overflow: hidden;
    display: flex;
    flex-direction: column;
    min-height: 0;
  }

  /* ========== SUMMARY TILE ========== */
  /* Cases count card styling */
  .cases-card .cases-count-display {
    flex: 1;
    display: flex;
    align-items: center;
    justify-content: center;
  }
  
  .cases-count-value {
    font-size: 32px;
    font-weight: 700;
    color: var(--text);
  }

  .histograms-container {
    flex: 1;
    display: grid;
    grid-template-columns: repeat(5, 1fr);
    gap: 12px;
    min-width: 0;
    padding: 12px;
  }

  /* Histogram Card - Compact professional design */
  .histogram-card {
    display: flex;
    flex-direction: column;
    min-width: 0;
    background: var(--white);
    border-radius: 6px;
    border: 1px solid var(--border);
    overflow: hidden;
  }

  .histogram-card-header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    padding: 6px 10px;
    border-bottom: 1px solid var(--border);
    background: #fafafa;
  }

  /* Color coding for each histogram type - subtle 1px colored line */
  .histogram-card[data-type="total"] .histogram-card-header { border-bottom-color: var(--cmx-purple); }
  .histogram-card[data-type="cpt"] .histogram-card-header { border-bottom-color: var(--cmx-coral); }
  .histogram-card[data-type="icd"] .histogram-card-header { border-bottom-color: var(--cmx-gold); }
  .histogram-card[data-type="mod"] .histogram-card-header { border-bottom-color: var(--cmx-lilac); }

  .histogram-title {
    font-size: 10px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.5px;
    color: var(--text);
  }

  .histogram-kpis {
    display: flex;
    gap: 10px;
  }

  .kpi {
    display: flex;
    align-items: baseline;
    gap: 3px;
  }

  .kpi-value {
    font-size: 12px;
    font-weight: 700;
    color: var(--text);
  }

  .kpi-label {
    font-size: 8px;
    color: var(--text-muted);
    text-transform: uppercase;
  }

  .kpi-accept .kpi-value {
    color: var(--success);
  }

  .histogram-chart {
    flex: 1;
    min-height: 70px;
    padding: 4px;
    display: flex;
    align-items: center;
    justify-content: center;
  }
  
  .histogram-chart svg {
    display: block;
  }

  .histogram-chart .bar {
    transition: opacity 0.15s;
  }

  .histogram-chart .bar:hover {
    opacity: 1 !important;
  }

  /* ========== EXPLORER TILE ========== */
  #explorer-chart {
    flex: 1;
    min-height: 0;
  }

  .explorer-footer {
    display: flex;
    justify-content: space-between;
    align-items: center;
    padding-top: 8px;
    border-top: 1px solid var(--border);
    margin-top: 8px;
  }

  .explorer-legend {
    display: flex;
    gap: 16px;
    font-size: 11px;
    color: var(--text-muted);
  }

  .legend-item {
    display: flex;
    align-items: center;
    gap: 4px;
  }

  .dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
  }

  .explorer-info {
    font-size: 11px;
    color: var(--text-muted);
    font-style: italic;
  }

  .explorer-point {
    /* fill set dynamically by colorScale */
    cursor: pointer;
    transition: all 0.15s;
    stroke: white;
    stroke-width: 1px;
  }

  .explorer-point:hover {
    opacity: 1 !important;
    stroke: var(--cmx-gold);
    stroke-width: 2px;
  }

  .explorer-point.selected {
    stroke: var(--cmx-gold);
    stroke-width: 2px;
    opacity: 1 !important;
  }

  /* D3 Brush */
  .selection {
    fill: var(--cmx-gold);
    fill-opacity: 0.2;
    stroke: var(--cmx-gold);
    stroke-width: 1px;
  }

  /* ========== SETTINGS PANEL ========== */
  .settings-dropdown {
    position: relative;
  }

  .btn-icon-badge {
    width: 26px;
    height: 26px;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    font-size: 13px;
    background: var(--white);
    border: 1px solid color-mix(in srgb, var(--tile-accent) var(--accent-bd), var(--line));
    border-radius: 4px;
    cursor: pointer;
    color: var(--text-muted);
    transition: all 0.15s;
  }

  .btn-icon-badge:hover {
    border-color: var(--cmx-purple);
    color: var(--cmx-purple);
  }

  .btn-icon-badge.active {
    border-color: var(--cmx-purple);
    color: var(--cmx-purple);
    background: color-mix(in srgb, var(--cmx-purple) 8%, white);
  }

  .btn-icon {
    width: 26px;
    height: 26px;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    font-size: 13px;
    background: transparent;
    border: 1px solid var(--border);
    border-radius: 4px;
    cursor: pointer;
    color: var(--text-muted);
    transition: all 0.15s;
  }

  .btn-icon:hover {
    background: var(--bg);
    color: var(--cmx-purple);
    border-color: var(--cmx-purple);
  }

  .btn-icon.active {
    background: var(--bg);
    color: var(--cmx-purple);
    border-color: var(--cmx-purple);
  }

  .settings-panel {
    position: absolute;
    top: 100%;
    right: 0;
    margin-top: 4px;
    width: 240px;
    background: var(--white);
    border: 1px solid var(--border);
    border-radius: 6px;
    box-shadow: 0 4px 12px rgba(0,0,0,0.15);
    z-index: 100;
    padding: 12px;
  }

  .settings-section {
    margin-bottom: 8px;
  }

  .settings-section:last-child {
    margin-bottom: 0;
  }

  .settings-section-title {
    font-size: 10px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.5px;
    color: var(--cmx-purple);
    margin-bottom: 8px;
  }

  .settings-group {
    margin-bottom: 8px;
  }

  .settings-group:last-child {
    margin-bottom: 0;
  }

  .settings-label {
    display: block;
    font-size: 10px;
    font-weight: 600;
    color: var(--text-muted);
    margin-bottom: 4px;
    text-transform: uppercase;
    letter-spacing: 0.3px;
  }

  .settings-select {
    width: 100%;
    padding: 6px 8px;
    font-size: 11px;
    border: 1px solid var(--border);
    border-radius: 4px;
    background: var(--white);
    color: var(--text);
    cursor: pointer;
  }

  .settings-select:focus {
    outline: none;
    border-color: var(--cmx-purple);
  }

  .settings-divider {
    height: 1px;
    background: var(--border);
    margin: 10px 0;
  }

  .settings-toggle {
    display: flex;
    align-items: center;
    gap: 8px;
  }

  .settings-toggle input[type="checkbox"] {
    width: 34px;
    height: 18px;
    appearance: none;
    background: var(--bg-dark);
    border-radius: 9px;
    position: relative;
    cursor: pointer;
    transition: background 0.15s;
  }

  .settings-toggle input[type="checkbox"]:checked {
    background: var(--cmx-purple);
  }

  .settings-toggle input[type="checkbox"]::after {
    content: '';
    position: absolute;
    width: 14px;
    height: 14px;
    background: var(--white);
    border-radius: 50%;
    top: 2px;
    left: 2px;
    transition: transform 0.15s;
    box-shadow: 0 1px 3px rgba(0,0,0,0.2);
  }

  .settings-toggle input[type="checkbox"]:checked::after {
    transform: translateX(16px);
  }

  .settings-toggle label {
    font-size: 11px;
    color: var(--text);
    cursor: pointer;
  }

  /* ========== CASE LIST TILE ========== */
  .table-container {
    flex: 1;
    overflow: auto;
    min-height: 0;
  }

  table {
    width: 100%;
    border-collapse: collapse;
    font-size: 12px;
  }

  th, td {
    padding: 8px 10px;
    text-align: left;
    border-bottom: 1px solid var(--border);
  }

  th {
    background: var(--bg);
    font-weight: 600;
    font-size: 10px;
    text-transform: uppercase;
    letter-spacing: 0.3px;
    color: var(--text-muted);
    position: sticky;
    top: 0;
    z-index: 1;
  }

  th.sortable {
    cursor: pointer;
    user-select: none;
  }

  th.sortable:hover {
    background: var(--bg-dark);
  }

  th.sorted-asc::after { content: ' ↑'; }
  th.sorted-desc::after { content: ' ↓'; }

  tbody tr {
    cursor: pointer;
    transition: background 0.15s;
  }

  tbody tr:hover {
    background: rgba(111, 66, 193, 0.05);
  }

  tbody tr.selected {
    background: rgba(111, 66, 193, 0.1);
  }

  .score-cell {
    font-weight: 500;
    font-family: 'SF Mono', Consolas, monospace;
    font-size: 11px;
  }

  .score-high { color: var(--success); }
  .score-mid { color: #b8860b; }
  .score-low { color: var(--danger); }

  /* ========== MODAL ========== */
  .modal-overlay {
    position: fixed;
    top: 0;
    left: 0;
    right: 0;
    bottom: 0;
    background: rgba(0,0,0,0.5);
    display: flex;
    align-items: center;
    justify-content: center;
    z-index: 1000;
  }

  .modal-content {
    background: var(--white);
    border-radius: 12px;
    width: 90%;
    max-width: 900px;
    max-height: 85vh;
    overflow: hidden;
    box-shadow: 0 20px 60px rgba(0,0,0,0.3);
  }

  .modal-header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    padding: 14px 20px;
    border-bottom: 1px solid var(--border);
    background: var(--cmx-purple);
    color: white;
  }

  .modal-header h3 {
    font-size: 15px;
    font-weight: 600;
  }

  .modal-close {
    background: none;
    border: none;
    color: white;
    font-size: 24px;
    cursor: pointer;
    opacity: 0.8;
    line-height: 1;
    padding: 0;
    width: 32px;
    height: 32px;
    display: flex;
    align-items: center;
    justify-content: center;
    border-radius: 4px;
    transition: all 0.15s;
  }

  .modal-close:hover {
    opacity: 1;
    background: rgba(255,255,255,0.1);
  }

  .modal-body {
    padding: 20px;
    overflow-y: auto;
    max-height: calc(85vh - 56px);
  }

  .detail-section {
    margin-bottom: 20px;
  }

  .detail-section-title {
    font-size: 12px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.5px;
    color: var(--text-muted);
    margin-bottom: 10px;
    padding-bottom: 6px;
    border-bottom: 1px solid var(--border);
  }

  .detail-grid {
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    gap: 12px;
  }

  .detail-item {
    display: flex;
    flex-direction: column;
    gap: 2px;
  }

  .detail-label {
    font-size: 11px;
    color: var(--text-muted);
    text-transform: uppercase;
  }

  .detail-value {
    font-size: 14px;
    font-weight: 500;
  }

  .codes-list {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }

  .code-tag {
    background: var(--bg);
    padding: 4px 8px;
    border-radius: 4px;
    font-size: 12px;
    font-family: 'SF Mono', Consolas, monospace;
  }

  .code-tag.added { background: #d4edda; color: #155724; }
  .code-tag.removed { background: #f8d7da; color: #721c24; }
  .code-tag.modified { background: #fff3cd; color: #856404; }

  /* ========== MODAL (Case Detail) ========== */
  .modal-content {
    max-width: 1100px;
    max-height: 90vh;
    width: 95%;
  }

  .modal-header {
    background-color: color-mix(in srgb, var(--tile-accent) var(--accent-alpha), white);
    border-bottom: 1px solid color-mix(in srgb, var(--tile-accent) var(--accent-bd), transparent);
    padding: 12px 16px;
    display: flex;
    align-items: center;
    justify-content: space-between;
  }

  .modal-header-left {
    display: flex;
    align-items: center;
    gap: 10px;
  }

  .modal-header-accent {
    width: 4px;
    height: 20px;
    background: var(--cmx-purple);
    border-radius: 2px;
  }

  .modal-header h3 {
    font-size: 14px;
    font-weight: 600;
    color: var(--text);
    margin: 0;
    display: flex;
    align-items: center;
    gap: 8px;
  }

  .modal-header .case-id {
    font-family: 'SF Mono', Consolas, monospace;
    font-size: 12px;
    color: var(--text-muted);
  }

  .modal-close {
    width: 28px;
    height: 28px;
    display: flex;
    align-items: center;
    justify-content: center;
    background: transparent;
    border: 1px solid var(--border);
    border-radius: 4px;
    cursor: pointer;
    color: var(--text-muted);
    font-size: 18px;
    line-height: 1;
    transition: all 0.15s;
  }

  .modal-close:hover {
    background: var(--bg);
    color: var(--text);
    border-color: var(--text-muted);
  }

  .modal-body {
    padding: 0;
    display: flex;
    max-height: calc(90vh - 50px);
    overflow: hidden;
  }

  .modal-left {
    flex: 0 0 55%;
    padding: 16px;
    overflow-y: auto;
    background: var(--white);
    border-right: 1px solid var(--border);
  }

  .modal-right {
    flex: 0 0 45%;
    padding: 16px;
    overflow-y: auto;
    background: #f8f9fa;
  }

  .section-title {
    font-size: 10px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.5px;
    color: var(--text-muted);
    margin-bottom: 12px;
    display: flex;
    align-items: center;
    gap: 6px;
  }

  .clinical-note {
    background: #f8f9fa;
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 16px;
    font-family: -apple-system, BlinkMacSystemFont, sans-serif;
    font-size: 13px;
    line-height: 1.6;
    white-space: pre-wrap;
    color: #2c3e50;
    max-height: 500px;
    overflow-y: auto;
  }

  /* Collapsible Card */
  .collapse-card {
    background: var(--white);
    border-radius: 6px;
    margin-bottom: 12px;
    box-shadow: 0 1px 3px rgba(0,0,0,0.05);
    overflow: hidden;
  }

  .collapse-header {
    padding: 10px 12px;
    background: var(--white);
    cursor: pointer;
    display: flex;
    align-items: center;
    justify-content: space-between;
    border-bottom: 1px solid var(--border);
    user-select: none;
  }

  .collapse-header:hover {
    background: #fafafa;
  }

  .collapse-header h6 {
    margin: 0;
    font-size: 11px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.3px;
    color: var(--text-muted);
  }

  .collapse-icon {
    font-size: 10px;
    color: var(--text-muted);
    transition: transform 0.2s;
  }

  .collapse-card.open .collapse-icon {
    transform: rotate(180deg);
  }

  .collapse-body {
    padding: 12px;
    background: #fafafa;
    display: none;
  }

  .collapse-card.open .collapse-body {
    display: block;
  }

  /* Score Table */
  .score-table {
    width: 100%;
    border-collapse: collapse;
    font-size: 12px;
    background: var(--white);
    border-radius: 4px;
    overflow: hidden;
  }

  .score-table th {
    font-size: 9px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.3px;
    color: var(--text-muted);
    padding: 8px;
    text-align: center;
    background: rgba(254, 110, 78, 0.05);
    border-bottom: 1px solid var(--border);
  }

  .score-table td {
    padding: 10px 8px;
    text-align: center;
    border-bottom: 1px solid var(--border);
  }

  .score-table .label-cell {
    text-align: right;
    font-size: 10px;
    font-weight: 600;
    text-transform: uppercase;
    color: var(--text-muted);
    background: #f8f9fa;
    padding-right: 12px;
  }

  .score-table .total-cell {
    font-size: 18px;
    font-weight: 700;
    font-family: 'SF Mono', Consolas, monospace;
    border-right: 1px solid var(--border);
  }

  .score-table .score-val {
    font-family: 'SF Mono', Consolas, monospace;
    font-weight: 500;
  }

  .severity-badge {
    display: inline-block;
    padding: 2px 8px;
    border-radius: 4px;
    font-size: 10px;
    font-weight: 600;
    color: white;
  }

  .severity-ideal { background: #28a745; }
  .severity-low { background: #17a2b8; }
  .severity-medium { background: #ffc107; color: #212529; }
  .severity-high { background: #fd7e14; }
  .severity-critical { background: #dc3545; }

  /* Small severity badge for tables */
  .severity-badge-sm {
    display: inline-block;
    padding: 2px 6px;
    border-radius: 3px;
    font-size: 10px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.3px;
  }

  /* Code Item */
  .code-item {
    background: var(--white);
    border: 1px solid var(--border);
    border-radius: 6px;
    margin-bottom: 8px;
    overflow: hidden;
  }

  .code-item-header {
    padding: 8px 10px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-wrap: wrap;
  }

  .code-item-left {
    display: flex;
    align-items: center;
  }

  .code-item-right {
    display: flex;
    align-items: center;
  }

  .code-badge {
    display: flex;
    font-size: 11px;
    border-radius: 4px;
    overflow: hidden;
    border: 1px solid var(--border);
  }

  .code-badge .code-value {
    background: #f8f9fa;
    padding: 3px 8px;
    font-family: 'SF Mono', Consolas, monospace;
    font-weight: 600;
  }

  .code-badge .code-status {
    padding: 3px 8px;
    font-weight: 600;
  }

  .code-badge .code-status.original {
    background: #DBACFF;
    color: #212529;
  }

  .code-badge .code-status.added {
    background: #CFC17F;
    color: #212529;
  }

  .penalty-badge {
    display: flex;
    font-size: 11px;
    border-radius: 4px;
    overflow: hidden;
    border: 1px solid;
  }

  .penalty-badge .penalty-value {
    background: var(--white);
    padding: 3px 8px;
    font-family: 'SF Mono', Consolas, monospace;
    font-weight: 600;
  }

  .penalty-badge .penalty-category {
    padding: 3px 8px;
    font-weight: 600;
    color: white;
  }

  .code-item-assessment {
    padding: 0 10px 8px;
    font-size: 11px;
    color: var(--text-muted);
    font-style: italic;
  }

  /* Patient Context */
  .context-grid {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 8px;
    font-size: 12px;
  }

  .context-item {
    display: flex;
    gap: 8px;
  }

  .context-label {
    color: var(--text-muted);
    min-width: 100px;
  }

  .context-value {
    font-weight: 500;
    color: var(--text);
  }

  /* ========== RESPONSIVE ========== */
  @media (max-width: 1200px) {
    .grid-row-split {
      flex-direction: column;
    }
    
    .tile-half {
      height: 350px;
    }
  }

  @media (max-width: 768px) {
    .histograms-container {
      grid-template-columns: repeat(3, 1fr);
    }
    
    .tile-full {
      height: auto;
      min-height: 300px;
    }
    
    .detail-grid {
      grid-template-columns: 1fr;
    }
    
    .app-header {
      padding: 0 12px;
    }
    
    .page-title {
      display: none;
    }
  }

  @media print {
    html, body, #app {
      height: auto;
      overflow: visible;
    }
    
    .grid-container {
      overflow: visible;
    }
    
    .grid-row-split {
      flex-direction: column;
    }
    
    .tile-half {
      height: auto;
      min-height: 300px;
    }
    
    .modal-overlay { 
      display: none !important; 
    }
    
    .tile { 
      break-inside: avoid;
      page-break-inside: avoid;
    }
  }
</style>
`;
}

// ============================================================================
// HELPERS
// ============================================================================

function escapeHtml(str) {
  if (!str) return '';
  return String(str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#039;');
}

// ============================================================================
// RENDERER SCRIPT
// ============================================================================

function generateRendererScript() {
  return `
(function() {
  'use strict';

  const data = window.REPORT_DATA;
  const cases = data.cases || [];

  console.log('Report Data loaded:', cases.length, 'cases');

  // =========== STATE ===========
  let sortColumn = 'total_new_score';
  let sortDirection = 'desc';
  let filteredCases = [...cases];
  
  // Explorer configuration - matches default from ExplorerTile
  let explorerConfig = {
    xField: 'overall_final_category',
    yField: 'total_new_score',
    colorField: 'overall_final_category',
    sizeField: 'count',
    aggregationEnabled: true
  };

  // Category colors - matches the official severity scale
  const SEVERITY_COLORS = {
    '0_IDEAL': '#28a745',
    '1_LOW': '#17a2b8',
    '2_MEDIUM': '#ffc107', 
    '3_HIGH': '#fd7e14',
    '5_CRITICAL': '#dc3545',
    'IDEAL': '#28a745',
    'LOW': '#17a2b8',
    'MEDIUM': '#ffc107', 
    'HIGH': '#fd7e14',
    'CRITICAL': '#dc3545',
    'Unknown': '#6c757d'
  };
  
  const ACCEPTABILITY_COLORS = {
    'Acceptable': '#198754',
    'Not Acceptable': '#dc3545',
    'Unknown': '#6c757d'
  };
  
  // Labels for legend display
  const SEVERITY_LABELS = {
    '0_IDEAL': 'Ideal',
    '1_LOW': 'Low',
    '2_MEDIUM': 'Medium', 
    '3_HIGH': 'High',
    '5_CRITICAL': 'Critical'
  };

  // =========== INITIALIZE ===========
  function init() {
    console.log('Initializing report...');
    try {
      renderStats();
      renderHistograms();
      renderExplorer();
      renderTable();
      setupEventListeners();
      console.log('Report initialized successfully');
    } catch (err) {
      console.error('Error initializing report:', err);
    }
  }

  function waitForD3(callback) {
    if (typeof d3 !== 'undefined') {
      callback();
    } else {
      setTimeout(function() { waitForD3(callback); }, 50);
    }
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', function() {
      waitForD3(init);
    });
  } else {
    waitForD3(init);
  }

  // =========== STATS ===========
  function renderStats() {
    const totalScores = cases.map(c => c.total_new_score).filter(s => s != null);
    const cptScores = cases.map(c => c.cpt_new_score).filter(s => s != null);
    const icdScores = cases.map(c => c.icd_new_score).filter(s => s != null);
    const modScores = cases.map(c => c.modifier_new_score).filter(s => s != null);

    const avg = arr => arr.length ? (arr.reduce((a,b) => a+b, 0) / arr.length).toFixed(2) : '--';
    const accept = arr => arr.length ? ((arr.filter(s => s >= 9.8).length / arr.length) * 100).toFixed(1) + '%' : '--%';

    document.getElementById('total-avg').textContent = avg(totalScores);
    document.getElementById('total-accept').textContent = accept(totalScores);
    document.getElementById('cpt-avg').textContent = avg(cptScores);
    document.getElementById('cpt-accept').textContent = accept(cptScores);
    document.getElementById('icd-avg').textContent = avg(icdScores);
    document.getElementById('icd-accept').textContent = accept(icdScores);
    document.getElementById('mod-avg').textContent = avg(modScores);
    document.getElementById('mod-accept').textContent = accept(modScores);
  }

  // =========== HISTOGRAMS ===========
  // Corporate colors for each histogram
  const HISTOGRAM_COLORS = {
    total: '#973DDA',  // CMX Purple
    cpt: '#FE6E4E',    // CMX Coral
    icd: '#CFC17F',    // CMX Gold
    mod: '#DBACFF'     // CMX Lilac
  };

  function renderHistograms() {
    renderHistogram('#histogram-total', cases.map(c => c.total_new_score).filter(s => s != null), HISTOGRAM_COLORS.total, 'total');
    renderHistogram('#histogram-cpt', cases.map(c => c.cpt_new_score).filter(s => s != null), HISTOGRAM_COLORS.cpt, 'cpt');
    renderHistogram('#histogram-icd', cases.map(c => c.icd_new_score).filter(s => s != null), HISTOGRAM_COLORS.icd, 'icd');
    renderHistogram('#histogram-mod', cases.map(c => c.modifier_new_score).filter(s => s != null), HISTOGRAM_COLORS.mod, 'mod');
  }

  // Store brush selections for filtering
  const histogramBrushes = { total: null, cpt: null, icd: null, mod: null };

  function renderHistogram(selector, values, color, scoreField) {
    const container = document.querySelector(selector);
    if (!container || !values.length) return;

    // Proportional size: 85% width, 60% height
    const containerWidth = container.clientWidth || 150;
    const containerHeight = container.clientHeight || 80;
    const width = Math.floor(containerWidth * 0.85);
    const height = Math.floor(containerHeight * 0.60);
    const margin = { top: 2, right: 4, bottom: 12, left: 4 };

    const svg = d3.select(selector)
      .append('svg')
      .attr('width', width)
      .attr('height', height);

    const x = d3.scaleLinear()
      .domain([0, 10])
      .range([margin.left, width - margin.right]);

    const bins = d3.bin()
      .domain([0, 10])
      .thresholds(20)(values);

    const y = d3.scaleLinear()
      .domain([0, d3.max(bins, d => d.length)])
      .range([height - margin.bottom, margin.top]);

    // Bars with corporate color
    const bars = svg.selectAll('.bar')
      .data(bins)
      .enter()
      .append('rect')
      .attr('class', 'bar')
      .attr('x', d => x(d.x0) + 0.5)
      .attr('y', d => y(d.length))
      .attr('width', d => Math.max(0, x(d.x1) - x(d.x0) - 1))
      .attr('height', d => y(0) - y(d.length))
      .attr('fill', color)
      .attr('opacity', 0.7)
      .attr('rx', 1);

    // X Axis - only 0, 5, 10 with subtle styling
    svg.append('g')
      .attr('transform', 'translate(0,' + (height - margin.bottom) + ')')
      .call(d3.axisBottom(x).tickValues([0, 5, 10]).tickSize(2))
      .call(g => g.select('.domain').attr('stroke', '#e9ecef'))
      .call(g => g.selectAll('.tick line').attr('stroke', '#e9ecef'))
      .call(g => g.selectAll('.tick text')
        .style('font-size', '8px')
        .style('fill', '#adb5bd'));

    // Brush for filtering - use category color
    const brush = d3.brushX()
      .extent([[margin.left, margin.top], [width - margin.right, height - margin.bottom]])
      .on('brush end', function(event) {
        if (!event.selection) {
          // Brush cleared
          histogramBrushes[scoreField] = null;
          bars.attr('opacity', 0.7);
        } else {
          const [x0, x1] = event.selection.map(x.invert);
          histogramBrushes[scoreField] = [x0, x1];
          // Highlight bars in selection
          bars.attr('opacity', d => (d.x0 >= x0 && d.x1 <= x1) ? 1 : 0.3);
        }
        applyHistogramFilters();
      });

    const brushG = svg.append('g')
      .attr('class', 'brush')
      .call(brush);
    
    // Style the brush selection with category color
    brushG.selectAll('.selection')
      .attr('fill', color)
      .attr('fill-opacity', 0.2)
      .attr('stroke', color)
      .attr('stroke-width', 1);
    
    // Hide brush handles for cleaner look
    brushG.selectAll('.handle').style('display', 'none');
  }

  function applyHistogramFilters() {
    // Filter cases based on all active histogram brushes
    filteredCases = cases.filter(c => {
      if (histogramBrushes.total) {
        const [min, max] = histogramBrushes.total;
        if (c.total_new_score < min || c.total_new_score > max) return false;
      }
      if (histogramBrushes.cpt) {
        const [min, max] = histogramBrushes.cpt;
        if (c.cpt_new_score < min || c.cpt_new_score > max) return false;
      }
      if (histogramBrushes.icd) {
        const [min, max] = histogramBrushes.icd;
        if (c.icd_new_score < min || c.icd_new_score > max) return false;
      }
      if (histogramBrushes.mod) {
        const [min, max] = histogramBrushes.mod;
        if (c.modifier_new_score < min || c.modifier_new_score > max) return false;
      }
      return true;
    });

    // Update counts
    document.getElementById('case-count').textContent = filteredCases.length + ' cases';
    document.getElementById('explorer-count').textContent = filteredCases.length + ' cases';
    
    // Re-render explorer and table with filtered data
    renderExplorer();
    renderTable();
  }

  // =========== EXPLORER ===========
  function getColorScale() {
    if (explorerConfig.colorField.includes('acceptability')) {
      return d => ACCEPTABILITY_COLORS[d] || ACCEPTABILITY_COLORS['Unknown'];
    }
    // For severity fields, handle both prefixed (0_IDEAL) and unprefixed (IDEAL) versions
    return d => {
      if (!d) return SEVERITY_COLORS['Unknown'];
      // Try exact match first
      if (SEVERITY_COLORS[d]) return SEVERITY_COLORS[d];
      // Try matching the label part (after underscore)
      const label = d.replace(/^\\d_/, '').toUpperCase();
      return SEVERITY_COLORS[label] || SEVERITY_COLORS['Unknown'];
    };
  }

  function isCategorical(field) {
    return ['overall_final_category', 'icd_final_category', 'cpt_final_category', 
            'modifier_final_category', 'new_acceptability', 'gender'].includes(field);
  }

  function getFieldValue(d, field) {
    if (field.includes('.')) {
      const parts = field.split('.');
      let val = d;
      for (const part of parts) {
        val = val?.[part];
      }
      return val;
    }
    return d[field];
  }

  function aggregateData(data) {
    if (!explorerConfig.aggregationEnabled) {
      return data.map(d => ({ ...d, count: 1, cases: [d] }));
    }

    const groups = {};
    data.forEach(d => {
      const xVal = getFieldValue(d, explorerConfig.xField);
      const yVal = getFieldValue(d, explorerConfig.yField);
      const key = xVal + '|' + yVal;
      if (!groups[key]) {
        groups[key] = { 
          xVal, 
          yVal, 
          count: 0, 
          cases: [],
          [explorerConfig.xField]: xVal,
          [explorerConfig.yField]: yVal,
          [explorerConfig.colorField]: getFieldValue(d, explorerConfig.colorField)
        };
      }
      groups[key].count++;
      groups[key].cases.push(d);
    });

    return Object.values(groups);
  }

  function renderExplorer() {
    const container = document.getElementById('explorer-chart');
    if (!container || !filteredCases.length) return;

    // Clear previous
    container.innerHTML = '';

    const width = container.clientWidth || 600;
    const height = container.clientHeight || 300;
    const margin = { top: 20, right: 30, bottom: 50, left: 60 };

    const svg = d3.select('#explorer-chart')
      .append('svg')
      .attr('width', width)
      .attr('height', height);

    // Prepare data based on aggregation setting - use filteredCases
    let plotData;
    if (explorerConfig.aggregationEnabled) {
      // Aggregated mode - group points by x/y values
      plotData = aggregateData(filteredCases);
    } else {
      // Individual mode - each case is a point
      plotData = filteredCases.map(c => ({
        xVal: getFieldValue(c, explorerConfig.xField),
        yVal: getFieldValue(c, explorerConfig.yField),
        cases: [c],
        count: 1
      }));
    }
    
    const colorScale = getColorScale();
    const xIsCategorical = isCategorical(explorerConfig.xField);

    // Sort categories for severity fields (0_IDEAL, 1_LOW, 2_MEDIUM, 3_HIGH, 5_CRITICAL)
    const severityOrder = ['0_IDEAL', '1_LOW', '2_MEDIUM', '3_HIGH', '5_CRITICAL'];
    const acceptabilityOrder = ['Acceptable', 'Not Acceptable'];

    // X Scale
    let x;
    if (xIsCategorical) {
      let categories = [...new Set(plotData.map(d => d.xVal))].filter(Boolean);
      // Sort by appropriate order based on field type
      if (explorerConfig.xField.includes('_category')) {
        categories.sort((a, b) => {
          const aIdx = severityOrder.indexOf(a);
          const bIdx = severityOrder.indexOf(b);
          if (aIdx >= 0 && bIdx >= 0) return aIdx - bIdx;
          return a.localeCompare(b);
        });
      } else if (explorerConfig.xField.includes('acceptability')) {
        categories.sort((a, b) => {
          const aIdx = acceptabilityOrder.indexOf(a);
          const bIdx = acceptabilityOrder.indexOf(b);
          if (aIdx >= 0 && bIdx >= 0) return aIdx - bIdx;
          return a.localeCompare(b);
        });
      } else {
        categories.sort();
      }
      x = d3.scaleBand()
        .domain(categories)
        .range([margin.left, width - margin.right])
        .padding(0.3);
    } else {
      x = d3.scaleLinear()
        .domain([0, d3.max(plotData, d => d.xVal) || 10])
        .range([margin.left, width - margin.right]);
    }

    // Y Scale
    const yMax = d3.max(plotData, d => d.yVal) || 10;
    const y = d3.scaleLinear()
      .domain([0, Math.max(10, yMax * 1.05)])
      .range([height - margin.bottom, margin.top]);

    // Size scale for aggregated mode
    const sizeScale = explorerConfig.aggregationEnabled
      ? d3.scaleSqrt().domain([1, d3.max(plotData, d => d.count) || 1]).range([4, 18])
      : () => 5;

    // X Axis
    const xAxisG = svg.append('g')
      .attr('transform', 'translate(0,' + (height - margin.bottom) + ')');
    
    if (xIsCategorical) {
      xAxisG.call(d3.axisBottom(x).tickFormat(d => {
        // Shorten labels for display
        const short = { 
          '0_IDEAL': 'Ideal', '1_LOW': 'Low', '2_MEDIUM': 'Med', '3_HIGH': 'High', '5_CRITICAL': 'Crit',
          'Acceptable': 'Accept', 'Not Acceptable': 'Not Accept'
        };
        return short[d] || d;
      }))
        .selectAll('text')
        .style('font-size', '10px');
    } else {
      xAxisG.call(d3.axisBottom(x).ticks(6))
        .selectAll('text')
        .style('font-size', '10px');
    }

    // Y Axis
    svg.append('g')
      .attr('transform', 'translate(' + margin.left + ',0)')
      .call(d3.axisLeft(y).ticks(6))
      .selectAll('text')
      .style('font-size', '10px');

    // Axis Labels
    const getAxisLabel = (field) => {
      const labels = {
        'overall_final_category': 'Severity (Overall)',
        'icd_final_category': 'Severity (ICD)',
        'cpt_final_category': 'Severity (CPT)',
        'modifier_final_category': 'Severity (Modifier)',
        'new_acceptability': 'Acceptability',
        'total_new_score': 'Total Score',
        'icd_new_score': 'ICD Score',
        'cpt_new_score': 'CPT Score',
        'modifier_new_score': 'Modifier Score'
      };
      return labels[field] || field;
    };

    svg.append('text')
      .attr('x', width / 2)
      .attr('y', height - 8)
      .attr('text-anchor', 'middle')
      .style('font-size', '11px')
      .style('fill', '#666')
      .text(getAxisLabel(explorerConfig.xField));

    svg.append('text')
      .attr('transform', 'rotate(-90)')
      .attr('x', -height / 2)
      .attr('y', 15)
      .attr('text-anchor', 'middle')
      .style('font-size', '11px')
      .style('fill', '#666')
      .text(getAxisLabel(explorerConfig.yField));

    // Track selected cases
    let selectedCaseIds = new Set();

    // Points - sort so smaller circles render on top (larger first)
    const sortedPlotData = [...plotData].sort((a, b) => b.count - a.count);
    
    const pointsGroup = svg.append('g').attr('class', 'points-group');
    
    // Add slight jitter for categorical x values in individual mode
    const jitterScale = (xIsCategorical && !explorerConfig.aggregationEnabled) ? x.bandwidth() * 0.3 : 0;
    
    const points = pointsGroup.selectAll('.explorer-point')
      .data(sortedPlotData)
      .enter()
      .append('circle')
      .attr('class', 'explorer-point')
      .attr('cx', d => {
        const baseX = xIsCategorical ? x(d.xVal) + x.bandwidth() / 2 : x(d.xVal || 0);
        const jitter = jitterScale ? (Math.random() - 0.5) * jitterScale : 0;
        return baseX + jitter;
      })
      .attr('cy', d => y(d.yVal || 0))
      .attr('r', d => sizeScale(d.count))
      .attr('fill', d => {
        const firstCase = d.cases?.[0];
        return firstCase ? colorScale(getFieldValue(firstCase, explorerConfig.colorField)) : '#999';
      })
      .attr('opacity', 0.7)
      .style('cursor', 'pointer')
      .on('mouseover', function(event, d) {
        d3.select(this).attr('stroke', '#ffc107').attr('stroke-width', 2).attr('opacity', 1);
        if (d.count > 1) {
          document.getElementById('hover-info').textContent = d.count + ' cases at ' + d.xVal + ' | Avg Score: ' + (d.yVal?.toFixed(2) || d.yVal);
        } else {
          const caseId = d.cases?.[0]?.case_id || 'N/A';
          document.getElementById('hover-info').textContent = 'Case: ' + caseId + ' | Score: ' + (d.yVal?.toFixed(2) || d.yVal);
        }
      })
      .on('mouseout', function(event, d) {
        const hasSelected = d.cases?.some(c => selectedCaseIds.has(c.case_id));
        d3.select(this)
          .attr('stroke', hasSelected ? '#973DDA' : 'none')
          .attr('stroke-width', hasSelected ? 2 : 0)
          .attr('opacity', hasSelected ? 1 : 0.7);
        document.getElementById('hover-info').textContent = 'Hover over points for details';
      })
      .on('click', function(event, d) {
        event.stopPropagation();
        // Toggle selection for all cases in this point
        const allSelected = d.cases?.every(c => selectedCaseIds.has(c.case_id));
        if (allSelected) {
          d.cases?.forEach(c => selectedCaseIds.delete(c.case_id));
          d3.select(this).attr('stroke', 'none').attr('stroke-width', 0).attr('opacity', 0.7);
        } else {
          d.cases?.forEach(c => selectedCaseIds.add(c.case_id));
          d3.select(this).attr('stroke', '#973DDA').attr('stroke-width', 2).attr('opacity', 1);
        }
        updateFilteredFromSelection();
      });

    function updateFilteredFromSelection() {
      if (selectedCaseIds.size === 0) {
        filteredCases = [...cases];
      } else {
        filteredCases = cases.filter(c => selectedCaseIds.has(c.case_id));
      }
      document.getElementById('case-count').textContent = filteredCases.length + ' cases';
      document.getElementById('explorer-count').textContent = selectedCaseIds.size > 0 ? selectedCaseIds.size + ' selected' : cases.length + ' cases';
      renderTable();
    }

    // Brush for multi-select
    const brush = d3.brush()
      .extent([[margin.left, margin.top], [width - margin.right, height - margin.bottom]])
      .on('start', function() {
        // Clear previous selections on new brush
        selectedCaseIds.clear();
        points.attr('stroke', 'none').attr('stroke-width', 0).attr('opacity', 0.7);
      })
      .on('brush', function(event) {
        if (!event.selection) return;
        const [[x0, y0], [x1, y1]] = event.selection;
        points.each(function(d) {
          const cx = +d3.select(this).attr('cx');
          const cy = +d3.select(this).attr('cy');
          const isInBrush = cx >= x0 && cx <= x1 && cy >= y0 && cy <= y1;
          if (isInBrush) {
            d.cases?.forEach(c => selectedCaseIds.add(c.case_id));
            d3.select(this).attr('stroke', '#973DDA').attr('stroke-width', 2).attr('opacity', 1);
          }
        });
      })
      .on('end', function(event) {
        if (!event.selection) {
          // Brush cleared
          selectedCaseIds.clear();
          points.attr('stroke', 'none').attr('stroke-width', 0).attr('opacity', 0.7);
        }
        updateFilteredFromSelection();
      });

    svg.append('g')
      .attr('class', 'brush')
      .call(brush);

    // Update legend
    updateLegend();
  }

  function updateLegend() {
    const legend = document.getElementById('explorer-legend');
    
    if (explorerConfig.colorField.includes('acceptability')) {
      legend.innerHTML = Object.entries(ACCEPTABILITY_COLORS)
        .filter(([k]) => k !== 'Unknown')
        .map(([label, color]) => 
          '<span class="legend-item"><span class="dot" style="background:' + color + '"></span> ' + label + '</span>'
        ).join('');
    } else {
      // Show severity scale legend
      const severityOrder = ['0_IDEAL', '1_LOW', '2_MEDIUM', '3_HIGH', '5_CRITICAL'];
      legend.innerHTML = severityOrder.map(key => {
        const label = SEVERITY_LABELS[key] || key;
        const color = SEVERITY_COLORS[key];
        return '<span class="legend-item"><span class="dot" style="background:' + color + '"></span> ' + label + '</span>';
      }).join('');
    }
  }

  // =========== TABLE ===========
  function renderTable() {
    const tbody = document.getElementById('case-table-body');
    if (!tbody) return;

    const sorted = [...filteredCases].sort((a, b) => {
      const aVal = getFieldValue(a, sortColumn) ?? '';
      const bVal = getFieldValue(b, sortColumn) ?? '';
      if (typeof aVal === 'number' && typeof bVal === 'number') {
        return sortDirection === 'asc' ? aVal - bVal : bVal - aVal;
      }
      return sortDirection === 'asc' 
        ? String(aVal).localeCompare(String(bVal))
        : String(bVal).localeCompare(String(aVal));
    });

    tbody.innerHTML = sorted.slice(0, 500).map(c => {
      const scoreClass = (score) => {
        if (score >= 9.8) return 'score-high';
        if (score >= 7) return 'score-mid';
        return 'score-low';
      };

      const formatCaseId = (id) => {
        if (!id) return '--';
        const str = String(id);
        if (str.length <= 16) return str;
        // Format: HFHS...123456789...
        const letters = str.replace(/[^a-zA-Z]/g, '').substring(0, 4).toUpperCase();
        const digits = str.replace(/[^0-9]/g, '').substring(0, 9);
        if (!digits) return letters || str.substring(0, 12) + '...';
        return letters + '...' + digits + '...';
      };
      
      const getSeverityBadge = (cat) => {
        if (!cat) return '<span class="text-muted">--</span>';
        const label = cat.replace(/^\\d_/, '');
        let bgColor = '#6c757d';
        let textColor = '#fff';
        if (cat.includes('IDEAL')) bgColor = '#28a745';
        else if (cat.includes('LOW')) bgColor = '#17a2b8';
        else if (cat.includes('MEDIUM')) { bgColor = '#ffc107'; textColor = '#212529'; }
        else if (cat.includes('HIGH')) bgColor = '#fd7e14';
        else if (cat.includes('CRITICAL')) bgColor = '#dc3545';
        return '<span class="severity-badge-sm" style="background:' + bgColor + ';color:' + textColor + '">' + label + '</span>';
      };

      return '<tr data-id="' + escapeHtml(c.case_id) + '">' +
        '<td title="' + escapeHtml(c.case_id) + '">' + formatCaseId(c.case_id) + '</td>' +
        '<td class="score-cell ' + scoreClass(c.total_new_score) + '">' + (c.total_new_score?.toFixed(2) || '--') + '</td>' +
        '<td class="score-cell ' + scoreClass(c.cpt_new_score) + '">' + (c.cpt_new_score?.toFixed(2) || '--') + '</td>' +
        '<td class="score-cell ' + scoreClass(c.icd_new_score) + '">' + (c.icd_new_score?.toFixed(2) || '--') + '</td>' +
        '<td class="score-cell ' + scoreClass(c.modifier_new_score) + '">' + (c.modifier_new_score?.toFixed(2) || '--') + '</td>' +
        '<td>' + getSeverityBadge(c.overall_final_category) + '</td>' +
        '</tr>';
    }).join('');
    
    if (sorted.length > 500) {
      tbody.innerHTML += '<tr><td colspan="6" class="text-muted" style="text-align:center;font-style:italic;">Showing first 500 of ' + sorted.length + ' cases</td></tr>';
    }
  }

  function escapeHtml(str) {
    if (!str) return '';
    return String(str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  // =========== MODAL ===========
  function openModal(caseData) {
    const modal = document.getElementById('modal-overlay');
    const title = document.getElementById('modal-title');
    const body = document.getElementById('modal-body');

    // Scores
    const totalS = caseData.total_new_score ?? 10;
    const cptS = caseData.cpt_new_score ?? 10;
    const icdS = caseData.icd_new_score ?? 10;
    const modS = caseData.modifier_new_score ?? 10;
    
    // Penalties
    const totalPen = 10 - totalS;
    const cptPen = 10 - cptS;
    const icdPen = 10 - icdS;
    const modPen = 10 - modS;
    
    // Categories
    const totalCat = caseData.overall_final_category || '';
    const cptCat = caseData.cpt_final_category || '0_IDEAL';
    const icdCat = caseData.icd_final_category || '0_IDEAL';
    const modCat = caseData.modifier_final_category || '0_IDEAL';
    
    // Helper functions
    const formatPenalty = (val) => Math.abs(val) < 0.01 ? '0.00' : '-' + Math.abs(val).toFixed(2);
    
    const getSeverityClass = (cat) => {
      if (!cat) return 'severity-low';
      if (cat.includes('IDEAL')) return 'severity-ideal';
      if (cat.includes('LOW')) return 'severity-low';
      if (cat.includes('MEDIUM')) return 'severity-medium';
      if (cat.includes('HIGH')) return 'severity-high';
      if (cat.includes('CRITICAL')) return 'severity-critical';
      return 'severity-low';
    };
    
    const getSeverityLabel = (cat) => cat ? cat.replace(/^\\d_/, '') : 'N/A';
    
    const getTotalColor = (cat) => {
      const colors = { 'IDEAL': '#28a745', 'LOW': '#17a2b8', 'MEDIUM': '#ffc107', 'HIGH': '#fd7e14', 'CRITICAL': '#dc3545' };
      for (const [key, color] of Object.entries(colors)) {
        if (cat && cat.includes(key)) return color;
      }
      return '#212529';
    };
    
    // Extract codes from mapped data
    const extractCodes = (mapped) => {
      if (!mapped || !mapped.codes) return [];
      return mapped.codes.map((code, i) => ({
        code,
        isOriginal: mapped.original?.[i],
        assessment: mapped.assessments?.[i],
        category: mapped.new_category?.[i],
        errorScore: mapped.rubric_points?.[i] ?? mapped.new_error_score?.[i]
      }));
    };
    
    const cptCodes = extractCodes(caseData.mapped_cpt_v1);
    const icdCodes = extractCodes(caseData.mapped_icd_v1);
    const modCodes = extractCodes(caseData.mapped_modifier_v1);
    
    // Build code item HTML
    const renderCodeItem = (item) => {
      const statusClass = item.isOriginal ? 'original' : 'added';
      const statusLabel = item.isOriginal ? 'Original' : 'Added';
      const penaltyVal = item.errorScore != null ? '-' + Math.abs(item.errorScore).toFixed(2) : '-';
      const catLabel = item.category ? item.category.replace(/^\\d_/, '') : 'N/A';
      const catColor = getSeverityClass(item.category).replace('severity-', '');
      const catColorMap = { ideal: '#28a745', low: '#17a2b8', medium: '#ffc107', high: '#fd7e14', critical: '#dc3545' };
      const borderColor = catColorMap[catColor] || '#6c757d';
      
      return '<div class="code-item">' +
        '<div class="code-item-header">' +
          '<div class="code-item-left">' +
            '<div class="code-badge">' +
              '<span class="code-value">' + escapeHtml(item.code) + '</span>' +
              '<span class="code-status ' + statusClass + '">' + statusLabel + '</span>' +
            '</div>' +
          '</div>' +
          '<div class="code-item-right">' +
            '<div class="penalty-badge" style="border-color:' + borderColor + '">' +
              '<span class="penalty-value">' + penaltyVal + '</span>' +
              '<span class="penalty-category" style="background:' + borderColor + '">' + catLabel + '</span>' +
            '</div>' +
          '</div>' +
        '</div>' +
        '<div class="code-item-assessment">' + escapeHtml(item.assessment || 'No assessment details.') + '</div>' +
      '</div>';
    };
    
    // Render collapsible card
    const renderCard = (title, iconClass, content, isOpen) => {
      return '<div class="collapse-card ' + (isOpen ? 'open' : '') + '" onclick="this.classList.toggle(\\'open\\')">' +
        '<div class="collapse-header">' +
          '<h6><i class="bi ' + iconClass + '" style="margin-right:6px;"></i>' + title + '</h6>' +
          '<span class="collapse-icon">▼</span>' +
        '</div>' +
        '<div class="collapse-body" onclick="event.stopPropagation()">' + content + '</div>' +
      '</div>';
    };

    // Build header with case ID only (no metrics for customer)
    title.innerHTML = 'Case Detail: <span class="case-id">' + escapeHtml(caseData.case_id || 'Unknown') + '</span>';
    
    // Build two-column layout
    var html = '<div class="modal-left">' +
      '<div class="section-title"><i class="bi bi-file-text" style="margin-right:6px;"></i>Clinical Documentation</div>' +
      '<div class="clinical-note">' + escapeHtml(caseData.note || 'No clinical note available.') + '</div>' +
    '</div>';
    
    html += '<div class="modal-right">';
    
    // Quality Assessment Card
    const scoreTableContent = '<table class="score-table">' +
      '<thead><tr>' +
        '<th></th><th>TOTAL</th><th>CPT</th><th>ICD</th><th>MOD</th>' +
      '</tr></thead>' +
      '<tbody>' +
        '<tr>' +
          '<td class="label-cell">Score</td>' +
          '<td class="total-cell" style="color:' + getTotalColor(totalCat) + '">' + totalS.toFixed(2) + '</td>' +
          '<td class="score-val">' + cptS.toFixed(2) + '</td>' +
          '<td class="score-val">' + icdS.toFixed(2) + '</td>' +
          '<td class="score-val">' + modS.toFixed(2) + '</td>' +
        '</tr>' +
        '<tr>' +
          '<td class="label-cell">Penalty</td>' +
          '<td class="total-cell" style="color:#dc3545">' + formatPenalty(totalPen) + '</td>' +
          '<td class="score-val" style="color:#dc3545">' + formatPenalty(cptPen) + '</td>' +
          '<td class="score-val" style="color:#dc3545">' + formatPenalty(icdPen) + '</td>' +
          '<td class="score-val" style="color:#dc3545">' + formatPenalty(modPen) + '</td>' +
        '</tr>' +
        '<tr>' +
          '<td class="label-cell">Severity</td>' +
          '<td class="total-cell"><span class="severity-badge ' + getSeverityClass(totalCat) + '">' + getSeverityLabel(totalCat) + '</span></td>' +
          '<td><span class="severity-badge ' + getSeverityClass(cptCat) + '">' + getSeverityLabel(cptCat) + '</span></td>' +
          '<td><span class="severity-badge ' + getSeverityClass(icdCat) + '">' + getSeverityLabel(icdCat) + '</span></td>' +
          '<td><span class="severity-badge ' + getSeverityClass(modCat) + '">' + getSeverityLabel(modCat) + '</span></td>' +
        '</tr>' +
      '</tbody>' +
    '</table>';
    
    html += renderCard('Quality Assessment', 'bi-clipboard-check', scoreTableContent, true);
    
    // Patient Context Card
    const contextContent = '<div class="context-grid">' +
      '<div class="context-item"><span class="context-label">Service Line</span><span class="context-value">' + escapeHtml(caseData.service_line || '--') + '</span></div>' +
      '<div class="context-item"><span class="context-label">Health System</span><span class="context-value">' + escapeHtml(caseData.health_system || '--') + '</span></div>' +
      '<div class="context-item"><span class="context-label">DOS</span><span class="context-value">' + escapeHtml(caseData.date_of_service || '--') + '</span></div>' +
      '<div class="context-item"><span class="context-label">DOB</span><span class="context-value">' + escapeHtml(caseData.date_of_birth || '--') + '</span></div>' +
    '</div>';
    
    html += renderCard('Patient Context', 'bi-person-vcard', contextContent, false);
    
    // Code Lists
    if (cptCodes.length > 0) {
      html += renderCard('CPT Codes (' + cptCodes.length + ')', 'bi-tags', cptCodes.map(renderCodeItem).join(''), true);
    }
    
    if (icdCodes.length > 0) {
      html += renderCard('ICD Codes (' + icdCodes.length + ')', 'bi-tags', icdCodes.map(renderCodeItem).join(''), true);
    }
    
    if (modCodes.length > 0) {
      html += renderCard('Modifiers (' + modCodes.length + ')', 'bi-tags', modCodes.map(renderCodeItem).join(''), true);
    }
    
    html += '</div>'; // modal-right
    
    body.innerHTML = html;
    modal.style.display = 'flex';
  }

  window.closeModal = function() {
    document.getElementById('modal-overlay').style.display = 'none';
  };

  // =========== EVENT LISTENERS ===========
  function setupEventListeners() {
    // Settings panel toggle
    const settingsBtn = document.getElementById('settings-btn');
    const settingsPanel = document.getElementById('settings-panel');
    
    if (settingsBtn && settingsPanel) {
      settingsBtn.addEventListener('click', function(e) {
        e.stopPropagation();
        const isVisible = settingsPanel.style.display !== 'none';
        settingsPanel.style.display = isVisible ? 'none' : 'block';
        settingsBtn.classList.toggle('active', !isVisible);
      });
      
      // Close on outside click
      document.addEventListener('click', function(e) {
        if (!settingsPanel.contains(e.target) && e.target !== settingsBtn) {
          settingsPanel.style.display = 'none';
          settingsBtn.classList.remove('active');
        }
      });
      
      // X-Axis select
      document.getElementById('x-axis-select')?.addEventListener('change', function() {
        explorerConfig.xField = this.value;
        renderExplorer();
      });
      
      // Y-Axis select
      document.getElementById('y-axis-select')?.addEventListener('change', function() {
        explorerConfig.yField = this.value;
        renderExplorer();
      });
      
      // Color select
      document.getElementById('color-select')?.addEventListener('change', function() {
        explorerConfig.colorField = this.value;
        renderExplorer();
      });
      
      // Aggregation toggle
      document.getElementById('aggregate-toggle')?.addEventListener('change', function() {
        explorerConfig.aggregationEnabled = this.checked;
        renderExplorer();
      });
    }

    // Table sorting
    document.querySelectorAll('th.sortable').forEach(th => {
      th.addEventListener('click', function() {
        const col = this.dataset.sort;
        if (sortColumn === col) {
          sortDirection = sortDirection === 'asc' ? 'desc' : 'asc';
        } else {
          sortColumn = col;
          sortDirection = 'desc';
        }
        
        document.querySelectorAll('th.sortable').forEach(h => {
          h.classList.remove('sorted-asc', 'sorted-desc');
        });
        this.classList.add('sorted-' + sortDirection);
        
        renderTable();
      });
    });

    // Table row click -> modal
    document.getElementById('case-table-body').addEventListener('click', function(e) {
      const row = e.target.closest('tr');
      if (row && row.dataset.id) {
        const caseData = cases.find(c => c.case_id === row.dataset.id);
        if (caseData) openModal(caseData);
      }
    });

    // Modal backdrop click
    document.getElementById('modal-overlay').addEventListener('click', function(e) {
      if (e.target === this) closeModal();
    });

    // ESC to close modal
    document.addEventListener('keydown', function(e) {
      if (e.key === 'Escape') {
        closeModal();
        document.getElementById('settings-panel').style.display = 'none';
        document.getElementById('settings-btn').classList.remove('active');
      }
    });
  }
})();
`;
}

export default { generateHTMLReport };


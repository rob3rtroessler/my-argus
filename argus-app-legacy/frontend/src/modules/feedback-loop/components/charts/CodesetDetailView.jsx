/**
 * CodesetDetailView
 * 
 * Table-based view showing CMX prediction breakdown for a selected FBL codeset.
 * Each row is a different CMX prediction with inline sparklines and mini donuts.
 * Click a row to open the Prediction Deep Dive modal for detailed analysis.
 */
import React, { useState, useMemo, useCallback } from 'react';
import { format } from 'd3';
import PredictionDeepDiveModal from '../PredictionDeepDiveModal';

const fmt = format(',');
const fmtPct = format('.1f');

// Colors for match quality
const MATCH_COLORS = {
  exact: { bg: '#e8f5e9', border: '#4caf50', text: '#2e7d32', label: '✓' },
  partial: { bg: '#fff8e1', border: '#ffc107', text: '#f57c00', label: '≈' },
  miss: { bg: '#ffebee', border: '#ef5350', text: '#c62828', label: '✗' },
};

// Pastel colors for donut segments
const DONUT_COLORS = [
  '#7986cb', '#4db6ac', '#ffb74d', '#f06292', '#9575cd',
  '#4dd0e1', '#aed581', '#ff8a65', '#ba68c8', '#90a4ae',
];

/**
 * Aggregate raw cases by CMX predicted codeset
 */
function aggregateByCmxCodeset(rawCases, fblCodeset) {
  const groups = new Map();
  
  for (const c of rawCases) {
    const cptArr = Array.isArray(c.procedure_list_cmx_scit) 
      ? c.procedure_list_cmx_scit 
      : (c.procedure_list_cmx_scit ? String(c.procedure_list_cmx_scit).split(',') : []);
    const icdArr = Array.isArray(c.diagnosis_list_scit) 
      ? c.diagnosis_list_scit 
      : (c.diagnosis_list_scit ? String(c.diagnosis_list_scit).split(',') : []);
    
    const cptKey = cptArr.map(s => s.trim()).filter(Boolean).join(', ');
    const icdKey = icdArr.map(s => s.trim()).filter(Boolean).join(', ');
    const key = `${cptKey}||${icdKey}`;
    
    if (!groups.has(key)) {
      groups.set(key, {
        cmx_cpt: cptKey || '(none)',
        cmx_icd: icdKey || '(none)',
        count: 0,
        pre_reasons: {},
        post_reasons: {},
        cpt_confidences: [],
        icd_confidences: [],
      });
    }
    
    const g = groups.get(key);
    g.count++;
    
    if (c.pre_prediction_process_reason) {
      const reason = c.pre_prediction_process_reason;
      g.pre_reasons[reason] = (g.pre_reasons[reason] || 0) + 1;
    }
    if (c.post_prediction_process_reason) {
      const reason = c.post_prediction_process_reason;
      g.post_reasons[reason] = (g.post_reasons[reason] || 0) + 1;
    }
    
    if (c.ml_cpt_confidence != null) {
      g.cpt_confidences.push(Number(c.ml_cpt_confidence));
    }
    if (c.ml_icd_confidence != null) {
      g.icd_confidences.push(Number(c.ml_icd_confidence));
    }
  }
  
  const total = rawCases.length;
  const fblCpt = (fblCodeset?.cpt || '').trim().toLowerCase();
  const fblIcd = (fblCodeset?.icd || '').trim().toLowerCase();
  
  const result = Array.from(groups.values()).map(g => {
    const cmxCpt = g.cmx_cpt.toLowerCase();
    const cmxIcd = g.cmx_icd.toLowerCase();
    
    let matchType = 'miss';
    if (cmxCpt === fblCpt && cmxIcd === fblIcd) {
      matchType = 'exact';
    } else if (cmxCpt === fblCpt || cmxIcd === fblIcd) {
      matchType = 'partial';
    }
    
    return {
      ...g,
      matchType,
      percentage: total > 0 ? (g.count / total) * 100 : 0,
    };
  });
  
  result.sort((a, b) => {
    if (a.matchType === 'exact' && b.matchType !== 'exact') return -1;
    if (b.matchType === 'exact' && a.matchType !== 'exact') return 1;
    return b.count - a.count;
  });
  
  return result;
}

/**
 * Mini confidence sparkline (horizontal bars)
 */
function ConfidenceSparkline({ values, onHover, onLeave }) {
  if (!values || values.length === 0) {
    return <span style={{ color: '#ccc', fontSize: '9px' }}>—</span>;
  }
  
  const bins = Array(10).fill(0);
  values.forEach(v => {
    const idx = Math.min(9, Math.floor(v * 10));
    bins[idx]++;
  });
  const maxBin = Math.max(...bins, 1);
  
  return (
    <div 
      style={{ 
        display: 'flex', 
        alignItems: 'flex-end', 
        gap: '1px', 
        height: '16px',
        cursor: 'pointer',
      }}
      onMouseEnter={() => onHover?.(values, bins)}
      onMouseLeave={onLeave}
    >
      {bins.map((count, i) => (
        <div
          key={i}
          style={{
            width: '4px',
            height: `${Math.max(2, (count / maxBin) * 100)}%`,
            background: `rgba(126, 87, 194, ${0.3 + (i / 10) * 0.7})`,
            borderRadius: '1px',
          }}
        />
      ))}
    </div>
  );
}

/**
 * Mini donut chart for reasons
 */
function MiniDonut({ reasons, size = 20, onHover, onLeave }) {
  const entries = Object.entries(reasons || {}).filter(([, v]) => v > 0);
  
  if (entries.length === 0) {
    return (
      <div 
        style={{ 
          width: size, 
          height: size, 
          borderRadius: '50%', 
          background: '#f0f0f0',
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'center',
        }}
        onMouseEnter={() => onHover?.(null)}
        onMouseLeave={onLeave}
      >
        <span style={{ fontSize: '8px', color: '#aaa' }}>—</span>
      </div>
    );
  }
  
  entries.sort((a, b) => b[1] - a[1]);
  const total = entries.reduce((sum, [, v]) => sum + v, 0);
  
  // Build conic gradient
  let gradientStops = [];
  let cumulative = 0;
  entries.forEach(([reason, count], idx) => {
    const start = cumulative;
    const end = cumulative + (count / total) * 100;
    const color = DONUT_COLORS[idx % DONUT_COLORS.length];
    gradientStops.push(`${color} ${start}% ${end}%`);
    cumulative = end;
  });
  
  const gradient = `conic-gradient(${gradientStops.join(', ')})`;
  
  return (
    <div
      style={{
        width: size,
        height: size,
        borderRadius: '50%',
        background: gradient,
        cursor: 'pointer',
        position: 'relative',
      }}
      onMouseEnter={() => onHover?.(entries, total)}
      onMouseLeave={onLeave}
    >
      {/* Inner circle for donut effect */}
      <div
        style={{
          position: 'absolute',
          top: '25%',
          left: '25%',
          width: '50%',
          height: '50%',
          borderRadius: '50%',
          background: '#fff',
        }}
      />
    </div>
  );
}

/**
 * Main CodesetDetailView component
 */
export default function CodesetDetailView({
  data = [],
  fblCodeset = null,
  healthSystem = null,
  serviceLine = null,
  automationCategory = null,
  onHoverInfo,
}) {
  const [hoveredRow, setHoveredRow] = useState(null);
  const [selectedPrediction, setSelectedPrediction] = useState(null);
  const [isModalOpen, setIsModalOpen] = useState(false);
  
  // Aggregate data
  const predictions = useMemo(() => {
    if (!data || data.length === 0) return [];
    return aggregateByCmxCodeset(data, fblCodeset);
  }, [data, fblCodeset]);
  
  const totalCases = data?.length || 0;
  
  // Match summary
  const matchSummary = useMemo(() => {
    const exact = predictions.filter(p => p.matchType === 'exact').reduce((s, p) => s + p.count, 0);
    const partial = predictions.filter(p => p.matchType === 'partial').reduce((s, p) => s + p.count, 0);
    const miss = predictions.filter(p => p.matchType === 'miss').reduce((s, p) => s + p.count, 0);
    return { exact, partial, miss };
  }, [predictions]);
  
  // Filter cases for the selected prediction
  const selectedCases = useMemo(() => {
    if (!selectedPrediction || !data) return [];
    
    return data.filter(c => {
      const cptArr = Array.isArray(c.procedure_list_cmx_scit) 
        ? c.procedure_list_cmx_scit 
        : (c.procedure_list_cmx_scit ? String(c.procedure_list_cmx_scit).split(',') : []);
      const icdArr = Array.isArray(c.diagnosis_list_scit) 
        ? c.diagnosis_list_scit 
        : (c.diagnosis_list_scit ? String(c.diagnosis_list_scit).split(',') : []);
      
      const cptKey = cptArr.map(s => s.trim()).filter(Boolean).join(', ');
      const icdKey = icdArr.map(s => s.trim()).filter(Boolean).join(', ');
      
      return cptKey === selectedPrediction.cmx_cpt && icdKey === selectedPrediction.cmx_icd;
    });
  }, [data, selectedPrediction]);
  
  // Handle row click to open modal
  const handleRowClick = useCallback((pred) => {
    setSelectedPrediction(pred);
    setIsModalOpen(true);
  }, []);
  
  const handleCloseModal = useCallback(() => {
    setIsModalOpen(false);
    setSelectedPrediction(null);
  }, []);
  
  // Hover handlers
  const handlePreReasonHover = useCallback((pred, entries, total) => {
    if (!entries) {
      onHoverInfo?.('No pre-prediction processing applied');
      return;
    }
    const details = entries.map(([r, c]) => `${r}: ${c} (${fmtPct((c/total)*100)}%)`).join(' · ');
    onHoverInfo?.(`Pre-prediction: ${details}`);
  }, [onHoverInfo]);
  
  const handlePostReasonHover = useCallback((pred, entries, total) => {
    if (!entries) {
      onHoverInfo?.('No post-prediction processing applied');
      return;
    }
    const details = entries.map(([r, c]) => `${r}: ${c} (${fmtPct((c/total)*100)}%)`).join(' · ');
    onHoverInfo?.(`Post-prediction: ${details}`);
  }, [onHoverInfo]);
  
  const handleCptConfHover = useCallback((pred, values, bins) => {
    const avg = values.reduce((a, b) => a + b, 0) / values.length;
    const binStr = bins.map((c, i) => `${i*10}-${(i+1)*10}%: ${c}`).filter((_, i) => bins[i] > 0).join(', ');
    onHoverInfo?.(`CPT Confidence — Avg: ${(avg*100).toFixed(0)}% | Distribution: ${binStr}`);
  }, [onHoverInfo]);
  
  const handleIcdConfHover = useCallback((pred, values, bins) => {
    const avg = values.reduce((a, b) => a + b, 0) / values.length;
    const binStr = bins.map((c, i) => `${i*10}-${(i+1)*10}%: ${c}`).filter((_, i) => bins[i] > 0).join(', ');
    onHoverInfo?.(`ICD Confidence — Avg: ${(avg*100).toFixed(0)}% | Distribution: ${binStr}`);
  }, [onHoverInfo]);
  
  const handleRowHover = useCallback((pred) => {
    setHoveredRow(pred);
    const matchLabel = {
      exact: 'Exact match',
      partial: 'Partial match',
      miss: 'Different prediction',
    }[pred.matchType];
    onHoverInfo?.(`${matchLabel}: CMX predicted ${pred.cmx_cpt} · ${pred.cmx_icd} — ${pred.count} cases (${fmtPct(pred.percentage)}%) │ Click to deep dive`);
  }, [onHoverInfo]);
  
  const handleLeave = useCallback(() => {
    setHoveredRow(null);
    onHoverInfo?.(null);
  }, [onHoverInfo]);
  
  if (!fblCodeset) {
    return (
      <div style={{
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'center',
        height: '100%',
        color: '#888',
        textAlign: 'center',
        padding: '20px',
      }}>
        <div>
          <i className="bi bi-hand-index" style={{ fontSize: '24px', opacity: 0.4, marginBottom: '8px', display: 'block' }}></i>
          <div style={{ fontSize: '12px' }}>Select a codeset in the Explorer</div>
        </div>
      </div>
    );
  }
  
  if (predictions.length === 0) {
    return (
      <div style={{
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'center',
        height: '100%',
        color: '#888',
        fontSize: '12px',
      }}>
        No prediction data available
      </div>
    );
  }
  
  // Table styles
  const thStyle = {
    padding: '6px 8px',
    textAlign: 'left',
    fontSize: '9px',
    fontWeight: 600,
    color: '#888',
    textTransform: 'uppercase',
    letterSpacing: '0.3px',
    borderBottom: '1px solid #e8e8e8',
    whiteSpace: 'nowrap',
    position: 'sticky',
    top: 0,
    background: '#fafafa',
    zIndex: 1,
  };
  
  const tdStyle = {
    padding: '6px 8px',
    fontSize: '11px',
    borderBottom: '1px solid #f0f0f0',
    verticalAlign: 'middle',
  };
  
  const codeStyle = {
    fontFamily: 'ui-monospace, SFMono-Regular, monospace',
    fontSize: '10px',
    maxWidth: '100px',
    overflow: 'hidden',
    textOverflow: 'ellipsis',
    whiteSpace: 'nowrap',
  };
  
  return (
    <div className="codeset-detail-container" style={{ display: 'flex', flexDirection: 'column', height: '100%', overflow: 'hidden' }}>
      {/* Tile Context: Customer's submitted codeset */}
      <div className="tile-context" style={{
        padding: '8px 12px',
        background: 'linear-gradient(135deg, #f8f5fc 0%, #faf8fd 100%)',
        borderBottom: '1px solid #e8e0f0',
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'space-between',
        flexShrink: 0,
      }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
          <span style={{ 
            fontSize: '9px', 
            color: '#7e57c2', 
            fontWeight: 600, 
            textTransform: 'uppercase',
            letterSpacing: '0.5px',
          }}>
            Customer Codeset
          </span>
          {automationCategory && (
            <>
              <span style={{ color: '#d0c4e0' }}>│</span>
              <span style={{ 
                fontSize: '9px', 
                color: '#666',
                fontWeight: 500,
                background: '#f0f0f0',
                padding: '2px 6px',
                borderRadius: '4px',
              }}>
                {automationCategory}
              </span>
            </>
          )}
          <span style={{ color: '#d0c4e0' }}>│</span>
          <span style={{ 
            fontFamily: 'ui-monospace, monospace', 
            fontSize: '11px', 
            fontWeight: 600,
            color: '#5a4a6a',
          }}>
            {fblCodeset.cpt}
          </span>
          <span style={{ color: '#ccc', fontSize: '10px' }}>·</span>
          <span style={{ 
            fontFamily: 'ui-monospace, monospace', 
            fontSize: '11px', 
            fontWeight: 600,
            color: '#5a4a6a',
          }}>
            {fblCodeset.icd}
          </span>
          <span style={{ 
            fontSize: '10px', 
            color: '#888',
            background: '#fff',
            padding: '2px 6px',
            borderRadius: '10px',
            border: '1px solid #e8e0f0',
          }}>
            {fmt(totalCases)} cases
          </span>
        </div>
        
        {/* Match summary badges */}
        <div style={{ display: 'flex', gap: '8px', fontSize: '10px' }}>
          <span style={{ 
            display: 'flex', 
            alignItems: 'center', 
            gap: '3px',
            background: MATCH_COLORS.exact.bg,
            padding: '2px 6px',
            borderRadius: '10px',
            color: MATCH_COLORS.exact.text,
            fontWeight: 500,
          }}>
            ✓ {fmt(matchSummary.exact)}
          </span>
          <span style={{ 
            display: 'flex', 
            alignItems: 'center', 
            gap: '3px',
            background: MATCH_COLORS.partial.bg,
            padding: '2px 6px',
            borderRadius: '10px',
            color: MATCH_COLORS.partial.text,
            fontWeight: 500,
          }}>
            ≈ {fmt(matchSummary.partial)}
          </span>
          <span style={{ 
            display: 'flex', 
            alignItems: 'center', 
            gap: '3px',
            background: MATCH_COLORS.miss.bg,
            padding: '2px 6px',
            borderRadius: '10px',
            color: MATCH_COLORS.miss.text,
            fontWeight: 500,
          }}>
            ✗ {fmt(matchSummary.miss)}
          </span>
        </div>
      </div>
      
      {/* Table */}
      <div className="table-body" style={{ flex: 1, overflow: 'auto' }}>
        <table style={{ width: '100%', borderCollapse: 'collapse' }}>
          <thead className="table-header">
            <tr>
              <th style={{ ...thStyle, width: '24px', textAlign: 'center' }}></th>
              <th style={thStyle}>CPT</th>
              <th style={thStyle}>ICD</th>
              <th style={{ ...thStyle, textAlign: 'right' }}>Count</th>
              <th style={{ ...thStyle, textAlign: 'right' }}>%</th>
              <th style={{ ...thStyle, textAlign: 'center', width: '28px' }}>Pre</th>
              <th style={{ ...thStyle, textAlign: 'center' }}>CPT Conf</th>
              <th style={{ ...thStyle, textAlign: 'center' }}>ICD Conf</th>
              <th style={{ ...thStyle, textAlign: 'center', width: '28px' }}>Post</th>
            </tr>
          </thead>
          <tbody>
            {predictions.map((pred, idx) => {
              const matchStyle = MATCH_COLORS[pred.matchType];
              const isHovered = hoveredRow === pred;
              
              return (
                <tr 
                  key={`${pred.cmx_cpt}-${pred.cmx_icd}`}
                  onClick={() => handleRowClick(pred)}
                  onMouseEnter={() => handleRowHover(pred)}
                  onMouseLeave={handleLeave}
                  style={{
                    background: isHovered ? 'rgba(126, 87, 194, 0.06)' : (idx % 2 === 0 ? '#fff' : '#fafafa'),
                    transition: 'background 0.1s ease',
                    cursor: 'pointer',
                  }}
                >
                  {/* Match indicator */}
                  <td style={{ ...tdStyle, textAlign: 'center' }}>
                    <span style={{
                      display: 'inline-flex',
                      alignItems: 'center',
                      justifyContent: 'center',
                      width: '18px',
                      height: '18px',
                      borderRadius: '4px',
                      background: matchStyle.bg,
                      color: matchStyle.text,
                      fontSize: '10px',
                      fontWeight: 700,
                    }}>
                      {matchStyle.label}
                    </span>
                  </td>
                  
                  {/* CPT */}
                  <td style={{ ...tdStyle, ...codeStyle }} title={pred.cmx_cpt}>
                    {pred.cmx_cpt}
                  </td>
                  
                  {/* ICD */}
                  <td style={{ ...tdStyle, ...codeStyle }} title={pred.cmx_icd}>
                    {pred.cmx_icd}
                  </td>
                  
                  {/* Count */}
                  <td style={{ ...tdStyle, textAlign: 'right', fontWeight: 600 }}>
                    {fmt(pred.count)}
                  </td>
                  
                  {/* Percentage */}
                  <td style={{ ...tdStyle, textAlign: 'right', color: '#666' }}>
                    {fmtPct(pred.percentage)}%
                  </td>
                  
                  {/* Pre-prediction donut */}
                  <td style={{ ...tdStyle, textAlign: 'center' }}>
                    <div style={{ display: 'flex', justifyContent: 'center' }}>
                      <MiniDonut
                        reasons={pred.pre_reasons}
                        size={18}
                        onHover={(entries, total) => handlePreReasonHover(pred, entries, total)}
                        onLeave={handleLeave}
                      />
                    </div>
                  </td>
                  
                  {/* CPT Confidence */}
                  <td style={{ ...tdStyle, textAlign: 'center' }}>
                    <div style={{ display: 'flex', justifyContent: 'center' }}>
                      <ConfidenceSparkline
                        values={pred.cpt_confidences}
                        onHover={(vals, bins) => handleCptConfHover(pred, vals, bins)}
                        onLeave={handleLeave}
                      />
                    </div>
                  </td>
                  
                  {/* ICD Confidence */}
                  <td style={{ ...tdStyle, textAlign: 'center' }}>
                    <div style={{ display: 'flex', justifyContent: 'center' }}>
                      <ConfidenceSparkline
                        values={pred.icd_confidences}
                        onHover={(vals, bins) => handleIcdConfHover(pred, vals, bins)}
                        onLeave={handleLeave}
                      />
                    </div>
                  </td>
                  
                  {/* Post-prediction donut */}
                  <td style={{ ...tdStyle, textAlign: 'center' }}>
                    <div style={{ display: 'flex', justifyContent: 'center' }}>
                      <MiniDonut
                        reasons={pred.post_reasons}
                        size={18}
                        onHover={(entries, total) => handlePostReasonHover(pred, entries, total)}
                        onLeave={handleLeave}
                      />
                    </div>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
      
      {/* Prediction Deep Dive Modal */}
      <PredictionDeepDiveModal
        isOpen={isModalOpen}
        onClose={handleCloseModal}
        prediction={selectedPrediction}
        fblCodeset={fblCodeset}
        cases={selectedCases}
        totalCases={totalCases}
        healthSystem={healthSystem}
        serviceLine={serviceLine}
      />
    </div>
  );
}

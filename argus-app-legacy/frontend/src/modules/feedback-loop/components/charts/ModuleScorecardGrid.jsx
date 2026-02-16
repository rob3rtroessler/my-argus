/**
 * ModuleScorecardGrid
 * 
 * Responsive grid of scorecard cards for FBL modules.
 * Each card shows:
 *   - Health system + Service line
 *   - Total volume
 *   - Automated vs Manual split bar
 *   - Automated breakdown (Full/Partial/Miss)
 *   - Manual breakdown (Full/Partial/Miss)
 */
import React, { useMemo } from 'react';

// =============================================================================
// Colors (matching legacy)
// =============================================================================

const COLORS = {
  // Automated/Manual split
  automated: '#336B7F',
  manual: '#BE9E90',
  
  // Match quality - Automated (darker)
  autoFull: '#7db9a9',
  autoPartial: '#c5aa8a',
  autoMiss: '#942911',
  
  // Match quality - Manual (lighter)
  manualFull: '#95cdaa',
  manualPartial: '#e6d4b8',
  manualMiss: '#d4a574',
  
  // UI
  barBg: '#f1f3f5',
  border: 'rgba(0,0,0,0.08)',
  textPrimary: '#333',
  textSecondary: '#666',
  textMuted: '#999',
};

// =============================================================================
// Helper Functions
// =============================================================================

const fmt = (n) => (n || 0).toLocaleString();
const pct = (n, total) => total > 0 ? ((n / total) * 100).toFixed(1) : '0.0';

// =============================================================================
// Card Component
// =============================================================================

function ScorecardCard({ module, onDrillDown, onHover }) {
  const {
    health_system_code,
    service_line,
    total_count,
    automated_total_count,
    automated_full_match_count,
    automated_partial_count,
    automated_miss_count,
    manual_total_count,
    manual_full_match_count,
    manual_partial_count,
    manual_miss_count,
  } = module;
  
  // Click handler for drill-down
  const handleDrill = (category, caseStatus) => {
    if (onDrillDown) {
      onDrillDown({
        match_type: category,
        case_status: caseStatus,
        hs: health_system_code,
        sl: service_line,
      });
    }
  };
  
  return (
    <div 
      className="scorecard-card"
      style={{
        border: `1px solid ${COLORS.border}`,
        borderRadius: '10px',
        background: '#fff',
        padding: '12px 14px',
        boxShadow: '0 1px 3px rgba(0,0,0,0.04)',
      }}
    >
      {/* Header */}
      <div style={{ 
        display: 'flex', 
        justifyContent: 'space-between', 
        alignItems: 'baseline',
        marginBottom: '10px'
      }}>
        <div style={{ fontWeight: 700, fontSize: '13px', color: COLORS.textPrimary }}>
          {health_system_code}
        </div>
        <div style={{ fontSize: '11px', color: COLORS.textSecondary }}>
          {service_line}
        </div>
      </div>
      
      {/* Total Volume */}
      <div style={{ marginBottom: '12px' }}>
        <div style={{ 
          display: 'flex', 
          justifyContent: 'space-between',
          fontSize: '11px',
          marginBottom: '4px'
        }}>
          <span style={{ color: COLORS.textMuted }}>Total Volume</span>
          <span style={{ fontWeight: 600, color: COLORS.textPrimary }}>{fmt(total_count)}</span>
        </div>
      </div>
      
      {/* Automated vs Manual Split Bar */}
      <div style={{ marginBottom: '14px' }}>
        <div style={{ 
          display: 'flex', 
          justifyContent: 'space-between',
          fontSize: '10px',
          marginBottom: '3px'
        }}>
          <span style={{ color: COLORS.automated }}>
            Auto: {fmt(automated_total_count)} ({pct(automated_total_count, total_count)}%)
          </span>
          <span style={{ color: COLORS.manual }}>
            Manual: {fmt(manual_total_count)} ({pct(manual_total_count, total_count)}%)
          </span>
        </div>
        <div style={{ 
          height: '8px', 
          borderRadius: '4px', 
          background: COLORS.barBg,
          display: 'flex',
          overflow: 'hidden'
        }}>
          <div 
            style={{ 
              width: `${pct(automated_total_count, total_count)}%`,
              background: COLORS.automated,
              transition: 'width 0.3s ease'
            }} 
          />
          <div 
            style={{ 
              width: `${pct(manual_total_count, total_count)}%`,
              background: COLORS.manual,
              transition: 'width 0.3s ease'
            }} 
          />
        </div>
      </div>
      
      {/* Automated Breakdown */}
      {automated_total_count > 0 && (
        <MatchBreakdown
          label="Automated"
          total={automated_total_count}
          fullCount={automated_full_match_count}
          partialCount={automated_partial_count}
          missCount={automated_miss_count}
          colors={{
            full: COLORS.autoFull,
            partial: COLORS.autoPartial,
            miss: COLORS.autoMiss,
          }}
          caseStatus="Automated"
          hs={health_system_code}
          sl={service_line}
          onDrill={handleDrill}
          onHover={onHover}
        />
      )}
      
      {/* Manual Breakdown */}
      {manual_total_count > 0 && (
        <MatchBreakdown
          label="Manual"
          total={manual_total_count}
          fullCount={manual_full_match_count}
          partialCount={manual_partial_count}
          missCount={manual_miss_count}
          colors={{
            full: COLORS.manualFull,
            partial: COLORS.manualPartial,
            miss: COLORS.manualMiss,
          }}
          caseStatus="Manual"
          hs={health_system_code}
          sl={service_line}
          onDrill={handleDrill}
          onHover={onHover}
        />
      )}
    </div>
  );
}

// =============================================================================
// Match Breakdown Sub-component
// =============================================================================

function MatchBreakdown({ 
  label, 
  total, 
  fullCount, 
  partialCount, 
  missCount,
  colors,
  caseStatus,
  hs,
  sl,
  onDrill,
  onHover
}) {
  if (total === 0) return null;
  
  const segments = [
    { key: 'full', count: fullCount, color: colors.full, label: 'Full' },
    { key: 'partial', count: partialCount, color: colors.partial, label: 'Partial' },
    { key: 'miss', count: missCount, color: colors.miss, label: 'Miss' },
  ];
  
  const handleMouseEnter = (seg) => {
    if (seg.count > 0 && onHover) {
      onHover({ match_type: seg.key, case_status: caseStatus, hs, sl });
    }
  };
  
  const handleMouseLeave = () => {
    if (onHover) {
      onHover(null);
    }
  };
  
  return (
    <div style={{ marginBottom: '10px' }}>
      {/* Label row */}
      <div style={{ 
        display: 'flex', 
        justifyContent: 'space-between',
        alignItems: 'center',
        marginBottom: '4px'
      }}>
        <span style={{ fontWeight: 600, fontSize: '11px', color: COLORS.textPrimary }}>
          {label}
        </span>
        <span style={{ fontSize: '10px', color: COLORS.textSecondary }}>
          {fmt(total)}
        </span>
      </div>
      
      {/* Stacked bar */}
      <div 
        style={{ 
          height: '10px', 
          borderRadius: '5px', 
          background: COLORS.barBg,
          display: 'flex',
          overflow: 'hidden',
          marginBottom: '4px',
          cursor: 'pointer',
        }}
      >
        {segments.map(seg => (
          <div
            key={seg.key}
            data-role="drill"
            data-cat={seg.key}
            data-case-status={caseStatus}
            style={{
              width: `${pct(seg.count, total)}%`,
              background: seg.color,
              transition: 'width 0.3s ease, filter 0.15s ease',
              cursor: seg.count > 0 ? 'pointer' : 'default',
            }}
            onClick={() => seg.count > 0 && onDrill?.(seg.key, caseStatus)}
            onMouseEnter={(e) => {
              if (seg.count > 0) {
                e.target.style.filter = 'brightness(1.1)';
                handleMouseEnter(seg);
              }
            }}
            onMouseLeave={(e) => {
              e.target.style.filter = 'none';
              handleMouseLeave();
            }}
            title={`${seg.label}: ${fmt(seg.count)} (${pct(seg.count, total)}%)`}
          />
        ))}
      </div>
      
      {/* Legend */}
      <div style={{ 
        display: 'flex', 
        gap: '10px', 
        fontSize: '10px', 
        color: COLORS.textSecondary 
      }}>
        {segments.map(seg => (
          <span 
            key={seg.key}
            style={{ 
              display: 'flex', 
              alignItems: 'center', 
              gap: '4px',
              cursor: seg.count > 0 ? 'pointer' : 'default',
            }}
            onClick={() => seg.count > 0 && onDrill?.(seg.key, caseStatus)}
            onMouseEnter={() => handleMouseEnter(seg)}
            onMouseLeave={handleMouseLeave}
          >
            <span style={{ 
              display: 'inline-block',
              width: '8px',
              height: '5px',
              borderRadius: '2px',
              background: seg.color,
            }} />
            {seg.label} {fmt(seg.count)}
          </span>
        ))}
      </div>
    </div>
  );
}

// =============================================================================
// Main Grid Component
// =============================================================================

export default function ModuleScorecardGrid({ data, onDrillDown, onHover }) {
  // Process raw data into aggregated modules
  const modules = useMemo(() => {
    if (!data || data.length === 0) return [];
    
    const byModule = new Map();
    const safeN = v => (typeof v === 'number' ? v : Number(v) || 0);
    const isAuto = s => String(s || '').toLowerCase() === 'automated';
    
    data.forEach(row => {
      const hs = row.health_system_code || '';
      const sl = row.service_line || '';
      if (!hs || !sl) return;
      
      const key = `${hs}__${sl}`;
      
      if (!byModule.has(key)) {
        byModule.set(key, {
          module: key,
          health_system_code: hs,
          service_line: sl,
          total_count: 0,
          
          automated_total_count: 0,
          automated_full_match_count: 0,
          automated_partial_count: 0,
          automated_miss_count: 0,
          
          manual_total_count: 0,
          manual_full_match_count: 0,
          manual_partial_count: 0,
          manual_miss_count: 0,
        });
      }
      
      const m = byModule.get(key);
      const total = safeN(row.total_count);
      const fullMatch = safeN(row.full_match_count);
      const partial = (
        safeN(row.partial_match_cpt_true_primary_icd_true_order_wrong_count) +
        safeN(row.partial_match_cpt_true_primary_icd_false_count) +
        safeN(row.partial_match_cpt_false_primary_icd_true_count)
      );
      const miss = safeN(row.total_miss_count);
      
      m.total_count += total;
      
      if (isAuto(row.case_status)) {
        m.automated_total_count += total;
        m.automated_full_match_count += fullMatch;
        m.automated_partial_count += partial;
        m.automated_miss_count += miss;
      } else {
        m.manual_total_count += total;
        m.manual_full_match_count += fullMatch;
        m.manual_partial_count += partial;
        m.manual_miss_count += miss;
      }
    });
    
    // Sort by HS then SL
    return Array.from(byModule.values()).sort((a, b) => 
      a.health_system_code.localeCompare(b.health_system_code) ||
      a.service_line.localeCompare(b.service_line)
    );
  }, [data]);
  
  if (modules.length === 0) {
    return (
      <div style={{ 
        display: 'flex', 
        alignItems: 'center', 
        justifyContent: 'center',
        height: '100%',
        color: COLORS.textMuted,
        fontSize: '13px'
      }}>
        <div className="text-center">
          <i className="bi bi-inbox" style={{ fontSize: '24px', display: 'block', marginBottom: '8px' }} />
          No scorecard data available
        </div>
      </div>
    );
  }
  
  return (
    <div 
      className="module-scorecard-grid"
      style={{
        display: 'grid',
        gridTemplateColumns: 'repeat(auto-fill, minmax(240px, 1fr))',
        gap: '12px',
        padding: '8px',
        alignContent: 'start',
      }}
    >
      {modules.map(module => (
        <ScorecardCard 
          key={module.module}
          module={module}
          onDrillDown={onDrillDown}
          onHover={onHover}
        />
      ))}
    </div>
  );
}


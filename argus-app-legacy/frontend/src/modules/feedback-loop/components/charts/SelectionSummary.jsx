/**
 * SelectionSummary Component
 * 
 * Bottom panel showing aggregated statistics for selected batches.
 * Displays full fingerprints and detailed breakdown.
 * 
 * @module feedback-loop/components/charts/SelectionSummary
 */

import React, { useMemo } from 'react';
import { COLORS, formatCount, formatPct, FINGERPRINT_BARS } from '../../constants/ingestionConfig';
import { FullFingerprint } from './MiniFingerprint';

/**
 * Selection summary panel with detailed breakdown
 * 
 * @param {Object} props
 * @param {Object} props.totals - Aggregated totals from useBatchSelection
 * @param {number} props.moduleCount - Number of modules with selections
 * @param {number} props.batchCount - Total selected batches
 * @param {Function} props.onExplore - Callback when "Explore" is clicked
 * @param {Function} props.onCategoryClick - Callback when fingerprint bar is clicked
 */
export default function SelectionSummary({
  totals,
  moduleCount = 0,
  batchCount = 0,
  onExplore,
  onCategoryClick,
}) {
  // Calculate derived values
  const autoRevisionPct = totals.auto_total > 0 
    ? (totals.auto_revisions / totals.auto_total) * 100 
    : 0;
  
  const manualOpportunityPct = totals.manual_total > 0 
    ? (totals.manual_full / totals.manual_total) * 100 
    : 0;
  
  // No selection state
  if (totals.total === 0) {
    return (
      <div className="selection-summary selection-summary--empty">
        <div className="selection-summary__message">
          <i className="bi bi-info-circle" style={{ marginRight: 8 }} />
          Select batches above to see aggregated statistics
        </div>
      </div>
    );
  }
  
  return (
    <div className="selection-summary">
      {/* Header */}
      <div className="selection-summary__header">
        <div className="selection-summary__title">
          <span className="selection-summary__count">{moduleCount}</span> modules, 
          <span className="selection-summary__count">{batchCount}</span> batches → 
          <span className="selection-summary__total">{formatCount(totals.total)}</span> cases
        </div>
        {onExplore && (
          <button 
            className="btn btn-sm btn-outline-primary"
            onClick={onExplore}
            style={{ fontSize: 11, padding: '2px 10px' }}
          >
            Explore in Codeset Explorer →
          </button>
        )}
      </div>
      
      {/* Stats Cards */}
      <div className="selection-summary__cards">
        {/* Automated Card */}
        <div className="selection-summary__card selection-summary__card--auto">
          <div className="selection-summary__card-header">
            <span className="selection-summary__card-title">AUTOMATED</span>
            <span className="selection-summary__card-value">{formatCount(totals.auto_total)}</span>
          </div>
          
          <div className="selection-summary__stats">
            <div className="selection-summary__stat">
              <span className="selection-summary__stat-label">Perfect</span>
              <span className="selection-summary__stat-value">{formatCount(totals.auto_full)}</span>
            </div>
            <div className="selection-summary__stat selection-summary__stat--highlight-revision">
              <span className="selection-summary__stat-label">Revisions</span>
              <span className="selection-summary__stat-value">
                {formatCount(totals.auto_revisions)}
                <span className="selection-summary__stat-pct">({formatPct(autoRevisionPct, 1)})</span>
              </span>
            </div>
          </div>
          
          <div className="selection-summary__fingerprint">
            <FullFingerprint
              data={totals}
              type="auto"
              width={200}
              height={32}
              showLabels={true}
              onBarClick={(bar) => onCategoryClick?.(bar.key, 'Automated')}
            />
          </div>
          
          <div className="selection-summary__legend">
            <span className="selection-summary__legend-item">
              <span className="selection-summary__legend-swatch" style={{ background: '#bdbdbd' }} />
              Perfect (no revision)
            </span>
            <span className="selection-summary__legend-item">
              <span className="selection-summary__legend-swatch" style={{ background: COLORS.revision }} />
              Needs revision
            </span>
          </div>
        </div>
        
        {/* Manual Card */}
        <div className="selection-summary__card selection-summary__card--manual">
          <div className="selection-summary__card-header">
            <span className="selection-summary__card-title">MANUAL</span>
            <span className="selection-summary__card-value">{formatCount(totals.manual_total)}</span>
          </div>
          
          <div className="selection-summary__stats">
            <div className="selection-summary__stat selection-summary__stat--highlight-opportunity">
              <span className="selection-summary__stat-label">Opportunities</span>
              <span className="selection-summary__stat-value">
                {formatCount(totals.manual_full)}
                <span className="selection-summary__stat-pct">({formatPct(manualOpportunityPct, 1)})</span>
              </span>
            </div>
            <div className="selection-summary__stat">
              <span className="selection-summary__stat-label">Other</span>
              <span className="selection-summary__stat-value">
                {formatCount(totals.manual_total - totals.manual_full)}
              </span>
            </div>
          </div>
          
          <div className="selection-summary__fingerprint">
            <FullFingerprint
              data={totals}
              type="manual"
              width={200}
              height={32}
              showLabels={true}
              onBarClick={(bar) => onCategoryClick?.(bar.key, 'Manual')}
            />
          </div>
          
          <div className="selection-summary__legend">
            <span className="selection-summary__legend-item">
              <span className="selection-summary__legend-swatch" style={{ background: COLORS.purple }} />
              Opportunity (could automate)
            </span>
            <span className="selection-summary__legend-item">
              <span className="selection-summary__legend-swatch" style={{ background: '#bdbdbd' }} />
              Other
            </span>
          </div>
        </div>
      </div>
      
      <style>{`
        .selection-summary {
          padding: 12px 16px;
          background: linear-gradient(to bottom, #faf8ff, #fff);
          border-top: 1px solid rgba(126, 87, 194, 0.15);
        }
        
        .selection-summary--empty {
          padding: 16px;
          text-align: center;
        }
        
        .selection-summary__message {
          color: #888;
          font-size: 12px;
        }
        
        .selection-summary__header {
          display: flex;
          justify-content: space-between;
          align-items: center;
          margin-bottom: 12px;
        }
        
        .selection-summary__title {
          font-size: 12px;
          color: #666;
        }
        
        .selection-summary__count {
          font-weight: 600;
          color: #7e57c2;
          margin: 0 2px;
        }
        
        .selection-summary__total {
          font-weight: 700;
          color: #333;
          font-size: 14px;
          margin-left: 4px;
        }
        
        .selection-summary__cards {
          display: flex;
          gap: 16px;
        }
        
        .selection-summary__card {
          flex: 1;
          background: #fff;
          border: 1px solid #e8e8e8;
          border-radius: 8px;
          padding: 12px;
        }
        
        .selection-summary__card--auto {
          border-left: 3px solid ${COLORS.auto};
        }
        
        .selection-summary__card--manual {
          border-left: 3px solid ${COLORS.manual};
        }
        
        .selection-summary__card-header {
          display: flex;
          justify-content: space-between;
          align-items: baseline;
          margin-bottom: 8px;
        }
        
        .selection-summary__card-title {
          font-size: 10px;
          font-weight: 600;
          color: #888;
          letter-spacing: 0.5px;
        }
        
        .selection-summary__card-value {
          font-size: 18px;
          font-weight: 700;
          color: #333;
        }
        
        .selection-summary__stats {
          display: flex;
          gap: 16px;
          margin-bottom: 10px;
        }
        
        .selection-summary__stat {
          flex: 1;
        }
        
        .selection-summary__stat-label {
          display: block;
          font-size: 9px;
          color: #888;
          text-transform: uppercase;
          margin-bottom: 2px;
        }
        
        .selection-summary__stat-value {
          font-size: 13px;
          font-weight: 600;
          color: #333;
        }
        
        .selection-summary__stat-pct {
          font-size: 10px;
          font-weight: 400;
          color: #888;
          margin-left: 4px;
        }
        
        .selection-summary__stat--highlight-revision .selection-summary__stat-value {
          color: ${COLORS.revision};
        }
        
        .selection-summary__stat--highlight-opportunity .selection-summary__stat-value {
          color: ${COLORS.purple};
        }
        
        .selection-summary__fingerprint {
          margin: 8px 0;
        }
        
        .selection-summary__legend {
          display: flex;
          gap: 12px;
          font-size: 9px;
          color: #888;
        }
        
        .selection-summary__legend-item {
          display: flex;
          align-items: center;
          gap: 4px;
        }
        
        .selection-summary__legend-swatch {
          width: 10px;
          height: 10px;
          border-radius: 2px;
        }
      `}</style>
    </div>
  );
}


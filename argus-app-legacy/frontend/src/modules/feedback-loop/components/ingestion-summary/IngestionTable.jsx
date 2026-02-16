/**
 * IngestionTable - Pure React table for ingestion data
 * 
 * Uses CSS Grid for precise column alignment.
 * Embeds MiniTimeline for the chain visualization.
 */
import React, { useMemo, useCallback } from 'react';
import MiniTimeline from './MiniTimeline';
import ModuleCell from './ModuleCell';
import VolumeCell from './VolumeCell';
import BreakdownCell from './BreakdownCell';

const formatNumber = (n) => n?.toLocaleString() ?? '—';

export default function IngestionTable({
  data,
  selectedBatches,
  onBatchToggle,
  onCellClick,
  onHover,
}) {
  // Calculate global date extent for consistent timeline scaling
  const { dateExtent, maxCount } = useMemo(() => {
    const allDates = data.flatMap(m => m.batches.map(b => b.batchDate));
    const allCounts = data.flatMap(m => m.batches.map(b => b.total_count));
    
    return {
      dateExtent: allDates.length > 0 
        ? [Math.min(...allDates), Math.max(...allDates)]
        : [new Date(), new Date()],
      maxCount: Math.max(...allCounts, 1),
    };
  }, [data]);
  
  // Calculate aggregated totals for each module based on selection
  const getModuleTotals = useCallback((module) => {
    const selected = selectedBatches[module.module] || new Set();
    const batches = selected.size > 0 
      ? module.batches.filter(b => selected.has(b.date))
      : module.batches;
    
    return batches.reduce((acc, b) => ({
      total: acc.total + b.total_count,
      auto_total: acc.auto_total + b.auto_total,
      auto_full: acc.auto_full + b.auto_full,
      auto_partial: acc.auto_partial + b.auto_partial,
      auto_miss: acc.auto_miss + b.auto_miss,
      manual_total: acc.manual_total + b.manual_total,
      manual_full: acc.manual_full + b.manual_full,
      manual_partial: acc.manual_partial + b.manual_partial,
      manual_miss: acc.manual_miss + b.manual_miss,
    }), {
      total: 0,
      auto_total: 0, auto_full: 0, auto_partial: 0, auto_miss: 0,
      manual_total: 0, manual_full: 0, manual_partial: 0, manual_miss: 0,
    });
  }, [selectedBatches]);
  
  // Cell click handler factory
  const makeCellClickHandler = useCallback((module, caseStatus, matchType, sortBy) => () => {
    onCellClick?.({
      hs: module.hs,
      sl: module.sl,
      case_status: caseStatus,
      match_type: matchType,
      sort_by: sortBy,
    });
  }, [onCellClick]);
  
  return (
    <div className="ingestion-table-container">
      {/* Table Header */}
      <div className="ingestion-table-header">
        <div className="header-cell timeline-col">
          <span className="header-icon">◷</span>
          Timeline
        </div>
        <div className="header-cell module-col">Module</div>
        <div className="header-cell volume-col">Volume</div>
        <div className="header-cell pct-col">Auto%</div>
        
        {/* Automated Section */}
        <div className="header-section auto-section">
          <div className="section-title">
            <span className="section-dot auto-dot"></span>
            Automated
          </div>
          <div className="section-cols">
            <span>Tot</span>
            <span>Full</span>
            <span>Part</span>
            <span className="miss-label">Miss</span>
          </div>
        </div>
        
        {/* Manual Section */}
        <div className="header-section manual-section">
          <div className="section-title">
            <span className="section-dot manual-dot"></span>
            Manual
          </div>
          <div className="section-cols">
            <span>Tot</span>
            <span className="opportunity-label">Full</span>
            <span>Part</span>
            <span>Miss</span>
          </div>
        </div>
      </div>
      
      {/* Table Body */}
      <div className="ingestion-table-body">
        {data.map(module => {
          const totals = getModuleTotals(module);
          const autoPct = totals.total > 0 
            ? Math.round((totals.auto_total / totals.total) * 100)
            : 0;
          
          return (
            <div key={module.module} className="table-row">
              {/* Timeline */}
              <div className="cell timeline-col">
                <MiniTimeline
                  batches={module.batches}
                  selectedDates={selectedBatches[module.module] || new Set()}
                  dateExtent={dateExtent}
                  maxCount={maxCount}
                  onToggle={(date) => onBatchToggle(module.module, date)}
                  onHover={(batch) => onHover?.(
                    `${module.hs} · ${module.sl} · ${batch.batchDate.toLocaleDateString()} · ${formatNumber(batch.total_count)} cases`
                  )}
                  onLeave={() => onHover?.(null)}
                />
              </div>
              
              {/* Module */}
              <div className="cell module-col">
                <ModuleCell hs={module.hs} sl={module.sl} />
              </div>
              
              {/* Volume */}
              <div className="cell volume-col">
                <VolumeCell total={totals.total} />
              </div>
              
              {/* Auto % */}
              <div className="cell pct-col">
                <span className="pct-value">{autoPct}%</span>
              </div>
              
              {/* Automated Breakdown */}
              <div className="cell breakdown-col auto-bg">
                <BreakdownCell 
                  value={totals.auto_total}
                  onClick={makeCellClickHandler(module, 'Automated', null, 'auto_total')}
                />
              </div>
              <div className="cell breakdown-col auto-bg">
                <BreakdownCell 
                  value={totals.auto_full}
                  onClick={makeCellClickHandler(module, 'Automated', 'full', 'auto_full')}
                />
              </div>
              <div className="cell breakdown-col auto-bg">
                <BreakdownCell 
                  value={totals.auto_partial}
                  onClick={makeCellClickHandler(module, 'Automated', 'partial', 'auto_partial')}
                />
              </div>
              <div className="cell breakdown-col auto-bg revision">
                <BreakdownCell 
                  value={totals.auto_miss}
                  variant="revision"
                  onClick={makeCellClickHandler(module, 'Automated', 'miss', 'auto_miss')}
                />
              </div>
              
              {/* Manual Breakdown */}
              <div className="cell breakdown-col manual-bg">
                <BreakdownCell 
                  value={totals.manual_total}
                  onClick={makeCellClickHandler(module, 'Manual', null, 'manual_total')}
                />
              </div>
              <div className="cell breakdown-col manual-bg opportunity">
                <BreakdownCell 
                  value={totals.manual_full}
                  variant="opportunity"
                  onClick={makeCellClickHandler(module, 'Manual', 'full', 'manual_full')}
                />
              </div>
              <div className="cell breakdown-col manual-bg">
                <BreakdownCell 
                  value={totals.manual_partial}
                  onClick={makeCellClickHandler(module, 'Manual', 'partial', 'manual_partial')}
                />
              </div>
              <div className="cell breakdown-col manual-bg">
                <BreakdownCell 
                  value={totals.manual_miss}
                  onClick={makeCellClickHandler(module, 'Manual', 'miss', 'manual_miss')}
                />
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
}


import React from 'react';
import * as d3 from 'd3';

const KPIGrid = ({ data = [], scoreField = 'total_new_score' }) => {
  if (!data.length) return null;

  // Calculate Metrics on the fly (client-side aggregation)
  // Note: For large datasets (50k+), use useMemo or a worker
  const scores = data.map(d => d[scoreField] || 0);
  
  const metrics = {
    count: data.length,
    mean: d3.mean(scores) || 0,
    stdDev: d3.deviation(scores) || 0,
    acceptable: data.filter(d => d.new_acceptability).length,
  };
  
  metrics.acceptRate = (metrics.acceptable / metrics.count) * 100;

  const KPI = ({ label, value, subValue, prominent }) => (
    <div 
      className={`d-flex flex-column justify-content-center align-items-center p-2 border rounded ${prominent ? 'bg-white shadow-sm' : 'bg-light'}`}
      style={{ minWidth: prominent ? '140px' : '80px' }}
    >
      <div className="small text-uppercase text-muted fw-bold mb-1" style={{fontSize: '0.65rem'}}>{label}</div>
      <div className={`fw-bold ${prominent ? 'fs-4 text-primary' : 'fs-6'}`}>{value}</div>
      {subValue && <div className="small text-muted" style={{fontSize: '0.7rem'}}>{subValue}</div>}
    </div>
  );

  return (
    <div className="d-flex gap-2 p-3 border-bottom overflow-x-auto">
      <KPI 
        label="Acceptability" 
        value={`${metrics.acceptRate.toFixed(1)}%`} 
        subValue={`${metrics.acceptable} / ${metrics.count}`}
        prominent 
      />
      <KPI label="Mean" value={metrics.mean.toFixed(2)} />
      <KPI label="Std Dev" value={metrics.stdDev.toFixed(2)} />
      <KPI label="Cases" value={metrics.count.toLocaleString()} />
    </div>
  );
};

export default KPIGrid;


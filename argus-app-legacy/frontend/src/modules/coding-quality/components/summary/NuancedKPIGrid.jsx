import React, { useMemo } from 'react';

const NuancedKPIGrid = ({ data, category }) => {
  
  const metrics = useMemo(() => {
      if (!data || data.length === 0) return null;

      // If no category selected (Overview/Total), calculate for total_new_score
      const catKey = category ? category.toLowerCase() : null; // cpt, icd, modifier, or null for total
      const scoreField = catKey ? `${catKey}_new_score` : 'total_new_score';

      // Calculate Acceptability per case: is this case's score >= 9.8?
      let acceptableCases = 0;
      data.forEach(c => {
          const score = c[scoreField] || 0;
          if (score >= 9.8) acceptableCases++;
      });
      const acceptability = data.length > 0 
          ? ((acceptableCases / data.length) * 100).toFixed(1) 
          : 0;

      // If no category selected (Overview), return just acceptability
      if (!category) {
          return { 
              precision: '-', recall: '-', f1: '-', 
              tp: '-', fp: '-', fn: '-',
              acceptability 
          };
      }

      // Calculate Average Scores (Unweighted) for the selected category
      let totalF1 = 0;
      let totalPrec = 0;
      let totalRec = 0;
      let totalTP = 0;
      let totalFP = 0;
      let totalFN = 0;

      data.forEach(c => {
          // Access the pre-calculated granular metrics from dataProcessor
          // Structure: c.metrics.detail[catKey] = { f1, precision, recall, tp, fp, fn }
          const detail = c.metrics?.detail?.[catKey] || {};
          
          totalF1 += (detail.f1 || 0);
          totalPrec += (detail.precision || 0);
          totalRec += (detail.recall || 0);
          
          // Sum counts
          totalTP += (detail.tp || 0);
          totalFP += (detail.fp || 0);
          totalFN += (detail.fn || 0);
      });

      const count = data.length;

      return {
          precision: (totalPrec / count).toFixed(3),
          recall: (totalRec / count).toFixed(3),
          f1: (totalF1 / count).toFixed(3),
          tp: totalTP,
          fp: totalFP,
          fn: totalFN,
          acceptability
      };
  }, [data, category]);

  if (!metrics) return null;

  return (
    <div className="animate-fade-in">
        <div className="card border shadow-sm rounded bg-white overflow-hidden">
            <div className="card-body p-3">
                {/* Main Metrics Row */}
                <div className="d-flex justify-content-around text-center" style={{ opacity: category ? 1 : 0.5 }}>
                    <div>
                        <div className="h4 mb-0 fw-normal text-dark" style={{ letterSpacing: '-0.5px' }}>{metrics.f1}</div>
                        <small className="text-muted text-uppercase" style={{ fontSize: '0.6rem', letterSpacing: '0.5px' }}>F1 Score</small>
                    </div>
                    <div className="border-end"></div>
                    <div>
                        <div className="h4 mb-0 fw-normal text-dark" style={{ letterSpacing: '-0.5px' }}>{metrics.precision}</div>
                        <small className="text-muted text-uppercase" style={{ fontSize: '0.6rem', letterSpacing: '0.5px' }}>Precision</small>
                    </div>
                    <div className="border-end"></div>
                    <div>
                        <div className="h4 mb-0 fw-normal text-dark" style={{ letterSpacing: '-0.5px' }}>{metrics.recall}</div>
                        <small className="text-muted text-uppercase" style={{ fontSize: '0.6rem', letterSpacing: '0.5px' }}>Recall</small>
                    </div>
                    <div className="border-end"></div>
                    <div>
                        <div className="h4 mb-0 fw-normal" style={{ letterSpacing: '-0.5px', color: '#198754' }}>{metrics.acceptability}%</div>
                        <small className="text-muted text-uppercase" style={{ fontSize: '0.6rem', letterSpacing: '0.5px' }}>Acceptable</small>
                    </div>
                </div>
                
                {/* Detailed Metrics Row or Placeholder Message */}
                {category ? (
                     <div className="mt-3 pt-2 border-top d-flex justify-content-around small text-muted">
                        <span>TP: <strong className="text-dark fw-medium">{metrics.tp}</strong></span>
                        <span>FP: <strong className="text-dark fw-medium">{metrics.fp}</strong></span>
                        <span>FN: <strong className="text-dark fw-medium">{metrics.fn}</strong></span>
                    </div>
                ) : (
                    <div className="mt-3 pt-2 border-top text-center small text-muted fst-italic" style={{ fontSize: '0.75rem' }}>
                        Select CPT, ICD, or MOD for detailed metrics
                    </div>
                )}
               
            </div>
        </div>
    </div>
  );
};

export default NuancedKPIGrid;

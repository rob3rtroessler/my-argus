import React from 'react';

const QualityFingerprint = ({ caseData }) => {
    if (!caseData || !caseData.metrics || !caseData.metrics.detail) return null;

    const types = ['cpt', 'icd', 'modifier'];
    
    // Colors matching Slicer TP/FN/FP scheme
    const COLORS = {
        TP: '#28a745', // Green - Correct codes (Ideal)
        FN: '#ffc107', // Yellow - Missing codes (Added)
        FP: '#dc3545'  // Red - Incorrect codes (Removed/Wrong)
    };

    // Configuration
    const BAR_WIDTH = 3; 
    const BAR_GAP = 1;
    const CONTAINER_HEIGHT = 18; // "Way smaller"
    const MIN_SECTION_WIDTH = 6; // Minimum width to show the section exists even if empty

    // Compute layout per section
    const sections = types.map(type => {
        const metrics = caseData.metrics.detail[type];
        const tp = metrics.tp || 0;
        const fn = metrics.fn || 0;
        const fp = metrics.fp || 0;

        const bars = [];
        let currentX = 0;

        // 1. Render Ideal Codes (TP + FN)
        for (let i = 0; i < tp; i++) {
            bars.push({ type: 'TP', x: currentX, color: COLORS.TP });
            currentX += BAR_WIDTH + BAR_GAP;
        }
        for (let i = 0; i < fn; i++) {
            bars.push({ type: 'FN', x: currentX, color: COLORS.FN });
            currentX += BAR_WIDTH + BAR_GAP;
        }

        // 2. Render Extra Codes (FP)
        for (let i = 0; i < fp; i++) {
            bars.push({ type: 'FP', x: currentX, color: COLORS.FP });
            currentX += BAR_WIDTH + BAR_GAP;
        }

        // Determine total width needed for this section
        // If no bars, use min width for placeholder
        const calculatedWidth = Math.max(currentX, MIN_SECTION_WIDTH);

        return { type, bars, width: calculatedWidth, isEmpty: bars.length === 0 };
    });

    return (
        <div className="d-flex align-items-center" style={{ height: `${CONTAINER_HEIGHT}px` }}>
            {sections.map((section, index) => (
                <React.Fragment key={section.type}>
                    <div 
                        className="d-flex align-items-center justify-content-center"
                        style={{ 
                            width: `${section.width}px`, 
                            height: '100%', 
                            backgroundColor: '#fff', // Cleaner look
                            transition: 'width 0.2s ease', // Smooth resize if data updates
                            position: 'relative' // For tooltip positioning context if needed later
                        }}
                        title={`${section.type.toUpperCase()}: ${section.bars.length} codes`}
                    >
                        <svg width={section.width} height="100%" overflow="hidden">
                            {section.bars.map((bar, i) => (
                                <rect
                                    key={i}
                                    x={bar.x}
                                    y={2} // minimal top padding
                                    width={BAR_WIDTH}
                                    height={CONTAINER_HEIGHT - 4} // minimal bottom padding
                                    fill={bar.color}
                                    rx={0.5} 
                                />
                            ))}
                            {/* Empty State: Small dot or line to indicate section presence */}
                            {section.isEmpty && (
                                <circle cx={section.width / 2} cy={CONTAINER_HEIGHT / 2} r={1} fill="#dee2e6" />
                            )}
                        </svg>
                    </div>
                    
                    {/* Visible Gap/Separator between sections */}
                    {index < sections.length - 1 && (
                        <div 
                            style={{ 
                                width: '1px', 
                                height: '60%', 
                                backgroundColor: '#ced4da', // Bootstrap gray-400
                                margin: '0 6px', // Explicit gap
                                opacity: 0.6 
                            }} 
                        />
                    )}
                </React.Fragment>
            ))}
        </div>
    );
};

export default QualityFingerprint;

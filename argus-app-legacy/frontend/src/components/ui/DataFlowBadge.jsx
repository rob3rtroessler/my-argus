import React, { useState, useRef } from 'react';
import { Overlay, Popover } from 'react-bootstrap';
import clsx from 'clsx';

/**
 * DataFlowBadge (Legacy Replica)
 * 
 * Structure:
 * [ ICON | IN: count [x] | OUT: count [x] ]
 * 
 * Props:
 * - inputCount: number (or null/undefined)
 * - outputCount: number (or null/undefined)
 * - onClearIn: callback
 * - onClearOut: callback
 * - upstreamName: string (Source Tile Name)
 * - downstreamName: string (Target Tile Name)
 * - tileName: string (Current Tile Name)
 * - inputLabel: string (custom label for input, default "cases")
 * - outputLabel: string (custom label for output, default "cases")
 * - inputDetail: string (custom detail text for popover)
 * - outputDetail: string (custom detail text for popover)
 */
const DataFlowBadge = ({ 
  inputCount, 
  outputCount, 
  onClearIn,
  onClearOut,
  upstreamName,
  downstreamName,
  tileName,
  isLoading,
  inputLabel = 'cases',
  outputLabel = 'cases',
  inputDetail,
  outputDetail,
}) => {
  const [showPanel, setShowPanel] = useState(false);
  const target = useRef(null);

  if (isLoading) {
    return (
      <div className="data-flow-badge loading">
        <div className="spinner-border spinner-border-sm text-secondary" role="status">
          <span className="visually-hidden">Loading...</span>
        </div>
      </div>
    );
  }

  // Logic: Is flow active?
  // In legacy, if count > 0, it's often considered active, 
  // but specifically if inputCount < total it might be filtering?
  // Actually, legacy logic: "inbound = count > 0 ? {count...} : null"
  // So if inputCount is passed, it is active.
  const inboundActive = inputCount !== null && inputCount !== undefined;
  const outboundActive = outputCount !== null && outputCount !== undefined;

  // If no connections, don't render (per legacy logic line 120)
  if (!upstreamName && !downstreamName) return null;

  return (
    <>
      <div className="data-flow-badge" ref={target}>
        <div 
          className="badge-btn" 
          onClick={() => setShowPanel(!showPanel)}
          role="button"
          tabIndex={0}
          onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') setShowPanel(!showPanel); }}
        >
          {/* Icon Section */}
          <span className="badge-icon-section">
            <i className="bi bi-link-45deg"></i>
          </span>

          {/* Text Section */}
          <span className="badge-text-section">
            
            {/* IN Section */}
            {upstreamName && (
              <span className={clsx("flow-section in-section", { active: inboundActive, idle: !inboundActive })}>
                <span className="label">IN:</span> 
                <span className="count">{inboundActive ? inputCount?.toLocaleString() : '-'}</span>
                {inboundActive && onClearIn && (
                  <button 
                    className="flow-clear-btn" 
                    onClick={(e) => { e.stopPropagation(); onClearIn(); }}
                    type="button"
                  >
                    <i className="bi bi-x"></i>
                  </button>
                )}
              </span>
            )}

            {/* OUT Section */}
            {downstreamName && (
              <span className={clsx("flow-section out-section", { active: outboundActive, idle: !outboundActive })}>
                <span className="label">OUT:</span> 
                <span className="count">{outboundActive ? outputCount?.toLocaleString() : '-'}</span>
                {outboundActive && onClearOut && (
                  <button 
                    className="flow-clear-btn" 
                    onClick={(e) => { e.stopPropagation(); onClearOut(); }}
                    type="button"
                  >
                    <i className="bi bi-x"></i>
                  </button>
                )}
              </span>
            )}
          </span>
        </div>
      </div>

      {/* Dropdown Panel */}
      <Overlay target={target.current} show={showPanel} placement="bottom" rootClose onHide={() => setShowPanel(false)}>
        <Popover id="data-flow-popover" className="data-flow-panel">
          <Popover.Header as="div" className="panel-header">
            <strong>Data Flow: {tileName}</strong>
          </Popover.Header>
          <Popover.Body className="panel-body p-0">
            
            {/* Upstream Item */}
            {upstreamName && (
              <div className="connection-item p-2 border-bottom">
                <div className="connection-label small text-muted mb-1">
                  <i className="bi bi-arrow-down-circle text-primary me-1"></i> Inbound Connection
                </div>
                <div className="connection-source small mb-2">From: <strong>{upstreamName}</strong></div>
                
                {inboundActive ? (
                  <div className="connection-status active">
                    <span className="badge bg-primary">{inputCount?.toLocaleString()} {inputLabel}</span>
                    {inputDetail && <div className="small text-muted mt-1">{inputDetail}</div>}
                  </div>
                ) : (
                  <div className="connection-status idle text-muted small">No active filter</div>
                )}
              </div>
            )}

            {/* Downstream Item */}
            {downstreamName && (
              <div className="connection-item p-2">
                <div className="connection-label small text-muted mb-1">
                  <i className="bi bi-arrow-up-circle text-success me-1"></i> Outbound Connection
                </div>
                <div className="connection-source small mb-2">To: <strong>{downstreamName}</strong></div>
                
                {outboundActive ? (
                  <div className="connection-status active">
                    <span className="badge bg-success">{outputCount?.toLocaleString()} {outputLabel}</span>
                    {outputDetail && <div className="small text-muted mt-1">{outputDetail}</div>}
                  </div>
                ) : (
                  <div className="connection-status idle text-muted small">No selection</div>
                )}
              </div>
            )}

          </Popover.Body>
        </Popover>
      </Overlay>
    </>
  );
};

export default DataFlowBadge;

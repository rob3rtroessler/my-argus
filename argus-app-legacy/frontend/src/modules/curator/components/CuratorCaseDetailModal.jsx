/**
 * CuratorCaseDetailModal - Case detail modal for Curator module
 * 
 * Layout matches ValidationCaseModal:
 * - Left panel (60%): Clinical notes
 * - Right panel (40%): Case metadata + codes
 */
import React, { useMemo } from 'react';
import { Modal, Badge } from 'react-bootstrap';

// ═══════════════════════════════════════════════════════════════════════════
// CODE BADGE COMPONENT
// ═══════════════════════════════════════════════════════════════════════════

const CodeBadge = ({ code, variant = 'default' }) => {
  const colors = {
    default: { bg: '#f3f4f6', border: '#d1d5db', text: '#374151' },
    fbl: { bg: '#dbeafe', border: '#93c5fd', text: '#1e40af' },
    cmx: { bg: '#fce7f3', border: '#f9a8d4', text: '#9d174d' },
  };
  const c = colors[variant] || colors.default;
  
  return (
    <span 
      className="badge fw-normal me-1 mb-1"
      style={{
        fontSize: '0.75rem',
        background: c.bg,
        border: `1px solid ${c.border}`,
        color: c.text,
      }}
    >
      {code}
    </span>
  );
};

// ═══════════════════════════════════════════════════════════════════════════
// CODES SECTION COMPONENT
// ═══════════════════════════════════════════════════════════════════════════

const CodesSection = ({ title, fblCodes, cmxCodes, icon }) => {
  const hasFbl = fblCodes && fblCodes.length > 0;
  const hasCmx = cmxCodes && cmxCodes.length > 0;
  
  if (!hasFbl && !hasCmx) return null;
  
  return (
    <div className="mb-3">
      <div className="d-flex align-items-center gap-2 mb-2">
        <i className={`bi ${icon} text-muted`} style={{ fontSize: '0.85rem' }}></i>
        <span className="fw-semibold" style={{ fontSize: '0.75rem', color: '#374151' }}>{title}</span>
      </div>
      <div className="ps-4">
        {(hasFbl || hasCmx) && (
          <div className="mb-2">
            <span className="text-muted me-2" style={{ fontSize: '0.65rem', textTransform: 'uppercase' }}>Billed:</span>
            {hasFbl ? fblCodes.map((code, i) => <CodeBadge key={i} code={code} variant="fbl" />) : <span className="text-muted" style={{ fontSize: '0.75rem' }}>—</span>}
          </div>
        )}
        {(hasFbl || hasCmx) && (
          <div>
            <span className="text-muted me-2" style={{ fontSize: '0.65rem', textTransform: 'uppercase' }}>Predicted:</span>
            {hasCmx ? cmxCodes.map((code, i) => <CodeBadge key={i} code={code} variant="cmx" />) : <span className="text-muted" style={{ fontSize: '0.75rem' }}>—</span>}
          </div>
        )}
      </div>
    </div>
  );
};

// ═══════════════════════════════════════════════════════════════════════════
// METADATA ROW COMPONENT
// ═══════════════════════════════════════════════════════════════════════════

const MetadataRow = ({ label, value, icon }) => (
  <div className="d-flex align-items-start gap-2 mb-2">
    {icon && <i className={`bi ${icon} text-muted`} style={{ fontSize: '0.75rem', width: '14px', marginTop: '2px' }}></i>}
    <div className="d-flex flex-column">
      <span className="text-muted" style={{ fontSize: '0.65rem', textTransform: 'uppercase' }}>{label}</span>
      <span style={{ fontSize: '0.8rem', color: '#1f2937' }}>{value || '—'}</span>
    </div>
  </div>
);

// ═══════════════════════════════════════════════════════════════════════════
// CLINICAL NOTE COMPONENT
// ═══════════════════════════════════════════════════════════════════════════

const ClinicalNote = ({ note }) => {
  if (!note) {
    return (
      <div className="text-center text-muted py-4">
        <i className="bi bi-file-earmark-x fs-2 d-block mb-2" style={{ opacity: 0.3 }}></i>
        <div className="small">No clinical note available</div>
      </div>
    );
  }
  
  return (
    <pre 
      style={{ 
        whiteSpace: 'pre-wrap',
        wordWrap: 'break-word',
        fontFamily: 'ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace',
        fontSize: '0.75rem',
        lineHeight: 1.6,
        color: '#334155',
        margin: 0,
      }}
    >
      {note}
    </pre>
  );
};

// ═══════════════════════════════════════════════════════════════════════════
// COLLAPSIBLE CARD COMPONENT
// ═══════════════════════════════════════════════════════════════════════════

const CollapsibleCard = ({ title, icon, children, defaultOpen = true }) => {
  const [isOpen, setIsOpen] = React.useState(defaultOpen);
  
  return (
    <div className="mb-3">
      <button
        className="btn btn-link p-0 text-decoration-none w-100 d-flex align-items-center justify-content-between"
        onClick={() => setIsOpen(!isOpen)}
        style={{ color: '#374151' }}
      >
        <span className="d-flex align-items-center gap-2">
          <i className={`bi ${icon}`} style={{ fontSize: '0.85rem', color: '#6c757d' }}></i>
          <span style={{ fontSize: '0.75rem', fontWeight: 600, textTransform: 'uppercase', letterSpacing: '0.5px' }}>
            {title}
          </span>
        </span>
        <i className={`bi bi-chevron-${isOpen ? 'up' : 'down'}`} style={{ fontSize: '0.7rem', color: '#adb5bd' }}></i>
      </button>
      {isOpen && (
        <div 
          className="mt-2 p-3"
          style={{
            background: '#fafbfc',
            border: '1px solid #e9ecef',
            borderRadius: '8px',
          }}
        >
          {children}
        </div>
      )}
    </div>
  );
};

// ═══════════════════════════════════════════════════════════════════════════
// MAIN MODAL COMPONENT
// ═══════════════════════════════════════════════════════════════════════════

const CuratorCaseDetailModal = ({ show, onHide, caseData }) => {
  // Parse clinical notes from JSON
  const clinicalNote = useMemo(() => {
    if (!caseData?.notes) return null;
    
    try {
      // notes is an array of note objects
      const notes = Array.isArray(caseData.notes) ? caseData.notes : JSON.parse(caseData.notes);
      if (notes.length > 0 && notes[0].content) {
        return notes[0].content;
      }
    } catch (e) {
      console.warn('Failed to parse notes:', e);
    }
    return null;
  }, [caseData?.notes]);
  
  if (!caseData) return null;
  
  // Extract codes (ensure arrays)
  const cptFbl = Array.isArray(caseData.procedure_list_fbl) ? caseData.procedure_list_fbl : [];
  const cptCmx = Array.isArray(caseData.procedure_list_cmx_scit) ? caseData.procedure_list_cmx_scit : [];
  const icdFbl = Array.isArray(caseData.diagnosis_list_fbl) ? caseData.diagnosis_list_fbl : [];
  const icdCmx = Array.isArray(caseData.diagnosis_list_scit) ? caseData.diagnosis_list_scit : [];
  const modFbl = Array.isArray(caseData.modifier_list_fbl) ? caseData.modifier_list_fbl : [];
  const modCmx = Array.isArray(caseData.modifier_list_cmx_scit) ? caseData.modifier_list_cmx_scit : [];
  
  const hasCodes = cptFbl.length > 0 || cptCmx.length > 0 || icdFbl.length > 0 || icdCmx.length > 0 || modFbl.length > 0 || modCmx.length > 0;
  
  return (
    <Modal 
      show={show} 
      onHide={onHide} 
      size="xl" 
      scrollable 
      dialogClassName="modal-66w" 
      contentClassName="h-100"
      style={{ '--bs-modal-border-radius': '8px' }}
    >
      {/* Header - matches ValidationCaseModal style */}
      <Modal.Header 
        closeButton 
        style={{ 
          background: 'color-mix(in srgb, #973DDA 6%, white)',
          borderBottom: '1px solid color-mix(in srgb, #973DDA 15%, #e9ecef)',
          height: '42px',
          minHeight: '42px',
          padding: '0 12px'
        }}
      >
        <Modal.Title 
          style={{ fontWeight: 600, fontSize: '0.9rem', color: '#6c757d', fontFamily: 'monospace' }}
        >
          {caseData.case_id}
        </Modal.Title>
      </Modal.Header>
      
      <Modal.Body className="p-0" style={{ backgroundColor: '#f8f9fa' }}>
        <div className="d-flex h-100">
          {/* LEFT: Clinical Note (60%) */}
          <div className="flex-grow-1 p-3 overflow-auto bg-white border-end" style={{ flexBasis: '60%' }}>
            <div className="mb-3">
              <h6 className="text-uppercase text-muted small fw-bold mb-0">
                <i className="bi bi-file-text me-2"></i>Clinical Documentation
              </h6>
            </div>
            <ClinicalNote note={clinicalNote} />
          </div>

          {/* RIGHT: Info Panel (40%) */}
          <div className="p-3 overflow-auto" style={{ flexBasis: '40%', minWidth: '380px' }}>
            
            {/* 1. Case Info Card */}
            <CollapsibleCard title="Case Information" icon="bi-info-circle">
              <div className="row">
                <div className="col-6">
                  <MetadataRow icon="bi-hospital" label="Health System" value={caseData.health_system_code} />
                  <MetadataRow icon="bi-diagram-3" label="Service Line" value={caseData.service_line} />
                  <MetadataRow icon="bi-robot" label="Automation Category" value={caseData.automation_category} />
                </div>
                <div className="col-6">
                  <MetadataRow icon="bi-calendar" label="Date of Service" value={caseData.date_of_service} />
                  <MetadataRow icon="bi-gear" label="Case Status" value={caseData.case_status} />
                  <MetadataRow icon="bi-check2-circle" label="Match Status" value={caseData.fbl_match_status} />
                </div>
              </div>
              <div className="pt-2 mt-2 border-top">
                <div className="row">
                  <div className="col-6">
                    <MetadataRow icon="bi-person" label="Patient" value={caseData.patient_name} />
                  </div>
                  <div className="col-6">
                    <MetadataRow icon="bi-person-badge" label="Coder" value={caseData.coder_name} />
                  </div>
                </div>
              </div>
              {caseData.post_prediction_process_reason && (
                <div className="pt-2 mt-2 border-top">
                  <MetadataRow 
                    icon="bi-exclamation-triangle" 
                    label="Process Reason" 
                    value={caseData.post_prediction_process_reason} 
                  />
                </div>
              )}
            </CollapsibleCard>

            {/* 2. Codes Card */}
            {hasCodes && (
              <CollapsibleCard title="Codes" icon="bi-code-slash">
                <CodesSection 
                  title="CPT Procedures" 
                  icon="bi-clipboard2-pulse"
                  fblCodes={cptFbl} 
                  cmxCodes={cptCmx} 
                />
                <CodesSection 
                  title="ICD Diagnoses" 
                  icon="bi-heart-pulse"
                  fblCodes={icdFbl} 
                  cmxCodes={icdCmx} 
                />
                <CodesSection 
                  title="Modifiers" 
                  icon="bi-plus-slash-minus"
                  fblCodes={modFbl} 
                  cmxCodes={modCmx} 
                />
              </CollapsibleCard>
            )}
            
            {/* 3. Status Badges */}
            <div className="d-flex align-items-center gap-2 mt-3 pt-3 border-top">
              <Badge 
                bg={caseData.case_status === 'Auto' ? 'success' : 'warning'}
                className={caseData.case_status !== 'Auto' ? 'text-dark' : ''}
              >
                {caseData.case_status || 'Unknown'}
              </Badge>
              {caseData.automation_eligible !== undefined && (
                <Badge bg={caseData.automation_eligible ? 'info' : 'secondary'}>
                  {caseData.automation_eligible ? 'Eligible' : 'Not Eligible'}
                </Badge>
              )}
              {caseData.fbl_match_status && (
                <Badge 
                  bg={caseData.fbl_match_status === 'MATCH' ? 'success' : 'secondary'}
                >
                  {caseData.fbl_match_status}
                </Badge>
              )}
            </div>
          </div>
        </div>
      </Modal.Body>
    </Modal>
  );
};

export default CuratorCaseDetailModal;

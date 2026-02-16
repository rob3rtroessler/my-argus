import React, { useState, useEffect, useMemo } from 'react';
import { Modal, Spinner, Button, Collapse, Table } from 'react-bootstrap';
import { useCaseComments, useAddComment, useUpdateComment, useDeleteComment } from '../../api/queries';
import { processCaseData } from '../../utils/dataProcessor';

// --- Sub-Components ---

const useFilteredComments = (caseId, location, codeValue) => {
    const { data: comments = [] } = useCaseComments(caseId);
    
    const filteredComments = useMemo(() => {
        if (!Array.isArray(comments)) return [];
        return comments.filter(c => {
          if (!c) return false;
          const locMatch = c.comment_location === location;
          // If codeValue is provided, match it. If not (General), match items where code_value is null/empty
          const codeMatch = codeValue 
              ? c.code_value === codeValue 
              : !c.code_value;
          return locMatch && codeMatch;
        }).sort((a, b) => new Date(b.created_at) - new Date(a.created_at));
    }, [comments, location, codeValue]);

    return filteredComments;
};

const CommentBody = ({ caseId, location, codeValue, comments }) => {
  const addMutation = useAddComment();
  const updateMutation = useUpdateComment();
  const deleteMutation = useDeleteComment();
  
  const [newCommentText, setNewCommentText] = useState('');
  const [editingCommentId, setEditingCommentId] = useState(null);
  const [editText, setEditText] = useState('');

  const handleAdd = async () => {
      if (!newCommentText.trim()) return;
      try {
        await addMutation.mutateAsync({
            caseId,
            location,
            codeValue: codeValue || null,
            commentText: newCommentText
        });
        setNewCommentText('');
      } catch (e) {
        console.error("Failed to add comment:", e);
      }
  };

  const handleUpdate = async (commentId) => {
      if (!editText.trim()) return;
      try {
        await updateMutation.mutateAsync({
            commentId,
            caseId,
            commentText: editText
        });
        setEditingCommentId(null);
      } catch (e) {
        console.error("Failed to update comment:", e);
      }
  };

  const handleDelete = async (commentId) => {
      if (window.confirm('Delete this comment?')) {
          try {
            await deleteMutation.mutateAsync({ commentId, caseId });
          } catch (e) {
            console.error("Failed to delete comment:", e);
          }
      }
  };

  return (
      <div>
          {/* Add Comment Form */}
          <div className="mb-3">
              <div className="d-flex gap-2">
                <textarea 
                    className="form-control form-control-sm" 
                    placeholder="Write a comment..."
                    rows={1}
                    style={{ resize: 'none', minHeight: '32px' }}
                    value={newCommentText}
                    onChange={(e) => setNewCommentText(e.target.value)}
                    onKeyDown={(e) => {
                        if (e.key === 'Enter' && !e.shiftKey) {
                            e.preventDefault();
                            handleAdd();
                        }
                    }}
                />
                <Button 
                    size="sm" 
                    variant="primary" 
                    disabled={!newCommentText.trim() || addMutation.isPending}
                    onClick={handleAdd}
                    style={{ height: '32px', whiteSpace: 'nowrap', minWidth: '60px' }}
                >
                    {addMutation.isPending ? <Spinner as="span" animation="border" size="sm" role="status" aria-hidden="true" /> : 'Send'}
                </Button>
              </div>
          </div>

          {/* Comment List */}
          <div className="d-flex flex-column gap-2">
              {comments.map(comment => {
                  const isDeleting = deleteMutation.isPending && deleteMutation.variables?.commentId === comment.comment_id;
                  const isUpdating = updateMutation.isPending && updateMutation.variables?.commentId === comment.comment_id;
                  
                  return (
                  <div key={comment.comment_id} className={`bg-white border p-2 rounded animate-fade-in text-start shadow-sm ${isDeleting ? 'opacity-50' : ''}`}>
                      {editingCommentId === comment.comment_id ? (
                          <div>
                              <textarea 
                                  className="form-control form-control-sm mb-2"
                                  value={editText}
                                  onChange={(e) => setEditText(e.target.value)}
                              />
                              <div className="d-flex gap-2 justify-content-end">
                                  <Button size="sm" variant="outline-secondary" onClick={() => setEditingCommentId(null)} disabled={isUpdating}>Cancel</Button>
                                  <Button size="sm" variant="success" onClick={() => handleUpdate(comment.comment_id)} disabled={isUpdating}>
                                      {isUpdating ? <Spinner as="span" animation="border" size="sm" role="status" aria-hidden="true" /> : 'Save'}
                                  </Button>
                              </div>
                          </div>
                      ) : (
                          <>
                              <div className="d-flex justify-content-between align-items-start mb-1">
                                  <small className="fw-bold text-dark" style={{fontSize: '0.75rem'}}>{comment.user_email}</small>
                                  <small className="text-muted" style={{ fontSize: '0.7rem' }}>
                                      {new Date(comment.created_at).toLocaleString()}
                                  </small>
                              </div>
                              <div className="small text-secondary mb-2 text-break" style={{ whiteSpace: 'pre-wrap', fontSize: '0.85rem' }}>
                                  {comment.comment_text}
                                  {isDeleting && <Spinner as="span" animation="border" size="sm" className="ms-2 text-muted" />}
                              </div>
                              
                              <div className="d-flex gap-2 justify-content-end border-top pt-1 mt-1">
                                  <span 
                                      role="button" 
                                      className={`text-muted small hover-primary opacity-75 ${isDeleting ? 'pointer-events-none' : ''}`} 
                                      style={{ fontSize: '0.7rem', cursor: 'pointer' }}
                                      onClick={() => {
                                          setEditingCommentId(comment.comment_id);
                                          setEditText(comment.comment_text);
                                      }}
                                  >
                                      Edit
                                  </span>
                                  <span 
                                      role="button" 
                                      className={`text-danger small hover-danger opacity-75 ${isDeleting ? 'pointer-events-none' : ''}`} 
                                      style={{ fontSize: '0.7rem', cursor: 'pointer' }}
                                      onClick={() => handleDelete(comment.comment_id)}
                                  >
                                      Delete
                                  </span>
                              </div>
                          </>
                      )}
                  </div>
              );
              })}
              {comments.length === 0 && <div className="small text-muted fst-italic text-center py-2">No comments yet.</div>}
          </div>
      </div>
  );
};

// Standalone section for General/Global comments
const CommentSection = ({ caseId, location, codeValue }) => {
  const comments = useFilteredComments(caseId, location, codeValue);
  const [isExpanded, setIsExpanded] = useState(false);
  const commentCount = comments.length;

  return (
      <div className="mt-2">
          {/* Trigger Icon - Just like CodeItem */}
          <div className="d-flex justify-content-end">
               <Button 
                  variant="link" 
                  className="p-0 text-decoration-none text-muted d-flex align-items-center position-relative hover-primary"
                  onClick={() => setIsExpanded(!isExpanded)}
                  title={commentCount > 0 ? `${commentCount} Comments` : "Add Comment"}
               >
                  <i className={`bi bi-chat-left${commentCount > 0 ? '-fill' : ''} fs-6`}></i>
                  {commentCount > 0 && (
                      <span className="position-absolute top-0 start-100 translate-middle badge rounded-pill bg-danger" style={{ fontSize: '0.55rem', transform: 'translate(-50%, -50%)' }}>
                          {commentCount}
                      </span>
                  )}
               </Button>
          </div>

          {/* Collapsible Content - Same styling as CodeItem */}
          <Collapse in={isExpanded}>
              <div className="mt-2 bg-white border rounded p-3 animate-fade-in">
                  <CommentBody 
                      caseId={caseId} 
                      location={location} 
                      codeValue={codeValue} 
                      comments={comments} 
                  />
              </div>
          </Collapse>
      </div>
  );
};

const CodeItem = ({ codeDetail, caseId, location }) => {
    const { code, isOriginal, category, errorScore, assessment } = codeDetail;
    
    // Use hook to get comments for this specific code
    const comments = useFilteredComments(caseId, location, code);
    const commentCount = comments.length;
    const [isExpanded, setIsExpanded] = useState(false);
    
    const statusColor = isOriginal ? '#DBACFF' : '#CFC17F'; // Purple / Yellow
    const statusLabel = isOriginal ? 'Original' : 'Added';
    
    // Simple category color mapping
    const getCatColor = (cat) => {
        const c = (cat || '').toLowerCase();
        if (c.includes('ideal')) return '#28a745';
        if (c.includes('low')) return '#17a2b8'; 
        if (c.includes('medium')) return '#ffc107';
        if (c.includes('high')) return '#fd7e14';
        if (c.includes('critical')) return '#dc3545';
        return '#6c757d';
    };

    // Helper to format score with minus sign ALWAYS
    const formatPenaltyScore = (score) => {
        if (score == null) return '-';
        const val = Number(score);
        // Always show minus sign for penalty score context
        return `-${Math.abs(val).toFixed(2)}`;
    };

    const catColor = getCatColor(category);

    return (
        <div className="mb-2 border rounded bg-white position-relative overflow-hidden">
            {/* Main Header Row */}
            <div className="d-flex align-items-center justify-content-between p-2">
                <div className="d-flex align-items-center gap-2 flex-grow-1">
                    {/* Code Badge - No Icon */}
                    <div className="d-flex border rounded overflow-hidden code-label me-2" style={{ fontSize: '0.75rem' }}>
                        <div className="bg-light px-2 py-1 fw-bold font-monospace text-dark">{code}</div>
                        <div className="px-2 py-1 fw-bold text-dark" style={{ backgroundColor: statusColor }}>{statusLabel}</div>
                    </div>
                    
                    {/* Category Badge (Severity Label) */}
                    <div className="d-flex border rounded overflow-hidden severity-label ms-2" style={{ fontSize: '0.75rem', borderColor: catColor }}>
                        <div className="bg-white text-dark px-2 py-1 fw-bold border-end" style={{ borderColor: catColor }}>{formatPenaltyScore(errorScore)}</div>
                        <div className="text-white px-2 py-1 fw-bold" style={{ backgroundColor: catColor }}>
                            {category?.replace(/^\d_/, '') || 'N/A'}
                        </div>
                    </div>

                    {/* Spacer to push comment to far right */}
                    <div className="flex-grow-1"></div>

                    {/* Comment Trigger - Inline, Far Right */}
                    <Button 
                        variant="link"
                        className="p-0 text-decoration-none d-flex align-items-center position-relative text-muted hover-primary"
                        onClick={() => setIsExpanded(!isExpanded)}
                        title="Comments"
                    >
                        <i className={`bi bi-chat-left${commentCount > 0 ? '-fill' : ''} fs-6`}></i>
                        {commentCount > 0 && (
                            <span className="position-absolute top-0 start-100 translate-middle badge rounded-pill bg-danger" style={{ fontSize: '0.55rem', transform: 'translate(-50%, -50%)' }}>
                                {commentCount}
                            </span>
                        )}
                    </Button>
                </div>
            </div>
            
            {/* Assessment Text */}
            <div className="small text-muted px-2 pb-2 fst-italic">{assessment || 'No assessment details.'}</div>

            {/* Collapsible Comment Section (Full Width, Below) */}
            <Collapse in={isExpanded}>
                <div className="bg-light border-top p-3">
                    <CommentBody 
                        caseId={caseId} 
                        location={location} 
                        codeValue={code} 
                        comments={comments} 
                    />
                </div>
            </Collapse>
        </div>
    );
};

const CollapsibleCard = ({ title, icon, children, defaultOpen = true }) => {
    const [open, setOpen] = useState(defaultOpen);

    return (
        <div className="card mb-3 shadow-sm border-0">
            <div 
                className="card-header bg-white py-2 px-3 d-flex justify-content-between align-items-center cursor-pointer"
                onClick={() => setOpen(!open)}
                style={{ cursor: 'pointer' }}
            >
                <h6 className="mb-0 small text-uppercase text-muted fw-bold text-tracking">
                    <i className={`bi ${icon} me-2`}></i> {title}
                </h6>
                <i className={`bi bi-chevron-${open ? 'down' : 'right'} text-muted transition-transform`}></i>
            </div>
            <Collapse in={open}>
                <div>
                    <div className="card-body p-3 bg-light bg-opacity-10">
                        {children}
                    </div>
                </div>
            </Collapse>
        </div>
    );
};

// --- Main Modal Component ---

const CaseDetailModal = ({ show, onHide, caseData }) => {
  // Process data to get enriched structure (original/ideal codes)
  const processedCase = React.useMemo(() => processCaseData(caseData), [caseData]);
  const [isExpanded, setIsExpanded] = useState(false); // Single level expansion

  if (!processedCase) return null;

  const { 
      case_id, note, 
      total_new_score, overall_final_category,
      cpt_new_score, icd_new_score, modifier_new_score,
      cpt_final_category, icd_final_category, modifier_final_category, 
      mapped_cpt_v1, mapped_icd_v1, mapped_modifier_v1,
      metrics 
  } = processedCase;

  // Helper to transform mapped object to array
  const extractCodes = (mapped) => {
      if (!mapped || !mapped.codes) return [];
      return mapped.codes.map((code, i) => ({
          code,
          isOriginal: mapped.original?.[i],
          assessment: mapped.assessments?.[i],
          category: mapped.new_category?.[i],
          // Support both old (new_error_score) and new (rubric_points) field names
          errorScore: mapped.rubric_points?.[i] ?? mapped.new_error_score?.[i]
      }));
  };

  const icdList = React.useMemo(() => extractCodes(mapped_icd_v1), [mapped_icd_v1]);
  const cptList = React.useMemo(() => extractCodes(mapped_cpt_v1), [mapped_cpt_v1]);
  const modList = React.useMemo(() => extractCodes(mapped_modifier_v1), [mapped_modifier_v1]);

  // Safe Score Access
  const safeScore = (score) => score ?? 10;
  const cptS = safeScore(cpt_new_score);
  const icdS = safeScore(icd_new_score);
  const modS = safeScore(modifier_new_score);
  const totalS = safeScore(total_new_score);

  // Calculate Penalties
  const cptPenalty = 10 - cptS;
  const icdPenalty = 10 - icdS;
  const modPenalty = 10 - modS;
  const totalPenalty = 10 - totalS;

  // Granular Metrics
  const cptM = metrics.detail.cpt || {};
  const icdM = metrics.detail.icd || {};
  const modM = metrics.detail.modifier || {};

  const getCategoryBadge = (cat) => {
      if (!cat) return <span className="text-muted">-</span>;
      const map = {
          '0_IDEAL': '#28a745',
          '1_LOW': '#17a2b8',
          '2_MEDIUM': '#ffc107',
          '3_HIGH': '#fd7e14',
          '5_CRITICAL': '#dc3545'
      };
      const bg = map[cat] || '#6c757d';
      const label = cat.replace(/^\d_/, '');
      return <span className="badge fw-normal" style={{ backgroundColor: bg, color: cat === '2_MEDIUM' ? '#212529' : '#fff' }}>{label}</span>;
  };

  const getTotalColor = (cat) => {
    const map = {
        '0_IDEAL': '#28a745',
        '1_LOW': '#17a2b8',
        '2_MEDIUM': '#ffc107',
        '3_HIGH': '#fd7e14',
        '5_CRITICAL': '#dc3545'
    };
    return map[cat] || '#212529';
  };

  const formatPenalty = (val) => {
      if (Math.abs(val) < 0.01) return '0.00';
      return `-${Math.abs(val).toFixed(2)}`;
  };

  return (
    <Modal show={show} onHide={onHide} size="xl" scrollable dialogClassName="modal-90w" contentClassName="h-100">
      <Modal.Header closeButton className="py-2 px-3 bg-light border-bottom">
        <Modal.Title className="h6 mb-0 d-flex align-items-center gap-3">
            <span>Case Detail: <span className="font-monospace">{case_id}</span></span>
            {metrics && (
                <div className="d-flex gap-2 ms-4 opacity-75">
                     <span className="badge bg-white text-dark border fw-normal">F1: {metrics.f1}</span>
                     <span className="badge bg-white text-dark border fw-normal">Prec: {metrics.precision}</span>
                     <span className="badge bg-white text-dark border fw-normal">Rec: {metrics.recall}</span>
                </div>
            )}
        </Modal.Title>
      </Modal.Header>
      <Modal.Body className="p-0" style={{ backgroundColor: '#f8f9fa' }}>
         <div className="d-flex h-100">
             {/* LEFT: Clinical Note (60%) */}
             <div className="flex-grow-1 p-3 overflow-auto bg-white border-end" style={{ flexBasis: '60%' }}>
                 <h6 className="text-uppercase text-muted small fw-bold mb-3">
                     <i className="bi bi-file-text me-2"></i>Clinical Documentation
                 </h6>
                 <pre className="p-3 bg-light rounded border" style={{ whiteSpace: 'pre-wrap', fontFamily: 'Inter, sans-serif', fontSize: '0.9rem', lineHeight: 1.6, color: '#2c3e50' }}>
                     {note || 'No clinical note available.'}
                 </pre>
             </div>

             {/* RIGHT: Assessment Panel (40%) */}
             <div className="p-3 overflow-auto" style={{ flexBasis: '40%', minWidth: '400px' }}>
                 
                 {/* 1. Quality Score Card */}
                 <CollapsibleCard title="Quality Assessment" icon="bi-clipboard-check">
                    <Table bordered size="sm" className="mb-3 text-center align-middle bg-white" style={{ fontSize: '0.85rem' }}>
                        <thead style={{ position: 'sticky', top: 0, zIndex: 10 }}>
                            <tr style={{ background: 'rgba(254, 110, 78, 0.05)' }}>
                                <th style={{ width: '20%', fontSize: '0.6rem', fontWeight: 600, letterSpacing: '0.5px', color: '#6c757d', borderBottom: '1px solid #e9ecef' }}></th>
                                <th style={{ width: '20%', fontSize: '0.6rem', fontWeight: 600, letterSpacing: '0.5px', color: '#495057', borderBottom: '1px solid #e9ecef' }}>TOTAL</th>
                                <th style={{ width: '20%', fontSize: '0.6rem', fontWeight: 600, letterSpacing: '0.5px', color: '#6c757d', borderBottom: '1px solid #e9ecef' }}>CPT</th>
                                <th style={{ width: '20%', fontSize: '0.6rem', fontWeight: 600, letterSpacing: '0.5px', color: '#6c757d', borderBottom: '1px solid #e9ecef' }}>ICD</th>
                                <th style={{ width: '20%', fontSize: '0.6rem', fontWeight: 600, letterSpacing: '0.5px', color: '#6c757d', borderBottom: '1px solid #e9ecef' }}>MOD</th>
                            </tr>
                        </thead>
                         <tbody>
                             {/* Row 1: Score (Trigger) */}
                             <tr>
                                  <td className="text-uppercase small text-muted fw-bold bg-light border-end" style={{ textAlign: 'right', paddingRight: '10px' }}>
                                      <Button 
                                        variant="link" 
                                        size="sm" 
                                        className="p-0 text-muted text-decoration-none"
                                        onClick={() => setIsExpanded(!isExpanded)}
                                      >
                                          Score <i className={`bi bi-chevron-${isExpanded ? 'up' : 'down'} ms-1`} style={{fontSize: '0.7rem'}}></i>
                                      </Button>
                                  </td>
                                  <td className="fw-bold font-monospace py-3 fs-5 border-end" style={{ color: getTotalColor(overall_final_category) }}>
                                      {totalS.toFixed(2)}
                                  </td>
                                  <td className="fw-bold font-monospace py-3 fs-6 text-muted">{cptS.toFixed(2)}</td>
                                  <td className="fw-bold font-monospace py-3 fs-6 text-muted">{icdS.toFixed(2)}</td>
                                  <td className="fw-bold font-monospace py-3 fs-6 text-muted">{modS.toFixed(2)}</td>
                             </tr>

                             {/* Expanded Rows (All in one go) */}
                             {isExpanded && (
                                 <>
                                     {/* Penalty */}
                                     <tr className="animate-fade-in bg-light bg-opacity-10">
                                          <td className="text-uppercase small text-muted fw-bold bg-light border-end" style={{ textAlign: 'right', paddingRight: '10px' }}>Penalty</td>
                                          <td className="font-monospace text-danger fw-bold border-end bg-light bg-opacity-10">{formatPenalty(totalPenalty)}</td>
                                          <td className="font-monospace text-danger">{formatPenalty(cptPenalty)}</td>
                                          <td className="font-monospace text-danger">{formatPenalty(icdPenalty)}</td>
                                          <td className="font-monospace text-danger">{formatPenalty(modPenalty)}</td>
                                      </tr>
                                     {/* Severity */}
                                     <tr className="animate-fade-in">
                                          <td className="text-uppercase small text-muted fw-bold bg-light border-end" style={{ textAlign: 'right', paddingRight: '10px' }}>Severity</td>
                                          <td className="border-end align-middle py-2">
                                             {getCategoryBadge(overall_final_category)}
                                          </td>
                                          <td className="align-middle py-2">{getCategoryBadge(cpt_final_category || '0_IDEAL')}</td>
                                          <td className="align-middle py-2">{getCategoryBadge(icd_final_category || '0_IDEAL')}</td>
                                          <td className="align-middle py-2">{getCategoryBadge(modifier_final_category || '0_IDEAL')}</td>
                                     </tr>
                                     {/* TP */}
                                     <tr className="animate-fade-in bg-light bg-opacity-10">
                                          <td className="text-uppercase small text-muted fw-bold bg-light border-end" style={{ textAlign: 'right', paddingRight: '10px' }}>
                                              True Positives
                                              <i className="bi bi-info-circle ms-1 text-secondary" title="Original Ideal" style={{fontSize: '0.65rem', cursor: 'help'}}></i>
                                          </td>
                                          <td className="font-monospace text-dark border-end bg-light bg-opacity-10">{metrics.tp}</td>
                                          <td className="font-monospace text-secondary">{cptM.tp || 0}</td>
                                          <td className="font-monospace text-secondary">{icdM.tp || 0}</td>
                                          <td className="font-monospace text-secondary">{modM.tp || 0}</td>
                                     </tr>
                                     {/* FP */}
                                     <tr className="animate-fade-in bg-light bg-opacity-10">
                                          <td className="text-uppercase small text-muted fw-bold bg-light border-end" style={{ textAlign: 'right', paddingRight: '10px' }}>
                                              False Positives
                                              <i className="bi bi-info-circle ms-1 text-secondary" title="Original Error" style={{fontSize: '0.65rem', cursor: 'help'}}></i>
                                          </td>
                                          <td className="font-monospace text-dark border-end bg-light bg-opacity-10">{metrics.fp}</td>
                                          <td className="font-monospace text-secondary">{cptM.fp || 0}</td>
                                          <td className="font-monospace text-secondary">{icdM.fp || 0}</td>
                                          <td className="font-monospace text-secondary">{modM.fp || 0}</td>
                                     </tr>
                                     {/* FN */}
                                     <tr className="animate-fade-in bg-light bg-opacity-10">
                                          <td className="text-uppercase small text-muted fw-bold bg-light border-end" style={{ textAlign: 'right', paddingRight: '10px' }}>
                                              False Negatives
                                              <i className="bi bi-info-circle ms-1 text-secondary" title="Missing (Added)" style={{fontSize: '0.65rem', cursor: 'help'}}></i>
                                          </td>
                                          <td className="font-monospace text-dark border-end bg-light bg-opacity-10">{metrics.fn}</td>
                                          <td className="font-monospace text-secondary">{cptM.fn || 0}</td>
                                          <td className="font-monospace text-secondary">{icdM.fn || 0}</td>
                                          <td className="font-monospace text-secondary">{modM.fn || 0}</td>
                                     </tr>
                                 </>
                             )}
                         </tbody>
                     </Table>
                     
                     {/* General Case Comments */}
                     <div className="border-top pt-2 mt-2">
                         <CommentSection caseId={case_id} location="GENERAL" />
                     </div>
                 </CollapsibleCard>

                 {/* 2. Patient Info */}
                 <CollapsibleCard title="Patient Context" icon="bi-person-vcard" defaultOpen={false}>
                     <div className="row g-2 small">
                         <div className="col-6 text-muted">Service Line</div><div className="col-6 fw-medium">{caseData.service_line}</div>
                         <div className="col-6 text-muted">Health System</div><div className="col-6 fw-medium">{caseData.health_system}</div>
                         <div className="col-6 text-muted">DOS</div><div className="col-6 fw-medium">{caseData.date_of_service}</div>
                         <div className="col-6 text-muted">DOB</div><div className="col-6 fw-medium">{caseData.date_of_birth}</div>
                     </div>
                 </CollapsibleCard>

                 {/* 3. Code Lists - Updated Icons to bi-tags */}
                 <CollapsibleCard title={`CPT Codes (${cptList.length})`} icon="bi-tags">
                     {cptList.map((item, idx) => (
                         <CodeItem key={idx} codeDetail={item} caseId={case_id} location="CPT" />
                     ))}
                 </CollapsibleCard>

                 <CollapsibleCard title={`ICD Codes (${icdList.length})`} icon="bi-tags">
                     {icdList.map((item, idx) => (
                         <CodeItem key={idx} codeDetail={item} caseId={case_id} location="ICD" />
                     ))}
                 </CollapsibleCard>

                 <CollapsibleCard title={`Modifiers (${modList.length})`} icon="bi-tags">
                     {modList.map((item, idx) => (
                         <CodeItem key={idx} codeDetail={item} caseId={case_id} location="MODIFIER" />
                     ))}
                 </CollapsibleCard>

             </div>
         </div>
      </Modal.Body>
    </Modal>
  );
};

export default CaseDetailModal;

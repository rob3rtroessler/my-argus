import React, { useState, useMemo } from 'react';
import { Modal, Form, Button, Spinner, Badge } from 'react-bootstrap';
import { 
    useCreateExclusionRule, 
    useUpdateExclusionRule, 
    useDeleteExclusionRule 
} from '../../api/queries';

// Available code types and operators
const CODE_TYPES = [
    { value: 'icd', label: 'ICD Code' },
    { value: 'cpt', label: 'CPT Code' },
    { value: 'modifier', label: 'Modifier' },
];

const OPERATORS = [
    { value: 'contains', label: 'Contains' },
    { value: 'equals', label: 'Equals' },
    { value: 'starts_with', label: 'Starts With' },
    { value: 'ends_with', label: 'Ends With' },
];

/**
 * Single condition row editor
 */
const ConditionRow = ({ condition, index, onChange, onRemove, isOnly }) => {
    return (
        <div className="d-flex align-items-center gap-2 mb-2">
            {/* Code Type */}
            <Form.Select
                size="sm"
                value={condition.codeType || 'icd'}
                onChange={(e) => onChange(index, { ...condition, codeType: e.target.value })}
                style={{ width: '120px', fontSize: '12px' }}
            >
                {CODE_TYPES.map(ct => (
                    <option key={ct.value} value={ct.value}>{ct.label}</option>
                ))}
            </Form.Select>
            
            {/* Operator */}
            <Form.Select
                size="sm"
                value={condition.operator || 'contains'}
                onChange={(e) => onChange(index, { ...condition, operator: e.target.value })}
                style={{ width: '110px', fontSize: '12px' }}
            >
                {OPERATORS.map(op => (
                    <option key={op.value} value={op.value}>{op.label}</option>
                ))}
            </Form.Select>
            
            {/* Value */}
            <Form.Control
                size="sm"
                type="text"
                placeholder="Code value..."
                value={condition.value || ''}
                onChange={(e) => onChange(index, { ...condition, value: e.target.value })}
                style={{ flex: 1, fontSize: '12px' }}
            />
            
            {/* Remove button */}
            {!isOnly && (
                <button
                    type="button"
                    className="btn btn-sm btn-outline-danger"
                    onClick={() => onRemove(index)}
                    style={{ padding: '2px 6px' }}
                >
                    <i className="bi bi-x"></i>
                </button>
            )}
        </div>
    );
};

/**
 * Rule editor form (create/edit)
 */
const RuleEditor = ({ 
    initialRule = null, 
    ruleId, 
    onSave, 
    onCancel, 
    isSaving 
}) => {
    const [ruleName, setRuleName] = useState(initialRule?.rule_name || '');
    const [conditions, setConditions] = useState(
        initialRule?.conditions?.length > 0 
            ? initialRule.conditions 
            : [{ codeType: 'icd', operator: 'contains', value: '' }]
    );
    const [logic, setLogic] = useState(initialRule?.logic || 'AND');
    
    const handleConditionChange = (index, newCondition) => {
        const updated = [...conditions];
        updated[index] = newCondition;
        setConditions(updated);
    };
    
    const handleRemoveCondition = (index) => {
        setConditions(conditions.filter((_, i) => i !== index));
    };
    
    const handleAddCondition = () => {
        setConditions([...conditions, { codeType: 'icd', operator: 'contains', value: '' }]);
    };
    
    const handleSubmit = (e) => {
        e.preventDefault();
        onSave({
            ruleName,
            conditions: conditions.filter(c => c.value?.trim()), // Remove empty conditions
            logic,
        });
    };
    
    const isValid = ruleName.trim() && conditions.some(c => c.value?.trim());
    
    return (
        <form onSubmit={handleSubmit}>
            {/* Rule Name */}
            <div className="mb-3">
                <Form.Label style={{ fontSize: '11px', textTransform: 'uppercase', color: 'var(--cmx-purple)', fontWeight: 600 }}>
                    Rule Name
                </Form.Label>
                <Form.Control
                    size="sm"
                    type="text"
                    placeholder="e.g., Exclude Z79 codes"
                    value={ruleName}
                    onChange={(e) => setRuleName(e.target.value)}
                    style={{ fontSize: '13px' }}
                />
            </div>
            
            {/* Conditions */}
            <div className="mb-3">
                <div className="d-flex align-items-center justify-content-between mb-2">
                    <Form.Label className="mb-0" style={{ fontSize: '11px', textTransform: 'uppercase', color: 'var(--cmx-purple)', fontWeight: 600 }}>
                        Conditions
                    </Form.Label>
                    {conditions.length > 1 && (
                        <div className="d-flex align-items-center gap-2">
                            <span style={{ fontSize: '10px', color: '#6c757d' }}>Match:</span>
                            <div className="btn-group btn-group-sm">
                                <button
                                    type="button"
                                    className={`btn btn-sm ${logic === 'AND' ? 'btn-primary' : 'btn-outline-secondary'}`}
                                    onClick={() => setLogic('AND')}
                                    style={{ fontSize: '10px', padding: '2px 8px' }}
                                >
                                    ALL
                                </button>
                                <button
                                    type="button"
                                    className={`btn btn-sm ${logic === 'OR' ? 'btn-primary' : 'btn-outline-secondary'}`}
                                    onClick={() => setLogic('OR')}
                                    style={{ fontSize: '10px', padding: '2px 8px' }}
                                >
                                    ANY
                                </button>
                            </div>
                        </div>
                    )}
                </div>
                
                {conditions.map((condition, index) => (
                    <ConditionRow
                        key={index}
                        condition={condition}
                        index={index}
                        onChange={handleConditionChange}
                        onRemove={handleRemoveCondition}
                        isOnly={conditions.length === 1}
                    />
                ))}
                
                <button
                    type="button"
                    className="btn btn-sm btn-link text-decoration-none p-0"
                    onClick={handleAddCondition}
                    style={{ fontSize: '11px', color: 'var(--cmx-purple)' }}
                >
                    <i className="bi bi-plus-circle me-1"></i>
                    Add condition
                </button>
            </div>
            
            {/* Actions */}
            <div className="d-flex justify-content-end gap-2 mt-3 pt-2" style={{ borderTop: '1px solid var(--line)' }}>
                <Button 
                    variant="outline-secondary" 
                    size="sm" 
                    onClick={onCancel}
                    disabled={isSaving}
                    style={{ fontSize: '12px' }}
                >
                    Cancel
                </Button>
                <Button 
                    variant="primary" 
                    size="sm" 
                    type="submit"
                    disabled={!isValid || isSaving}
                    style={{ 
                        fontSize: '12px',
                        backgroundColor: 'var(--cmx-purple)',
                        borderColor: 'var(--cmx-purple)'
                    }}
                >
                    {isSaving ? (
                        <>
                            <Spinner size="sm" animation="border" className="me-1" />
                            Saving...
                        </>
                    ) : (
                        initialRule ? 'Update Rule' : 'Create Rule'
                    )}
                </Button>
            </div>
        </form>
    );
};

/**
 * Rule list item display
 */
const RuleListItem = ({ rule, onEdit, onToggle, onDelete, isDeleting }) => {
    const conditionsSummary = useMemo(() => {
        if (!rule.conditions || rule.conditions.length === 0) return 'No conditions';
        
        return rule.conditions.map(c => {
            const codeType = CODE_TYPES.find(ct => ct.value === c.codeType)?.label || c.codeType;
            const op = OPERATORS.find(o => o.value === c.operator)?.label?.toLowerCase() || c.operator;
            return `${codeType} ${op} "${c.value}"`;
        }).join(rule.logic === 'OR' ? ' OR ' : ' AND ');
    }, [rule.conditions, rule.logic]);
    
    return (
        <div 
            className="p-2 mb-2 rounded"
            style={{ 
                border: '1px solid var(--line)',
                backgroundColor: rule.is_enabled ? 'white' : '#f8f9fa',
                opacity: isDeleting ? 0.5 : 1,
                transition: 'opacity 0.2s'
            }}
        >
            <div className="d-flex align-items-center gap-2">
                {/* Enable/Disable toggle */}
                <Form.Check
                    type="switch"
                    checked={rule.is_enabled}
                    onChange={(e) => onToggle(rule.rule_id_pk, e.target.checked)}
                    style={{ transform: 'scale(0.8)' }}
                />
                
                {/* Rule name and info */}
                <div className="flex-grow-1 min-w-0">
                    <div className="d-flex align-items-center gap-2">
                        <span 
                            className="fw-medium text-truncate" 
                            style={{ 
                                fontSize: '12px',
                                color: rule.is_enabled ? 'var(--ink)' : '#6c757d'
                            }}
                        >
                            {rule.rule_name}
                        </span>
                        <Badge 
                            bg={rule.logic === 'OR' ? 'warning' : 'info'}
                            style={{ fontSize: '9px' }}
                        >
                            {rule.logic}
                        </Badge>
                    </div>
                    <div 
                        className="text-muted text-truncate" 
                        style={{ fontSize: '10px' }}
                        title={conditionsSummary}
                    >
                        {conditionsSummary}
                    </div>
                </div>
                
                {/* Actions */}
                <div className="d-flex gap-1">
                    <button
                        className="btn btn-sm btn-outline-secondary"
                        onClick={() => onEdit(rule)}
                        style={{ padding: '2px 6px', fontSize: '11px' }}
                        title="Edit rule"
                    >
                        <i className="bi bi-pencil"></i>
                    </button>
                    <button
                        className="btn btn-sm btn-outline-danger"
                        onClick={() => onDelete(rule.rule_id_pk)}
                        disabled={isDeleting}
                        style={{ padding: '2px 6px', fontSize: '11px' }}
                        title="Delete rule"
                    >
                        <i className="bi bi-trash"></i>
                    </button>
                </div>
            </div>
        </div>
    );
};

/**
 * Main Modal Component
 * 
 * Props:
 * - rules: Array of rules with local toggle state already applied
 * - onToggle: Fast local toggle handler (ruleIdPk, isEnabled) => void
 * - onRulesChange: Callback after create/edit/delete (triggers refetch)
 */
const ExclusionRulesModal = ({ show, onHide, ruleId, rules = [], onToggle, onRulesChange }) => {
    const [isEditing, setIsEditing] = useState(false);
    const [editingRule, setEditingRule] = useState(null);
    const [deletingId, setDeletingId] = useState(null);
    
    // Hooks - only for create/update/delete (not toggle)
    const createMutation = useCreateExclusionRule();
    const updateMutation = useUpdateExclusionRule();
    const deleteMutation = useDeleteExclusionRule();
    
    const enabledRules = useMemo(() => rules.filter(r => r.is_enabled), [rules]);
    
    const handleCreateNew = () => {
        setEditingRule(null);
        setIsEditing(true);
    };
    
    const handleEdit = (rule) => {
        setEditingRule(rule);
        setIsEditing(true);
    };
    
    const handleCancelEdit = () => {
        setEditingRule(null);
        setIsEditing(false);
    };
    
    const handleSave = async ({ ruleName, conditions, logic }) => {
        try {
            if (editingRule) {
                // Update existing (rule definition only, not toggle state)
                await updateMutation.mutateAsync({
                    ruleIdPk: editingRule.rule_id_pk,
                    updates: { ruleName, conditions, logic },
                });
            } else {
                // Create new
                await createMutation.mutateAsync({
                    ruleId,
                    ruleName,
                    conditions,
                    logic,
                });
            }
            setIsEditing(false);
            setEditingRule(null);
            onRulesChange?.();
        } catch (err) {
            console.error('Failed to save rule:', err);
        }
    };
    
    // Fast toggle - uses local state, no API call
    const handleToggle = (ruleIdPk, isEnabled) => {
        onToggle?.(ruleIdPk, isEnabled);
    };
    
    const handleDelete = async (ruleIdPk) => {
        if (!window.confirm('Delete this exclusion rule?')) return;
        
        setDeletingId(ruleIdPk);
        try {
            await deleteMutation.mutateAsync({ ruleIdPk, ruleId });
            onRulesChange?.();
        } catch (err) {
            console.error('Failed to delete rule:', err);
        } finally {
            setDeletingId(null);
        }
    };
    
    return (
        <Modal 
            show={show} 
            onHide={onHide} 
            centered 
            size="lg"
            className="exclusion-rules-modal"
        >
            <Modal.Header 
                closeButton
                style={{ 
                    backgroundColor: 'rgba(151, 61, 218, 0.06)',
                    borderBottom: '1px solid var(--line)',
                    padding: '12px 16px'
                }}
            >
                <Modal.Title style={{ fontSize: '14px', fontWeight: 600, color: 'var(--ink)' }}>
                    <i className="bi bi-shield-exclamation me-2" style={{ color: 'var(--cmx-purple)' }}></i>
                    Exclusion Rules for {ruleId}
                </Modal.Title>
            </Modal.Header>
            
            <Modal.Body style={{ padding: '16px', maxHeight: '60vh', overflowY: 'auto' }}>
                {isEditing ? (
                    <RuleEditor
                        initialRule={editingRule}
                        ruleId={ruleId}
                        onSave={handleSave}
                        onCancel={handleCancelEdit}
                        isSaving={createMutation.isPending || updateMutation.isPending}
                    />
                ) : (
                    <>
                        {/* Summary */}
                        <div 
                            className="d-flex align-items-center justify-content-between mb-3 p-2 rounded"
                            style={{ backgroundColor: 'rgba(151, 61, 218, 0.04)' }}
                        >
                            <div style={{ fontSize: '12px' }}>
                                <span className="text-muted">Active Rules:</span>
                                <span className="ms-1 fw-bold" style={{ color: 'var(--cmx-purple)' }}>
                                    {enabledRules.length}
                                </span>
                                <span className="mx-2 text-muted">|</span>
                                <span className="text-muted">Total:</span>
                                <span className="ms-1 fw-bold">{rules.length}</span>
                            </div>
                            <Button
                                size="sm"
                                onClick={handleCreateNew}
                                style={{ 
                                    backgroundColor: 'var(--cmx-purple)',
                                    borderColor: 'var(--cmx-purple)',
                                    fontSize: '11px'
                                }}
                            >
                                <i className="bi bi-plus-lg me-1"></i>
                                New Rule
                            </Button>
                        </div>
                        
                        {/* Rule List */}
                        {rules.length === 0 ? (
                            <div className="text-center py-5">
                                <i 
                                    className="bi bi-shield-slash d-block mb-2" 
                                    style={{ fontSize: '2rem', color: '#adb5bd' }}
                                ></i>
                                <div className="text-muted small">No exclusion rules defined</div>
                                <div className="text-muted small mt-1">
                                    Create rules to exclude cases from acceptability calculations
                                </div>
                            </div>
                        ) : (
                            <div>
                                {rules.map(rule => (
                                    <RuleListItem
                                        key={rule.rule_id_pk}
                                        rule={rule}
                                        onEdit={handleEdit}
                                        onToggle={handleToggle}
                                        onDelete={handleDelete}
                                        isDeleting={deletingId === rule.rule_id_pk}
                                    />
                                ))}
                            </div>
                        )}
                    </>
                )}
            </Modal.Body>
            
            <Modal.Footer style={{ borderTop: '1px solid var(--line)', padding: '12px 16px' }}>
                <div className="d-flex align-items-center justify-content-between w-100">
                    <div className="text-muted small fst-italic" style={{ fontSize: '10px' }}>
                        <i className="bi bi-info-circle me-1"></i>
                        Cases matching enabled rules will be excluded from acceptability calculations
                    </div>
                    <Button 
                        variant="outline-secondary" 
                        size="sm" 
                        onClick={onHide}
                        style={{ fontSize: '12px' }}
                    >
                        Close
                    </Button>
                </div>
            </Modal.Footer>
        </Modal>
    );
};

export default ExclusionRulesModal;


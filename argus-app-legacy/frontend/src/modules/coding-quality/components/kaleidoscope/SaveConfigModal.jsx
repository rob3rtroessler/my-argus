import React, { useState } from 'react';
import { Modal, Button, Form } from 'react-bootstrap';
import { generateConfigId } from './configurationUtils';

/**
 * Modal for saving the current configuration
 * Requires name field, optional description, and visibility options
 * 
 * The actual state capture is done by the parent (KaleidoscopeTile)
 * This modal just collects metadata
 */
const SaveConfigModal = ({ show, onHide, onSave, currentStateSummary, isSaving }) => {
    const [name, setName] = useState('');
    const [description, setDescription] = useState('');
    const [isGlobal, setIsGlobal] = useState(false);
    const [isPublic, setIsPublic] = useState(false);
    const [errors, setErrors] = useState({});

    const handleSave = () => {
        const newErrors = {};
        if (!name.trim()) newErrors.name = 'Name is required';

        if (Object.keys(newErrors).length > 0) {
            setErrors(newErrors);
            return;
        }

        // Pass only metadata - parent will capture full state and handle async save
        // Parent will close the modal and reset form when save completes
        onSave({
            id: generateConfigId(),
            name: name.trim(),
            description: description.trim() || null,
            isGlobal,
            isPublic
        });
        
        // DON'T close here - let parent close after successful save
    };
    
    // Reset form when modal is hidden (either by parent after success, or user cancel)
    React.useEffect(() => {
        if (!show) {
            setName('');
            setDescription('');
            setIsGlobal(false);
            setIsPublic(false);
            setErrors({});
        }
    }, [show]);

    const handleClose = () => {
        if (!isSaving) {
            onHide();
        }
    };

    // Display counts from summary
    const tileCount = currentStateSummary?.tileCount || 0;
    const connectionCount = currentStateSummary?.connectionCount || 0;
    const ruleId = currentStateSummary?.ruleId || 'None selected';

    return (
        <Modal show={show} onHide={handleClose} centered size="md">
            <Modal.Header closeButton className="border-0 pb-0">
                <Modal.Title className="fs-5">
                    <i className="bi bi-save me-2" style={{ color: 'var(--cmx-purple)' }}></i>
                    Save Configuration
                </Modal.Title>
            </Modal.Header>
            <Modal.Body className="pt-2">
                <Form>
                    <Form.Group className="mb-3">
                        <Form.Label className="small fw-semibold">
                            Name <span className="text-danger">*</span>
                        </Form.Label>
                        <Form.Control
                            type="text"
                            placeholder="e.g., My CPT Analysis View"
                            value={name}
                            onChange={(e) => setName(e.target.value)}
                            isInvalid={!!errors.name}
                            maxLength={200}
                            disabled={isSaving}
                        />
                        <Form.Control.Feedback type="invalid">
                            {errors.name}
                        </Form.Control.Feedback>
                    </Form.Group>

                    <Form.Group className="mb-3">
                        <Form.Label className="small fw-semibold">
                            Description
                        </Form.Label>
                        <Form.Control
                            as="textarea"
                            rows={2}
                            placeholder="Optional: Describe what this configuration shows..."
                            value={description}
                            onChange={(e) => setDescription(e.target.value)}
                            maxLength={1000}
                            disabled={isSaving}
                        />
                    </Form.Group>

                    {/* Visibility Options */}
                    <div className="mb-3">
                        <Form.Label className="small fw-semibold d-block mb-2">
                            Visibility
                        </Form.Label>
                        
                        <Form.Check
                            type="checkbox"
                            id="check-global"
                            label={
                                <span className="small">
                                    <i className="bi bi-globe me-1"></i>
                                    Apply to all datasets
                                    <span className="text-muted ms-1">(global)</span>
                                </span>
                            }
                            checked={isGlobal}
                            onChange={(e) => setIsGlobal(e.target.checked)}
                            className="mb-2"
                            disabled={isSaving}
                        />
                        
                        <Form.Check
                            type="checkbox"
                            id="check-public"
                            label={
                                <span className="small">
                                    <i className="bi bi-people me-1"></i>
                                    Share with team
                                    <span className="text-muted ms-1">(others can see this)</span>
                                </span>
                            }
                            checked={isPublic}
                            onChange={(e) => setIsPublic(e.target.checked)}
                            disabled={isSaving}
                        />
                    </div>

                    {/* Summary of what will be saved */}
                    <div 
                        className="p-3 rounded"
                        style={{ 
                            backgroundColor: 'var(--chip)', 
                            border: '1px solid var(--line)' 
                        }}
                    >
                        <div className="small fw-semibold mb-2" style={{ color: 'var(--cmx-purple)' }}>
                            <i className="bi bi-clipboard-check me-1"></i>
                            Will save:
                        </div>
                        <ul className="small text-muted mb-0 ps-3">
                            <li><strong>{tileCount}</strong> tiles with current settings</li>
                            <li><strong>{connectionCount}</strong> connection{connectionCount !== 1 ? 's' : ''}</li>
                            <li>Current layout positions</li>
                            {!isGlobal && <li>Rule: <code className="small">{ruleId}</code></li>}
                        </ul>
                    </div>
                </Form>
            </Modal.Body>
            <Modal.Footer className="border-0 pt-0">
                <Button variant="outline-secondary" size="sm" onClick={handleClose} disabled={isSaving}>
                    Cancel
                </Button>
                <Button 
                    variant="primary" 
                    size="sm" 
                    onClick={handleSave}
                    disabled={isSaving}
                    style={{ backgroundColor: 'var(--cmx-purple)', borderColor: 'var(--cmx-purple)' }}
                >
                    {isSaving ? (
                        <>
                            <span className="spinner-border spinner-border-sm me-1" role="status" aria-hidden="true"></span>
                            Saving...
                        </>
                    ) : (
                        <>
                            <i className="bi bi-save me-1"></i>
                            Save Configuration
                        </>
                    )}
                </Button>
            </Modal.Footer>
        </Modal>
    );
};

export default SaveConfigModal;

import React from 'react';
import { Modal, Button } from 'react-bootstrap';

// Available tile types
const TILE_TYPES = [
    { 
        id: 'slicer', 
        label: 'Slicer', 
        icon: 'bi-bar-chart-fill', 
        color: '#6f42c1',
        description: 'Interactive bar chart for slicing data by codes or categories'
    },
    { 
        id: 'explorer', 
        label: 'Explorer', 
        icon: 'bi-scatter-chart', 
        color: '#0d6efd',
        description: 'Scatterplot for exploring case distributions',
        disabled: true // Can only have one
    },
    { 
        id: 'summary', 
        label: 'Summary', 
        icon: 'bi-speedometer2', 
        color: '#198754',
        description: 'High-level metrics and KPIs',
        disabled: true // Can only have one
    },
    { 
        id: 'case_list', 
        label: 'Case List', 
        icon: 'bi-table', 
        color: '#fd7e14',
        description: 'Tabular view of filtered cases',
        disabled: true // Can only have one
    },
    { 
        id: 'kaleidoscope', 
        label: 'Kaleidoscope', 
        icon: 'bi-gem', 
        color: '#973DDA',
        description: 'Save/load configurations and detect data patterns',
        disabled: true // Can only have one
    },
];

const AddTileModal = ({ show, onHide, onAddTile }) => {
    const handleSelect = (tileType) => {
        if (tileType.disabled) return;
        onAddTile(tileType.id);
        onHide();
    };

    return (
        <Modal show={show} onHide={onHide} centered size="md">
            <Modal.Header closeButton className="border-0 pb-0">
                <Modal.Title className="fs-5">
                    <i className="bi bi-plus-square me-2 text-primary"></i>
                    Add Tile
                </Modal.Title>
            </Modal.Header>
            <Modal.Body className="pt-2">
                <p className="text-muted small mb-3">Select a tile type to add to your dashboard:</p>
                
                <div className="d-flex flex-column gap-2">
                    {TILE_TYPES.map(tile => (
                        <button
                            key={tile.id}
                            className={`d-flex align-items-center gap-3 p-3 rounded border text-start ${
                                tile.disabled 
                                    ? 'bg-light text-muted' 
                                    : 'bg-white hover-shadow'
                            }`}
                            style={{ 
                                cursor: tile.disabled ? 'not-allowed' : 'pointer',
                                transition: 'all 0.15s ease',
                                opacity: tile.disabled ? 0.6 : 1
                            }}
                            onClick={() => handleSelect(tile)}
                            disabled={tile.disabled}
                            onMouseEnter={(e) => {
                                if (!tile.disabled) {
                                    e.currentTarget.style.borderColor = tile.color;
                                    e.currentTarget.style.boxShadow = `0 2px 8px ${tile.color}20`;
                                }
                            }}
                            onMouseLeave={(e) => {
                                e.currentTarget.style.borderColor = '';
                                e.currentTarget.style.boxShadow = '';
                            }}
                        >
                            <div 
                                className="d-flex align-items-center justify-content-center rounded"
                                style={{ 
                                    width: 40, 
                                    height: 40, 
                                    backgroundColor: `${tile.color}15`,
                                    color: tile.color
                                }}
                            >
                                <i className={`bi ${tile.icon} fs-5`}></i>
                            </div>
                            <div className="flex-grow-1">
                                <div className="fw-semibold" style={{ color: tile.disabled ? '#6c757d' : '#212529' }}>
                                    {tile.label}
                                    {tile.disabled && (
                                        <span className="badge bg-secondary ms-2" style={{ fontSize: '9px' }}>
                                            MAX 1
                                        </span>
                                    )}
                                </div>
                                <div className="text-muted small">{tile.description}</div>
                            </div>
                            {!tile.disabled && (
                                <i className="bi bi-chevron-right text-muted"></i>
                            )}
                        </button>
                    ))}
                </div>
            </Modal.Body>
            <Modal.Footer className="border-0 pt-0">
                <Button variant="outline-secondary" size="sm" onClick={onHide}>
                    Cancel
                </Button>
            </Modal.Footer>
        </Modal>
    );
};

export default AddTileModal;


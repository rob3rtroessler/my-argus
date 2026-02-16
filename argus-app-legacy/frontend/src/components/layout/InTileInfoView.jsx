import React from 'react';

const InTileInfoView = ({ title, tileType, onBack }) => {
    return (
        <div className="h-100 d-flex flex-column bg-white p-3">
            <div className="d-flex align-items-center mb-3 pb-2 border-bottom">
                <button className="btn btn-sm btn-light me-2" onClick={onBack}>
                    <i className="bi bi-arrow-left"></i>
                </button>
                <h6 className="m-0 fw-bold text-info">
                    <i className="bi bi-info-circle me-2"></i> Info
                </h6>
            </div>
            <div className="flex-grow-1 overflow-auto">
                <h5 className="mb-2">{title}</h5>
                <p className="text-muted small mb-4">Type: <code>{tileType}</code></p>
                
                <div className="mb-3">
                    <h6 className="text-dark small fw-bold">Description</h6>
                    <p className="small text-secondary">
                        This tile allows for visualization and interaction with the coding quality dataset. 
                        Use the settings menu to configure data flow and visualization parameters.
                    </p>
                </div>

                <div className="alert alert-light border small">
                    <i className="bi bi-lightbulb me-2 text-warning"></i>
                    <strong>Tip:</strong> Use the connection view to chain multiple tiles together for complex filtering logic.
                </div>
            </div>
        </div>
    );
};

export default InTileInfoView;


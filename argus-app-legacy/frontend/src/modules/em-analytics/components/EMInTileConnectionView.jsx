/**
 * E/M Analytics In-Tile Connection View
 *
 * Shows which tiles feed into this tile and lets you subscribe/unsubscribe.
 * Same pattern as Coding Quality InTileConnectionView and FBL FblInTileConnectionView.
 */
import React from 'react';
import { Form } from 'react-bootstrap';
import { useEMContext } from '../context/EMContext';
import { GLOBAL_TILE_CAPABILITIES } from '@/constants/globalTileRegistry';

export default function EMInTileConnectionView({ tileId, tileType, onBack }) {
  const { connections, updateConnections, registeredTiles } = useEMContext();
  const myCapabilities = GLOBAL_TILE_CAPABILITIES[tileType];
  const currentUpstream = connections[tileId] || [];

  // Available source tiles (can publish, not self)
  const potentialSources = Object.entries(registeredTiles || {})
    .filter(([id, info]) => {
      if (id === tileId) return false;
      const cap = GLOBAL_TILE_CAPABILITIES[info.type];
      return cap?.canPublish;
    })
    .map(([id, info]) => ({
      id,
      label: info.title || id,
      type: info.type,
      icon: (GLOBAL_TILE_CAPABILITIES[info.type] || {}).icon || 'bi-box',
    }));

  const handleToggle = (sourceId) => {
    const isConnected = currentUpstream.includes(sourceId);
    const newUpstream = isConnected
      ? currentUpstream.filter((id) => id !== sourceId)
      : [...currentUpstream, sourceId];
    updateConnections(tileId, newUpstream);
  };

  return (
    <div className="h-100 d-flex flex-column bg-white p-3">
      <div className="d-flex align-items-center mb-3 pb-2 border-bottom">
        <button type="button" className="btn btn-sm btn-light me-2" onClick={onBack}>
          <i className="bi bi-arrow-left" />
        </button>
        <h6 className="m-0 fw-bold text-primary">
          <i className="bi bi-diagram-2 me-2" />
          Connections
        </h6>
      </div>

      {!myCapabilities?.canSubscribe ? (
        <div className="alert alert-warning small mb-0">
          This tile is a source. It does not accept incoming connections from other tiles.
        </div>
      ) : (
        <div className="flex-grow-1 overflow-auto">
          <p className="small text-muted mb-3">
            Toggle switches to connect upstream tiles that feed data into this tile.
          </p>

          {currentUpstream.length > 0 && (
            <div className="mb-3">
              <div className="small text-muted mb-2 fw-semibold">
                <i className="bi bi-arrow-down-circle text-success me-1" />
                Currently receiving from:
              </div>
              <div className="d-flex flex-wrap gap-1 mb-2">
                {currentUpstream.map((upId) => (
                  <span key={upId} className="badge bg-success">
                    {potentialSources.find((s) => s.id === upId)?.label || upId}
                  </span>
                ))}
              </div>
            </div>
          )}

          <Form>
            <div className="small text-muted mb-2 fw-semibold">Available sources</div>
            {potentialSources.length === 0 ? (
              <div className="text-muted small fst-italic">No source tiles on this page.</div>
            ) : (
              potentialSources.map((source) => {
                const isConnected = currentUpstream.includes(source.id);
                return (
                  <div
                    key={source.id}
                    className={`card mb-2 border ${isConnected ? 'border-success bg-success bg-opacity-10' : ''}`}
                  >
                    <div className="card-body p-2 d-flex align-items-center justify-content-between">
                      <div className="d-flex align-items-center gap-2 overflow-hidden">
                        <i className={`bi ${source.icon || 'bi-box'} text-muted`} />
                        <span className="text-truncate fw-medium small">{source.label}</span>
                      </div>
                      <Form.Check
                        type="switch"
                        id={`em-conn-${source.id}`}
                        checked={isConnected}
                        onChange={() => handleToggle(source.id)}
                        className="ms-2"
                      />
                    </div>
                  </div>
                );
              })
            )}
          </Form>
        </div>
      )}
    </div>
  );
}

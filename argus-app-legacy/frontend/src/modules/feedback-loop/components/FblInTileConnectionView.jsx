/**
 * FBL In-Tile Connection View
 * 
 * Shows available connections for FBL tiles with toggle controls.
 * Allows dynamic wiring between tiles.
 */
import React, { useMemo } from 'react';
import { useFblFilters } from '../context/FblFilterContext';
import { FBL_TILE_CAPABILITIES } from '../constants/tileRegistry';

export default function FblInTileConnectionView({ tileId, tileType, onBack }) {
  const {
    registeredTiles,
    connections,
    addConnection,
    removeConnection,
    getPublishersFor,
    getSubscribersFor,
  } = useFblFilters();
  
  const tileInfo = FBL_TILE_CAPABILITIES[tileType] || {};
  const currentPublishers = getPublishersFor(tileId);
  const currentSubscribers = getSubscribersFor(tileId);
  
  // Get available publishers (tiles that can publish and are registered)
  const availablePublishers = useMemo(() => {
    return Object.entries(registeredTiles)
      .filter(([id, info]) => {
        if (id === tileId) return false; // Can't connect to self
        const caps = FBL_TILE_CAPABILITIES[info.type];
        return caps?.canPublish;
      })
      .map(([id, info]) => ({
        id,
        ...info,
        ...FBL_TILE_CAPABILITIES[info.type],
      }));
  }, [registeredTiles, tileId]);
  
  // Get available subscribers (tiles that can subscribe and are registered)
  const availableSubscribers = useMemo(() => {
    return Object.entries(registeredTiles)
      .filter(([id, info]) => {
        if (id === tileId) return false;
        const caps = FBL_TILE_CAPABILITIES[info.type];
        return caps?.canSubscribe;
      })
      .map(([id, info]) => ({
        id,
        ...info,
        ...FBL_TILE_CAPABILITIES[info.type],
      }));
  }, [registeredTiles, tileId]);
  
  const handleTogglePublisher = (publisherId) => {
    if (currentPublishers.includes(publisherId)) {
      removeConnection(tileId, publisherId);
    } else {
      addConnection(tileId, publisherId);
    }
  };
  
  const handleToggleSubscriber = (subscriberId) => {
    if (currentSubscribers.includes(subscriberId)) {
      removeConnection(subscriberId, tileId);
    } else {
      addConnection(subscriberId, tileId);
    }
  };
  
  return (
    <div className="fbl-connection-view" style={{ padding: '12px', height: '100%', overflow: 'auto' }}>
      {/* Header */}
      <div className="d-flex align-items-center justify-content-between mb-3">
        <button 
          className="btn btn-sm btn-link text-decoration-none p-0"
          onClick={onBack}
        >
          <i className="bi bi-arrow-left me-1"></i>
          Back
        </button>
        <span className="badge bg-secondary">Connections</span>
      </div>
      
      {/* Incoming (Publishers) */}
      {tileInfo.canSubscribe && (
        <div className="mb-4">
          <h6 className="text-muted mb-2" style={{ fontSize: '11px', textTransform: 'uppercase', letterSpacing: '0.5px' }}>
            <i className="bi bi-arrow-down-circle me-1"></i>
            Receives data from
          </h6>
          
          {availablePublishers.length === 0 ? (
            <div className="text-muted small fst-italic">No publishers available</div>
          ) : (
            <div className="d-flex flex-column gap-2">
              {availablePublishers.map(pub => (
                <ConnectionToggle
                  key={pub.id}
                  id={pub.id}
                  title={pub.title || pub.label}
                  description={pub.description}
                  icon={pub.icon}
                  isConnected={currentPublishers.includes(pub.id)}
                  onToggle={() => handleTogglePublisher(pub.id)}
                />
              ))}
            </div>
          )}
        </div>
      )}
      
      {/* Outgoing (Subscribers) */}
      {tileInfo.canPublish && (
        <div>
          <h6 className="text-muted mb-2" style={{ fontSize: '11px', textTransform: 'uppercase', letterSpacing: '0.5px' }}>
            <i className="bi bi-arrow-up-circle me-1"></i>
            Sends data to
          </h6>
          
          {availableSubscribers.length === 0 ? (
            <div className="text-muted small fst-italic">No subscribers available</div>
          ) : (
            <div className="d-flex flex-column gap-2">
              {availableSubscribers.map(sub => (
                <ConnectionToggle
                  key={sub.id}
                  id={sub.id}
                  title={sub.title || sub.label}
                  description={sub.description}
                  icon={sub.icon}
                  isConnected={currentSubscribers.includes(sub.id)}
                  onToggle={() => handleToggleSubscriber(sub.id)}
                />
              ))}
            </div>
          )}
        </div>
      )}
      
      {/* Connection hint */}
      <div 
        className="mt-4 p-2 rounded"
        style={{ 
          background: 'rgba(126, 87, 194, 0.08)',
          fontSize: '11px',
          color: '#666',
        }}
      >
        <i className="bi bi-info-circle me-1"></i>
        Toggle connections to control data flow between tiles. 
        Connected tiles will filter their data based on selections upstream.
      </div>
    </div>
  );
}

// =============================================================================
// Connection Toggle Component
// =============================================================================

function ConnectionToggle({ id, title, description, icon, isConnected, onToggle }) {
  return (
    <div 
      className="connection-toggle d-flex align-items-center justify-content-between p-2 rounded"
      style={{ 
        background: isConnected ? 'rgba(126, 87, 194, 0.1)' : '#f8f9fa',
        border: `1px solid ${isConnected ? 'rgba(126, 87, 194, 0.3)' : '#e9ecef'}`,
        transition: 'all 0.15s ease',
      }}
    >
      <div className="d-flex align-items-center gap-2">
        <i className={`bi ${icon || 'bi-square'}`} style={{ color: isConnected ? '#7e57c2' : '#888' }}></i>
        <div>
          <div style={{ fontSize: '12px', fontWeight: 500, color: isConnected ? '#7e57c2' : '#333' }}>
            {title}
          </div>
          {description && (
            <div style={{ fontSize: '10px', color: '#888' }}>{description}</div>
          )}
        </div>
      </div>
      
      <div className="form-check form-switch mb-0">
        <input
          className="form-check-input"
          type="checkbox"
          role="switch"
          checked={isConnected}
          onChange={onToggle}
          style={{ cursor: 'pointer' }}
        />
      </div>
    </div>
  );
}


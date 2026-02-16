import React from 'react';
import { Modal, Button } from 'react-bootstrap';

/**
 * EventDetailModal
 * 
 * Modal showing full event details.
 * In the future, this will include the collaborative notes/planning section.
 */
const EventDetailModal = ({ event, bucket, show, onHide, onEdit, onDelete }) => {
  if (!event) return null;

  const startTime = new Date(event.start);
  const endTime = new Date(event.end);

  const formatDateTime = (date) => {
    return date.toLocaleDateString('en-US', {
      weekday: 'long',
      month: 'long',
      day: 'numeric',
      hour: 'numeric',
      minute: '2-digit',
    });
  };

  const formatDuration = () => {
    const mins = Math.round((endTime - startTime) / (1000 * 60));
    if (mins < 60) return `${mins} minutes`;
    const hours = Math.floor(mins / 60);
    const remaining = mins % 60;
    return remaining > 0 ? `${hours}h ${remaining}m` : `${hours} hour${hours > 1 ? 's' : ''}`;
  };

  return (
    <Modal show={show} onHide={onHide} centered>
      <Modal.Header 
        closeButton
        style={{ borderBottom: `3px solid ${bucket?.color || '#666'}` }}
      >
        <Modal.Title className="d-flex align-items-center gap-2">
          <i className={bucket?.icon || 'bi-calendar'} style={{ color: bucket?.color }}></i>
          {event.title}
        </Modal.Title>
      </Modal.Header>
      
      <Modal.Body>
        {/* Time */}
        <div className="mb-3">
          <div className="text-muted small mb-1">
            <i className="bi bi-clock me-2"></i>When
          </div>
          <div>{formatDateTime(startTime)}</div>
          <div className="text-muted small">Duration: {formatDuration()}</div>
        </div>

        {/* Location */}
        {event.location && (
          <div className="mb-3">
            <div className="text-muted small mb-1">
              <i className="bi bi-geo-alt me-2"></i>Where
            </div>
            <div>{event.location}</div>
          </div>
        )}

        {/* Description */}
        {event.description && (
          <div className="mb-3">
            <div className="text-muted small mb-1">
              <i className="bi bi-text-left me-2"></i>Description
            </div>
            <div>{event.description}</div>
          </div>
        )}

        {/* Bucket */}
        <div className="mb-3">
          <div className="text-muted small mb-1">
            <i className="bi bi-collection me-2"></i>Bucket
          </div>
          <span 
            className="badge"
            style={{ backgroundColor: bucket?.color || '#666' }}
          >
            <i className={`${bucket?.icon} me-1`}></i>
            {bucket?.name || 'Unknown'}
          </span>
          {bucket?.shared && (
            <span className="badge bg-secondary ms-2">
              <i className="bi bi-people-fill me-1"></i>
              Shared
            </span>
          )}
        </div>

        {/* Source */}
        <div className="mb-3">
          <div className="text-muted small mb-1">
            <i className="bi bi-info-circle me-2"></i>Source
          </div>
          <div>
            {event.source === 'google' ? (
              <span><i className="bi bi-google me-1"></i> Synced from Google Calendar</span>
            ) : (
              <span><i className="bi bi-eye-fill me-1" style={{ color: 'var(--argus-purple)' }}></i> Created in Argus</span>
            )}
          </div>
        </div>

        {/* Collaborative Section - Placeholder */}
        <hr />
        <div className="collaborative-section">
          <div className="text-muted small mb-2">
            <i className="bi bi-chat-dots me-2"></i>Notes & Planning
            <span className="badge bg-light text-muted ms-2">Coming Soon</span>
          </div>
          <div className="text-muted small fst-italic">
            Collaborative notes and planning will appear here. 
            Anyone with access to this bucket can contribute.
          </div>
        </div>
      </Modal.Body>

      <Modal.Footer>
        <Button variant="outline-secondary" onClick={onHide}>
          Close
        </Button>
        <Button variant="outline-primary" onClick={() => onEdit?.(event)}>
          <i className="bi bi-pencil me-1"></i>Edit
        </Button>
      </Modal.Footer>
    </Modal>
  );
};

export default EventDetailModal;

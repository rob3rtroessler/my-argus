import React, { useState, useMemo } from 'react';
import { Modal, Form, Badge, ListGroup, Button, Row, Col, Spinner } from 'react-bootstrap';

/**
 * RuleBrowseModal - Advanced rule browser with filtering capabilities
 * 
 * Allows users to filter rules by:
 * - Health System
 * - Service Line
 * - Label Types (ICD, CPT, MOD, STAIN)
 * - Enrichment Level
 * - Case Level Evaluation
 */
const RuleBrowseModal = ({ 
  show, 
  onHide, 
  rules = [], 
  selectedRuleId,
  onSelectRule,
  isLoading 
}) => {
  // Filter state
  const [searchTerm, setSearchTerm] = useState('');
  const [filters, setFilters] = useState({
    healthSystem: '',
    serviceLine: '',
    labelTypes: [],
    enrichmentLevel: '',
    caseLevelEvaluation: ''
  });

  // Helper to ensure array format (handles string JSON or already-array)
  const ensureArray = (val) => {
    if (!val) return [];
    if (Array.isArray(val)) return val;
    if (typeof val === 'string') {
      try {
        const parsed = JSON.parse(val);
        return Array.isArray(parsed) ? parsed : [];
      } catch {
        return [];
      }
    }
    return [];
  };

  // Extract unique values for filter dropdowns
  const filterOptions = useMemo(() => {
    if (!rules || rules.length === 0) return {};

    const healthSystems = new Set();
    const serviceLines = new Set();
    const labelTypes = new Set();
    const enrichmentLevels = new Set();

    rules.forEach(rule => {
      // Health systems (array)
      ensureArray(rule.health_systems).forEach(hs => hs && healthSystems.add(hs));
      // Service lines (array)
      ensureArray(rule.service_lines).forEach(sl => sl && serviceLines.add(sl));
      // Label types (array)
      ensureArray(rule.label_types).forEach(lt => lt && labelTypes.add(lt));
      // Enrichment level
      if (rule.enrichment_level != null) enrichmentLevels.add(rule.enrichment_level);
    });

    return {
      healthSystems: [...healthSystems].sort(),
      serviceLines: [...serviceLines].sort(),
      labelTypes: [...labelTypes].sort(),
      enrichmentLevels: [...enrichmentLevels].sort((a, b) => a - b)
    };
  }, [rules]);

  // Apply filters to rules
  const filteredRules = useMemo(() => {
    if (!rules) return [];

    return rules.filter(rule => {
      // Search term filter
      if (searchTerm) {
        const lower = searchTerm.toLowerCase();
        if (!rule.rule_id.toLowerCase().includes(lower)) return false;
      }

      // Health system filter
      if (filters.healthSystem) {
        if (!ensureArray(rule.health_systems).includes(filters.healthSystem)) return false;
      }

      // Service line filter
      if (filters.serviceLine) {
        if (!ensureArray(rule.service_lines).includes(filters.serviceLine)) return false;
      }

      // Label types filter (must include ALL selected)
      if (filters.labelTypes.length > 0) {
        const ruleLabelTypes = ensureArray(rule.label_types);
        const hasAll = filters.labelTypes.every(lt => ruleLabelTypes.includes(lt));
        if (!hasAll) return false;
      }

      // Enrichment level filter
      if (filters.enrichmentLevel !== '') {
        if (rule.enrichment_level !== Number(filters.enrichmentLevel)) return false;
      }

      // Case level evaluation filter
      if (filters.caseLevelEvaluation !== '') {
        const expected = filters.caseLevelEvaluation === 'true';
        if (rule.case_level_evaluation !== expected) return false;
      }

      return true;
    });
  }, [rules, searchTerm, filters]);

  // Toggle label type filter
  const toggleLabelType = (lt) => {
    setFilters(prev => ({
      ...prev,
      labelTypes: prev.labelTypes.includes(lt)
        ? prev.labelTypes.filter(x => x !== lt)
        : [...prev.labelTypes, lt]
    }));
  };

  // Clear all filters
  const clearFilters = () => {
    setSearchTerm('');
    setFilters({
      healthSystem: '',
      serviceLine: '',
      labelTypes: [],
      enrichmentLevel: '',
      caseLevelEvaluation: ''
    });
  };

  // Check if any filter is active
  const hasActiveFilters = searchTerm || 
    filters.healthSystem || 
    filters.serviceLine || 
    filters.labelTypes.length > 0 || 
    filters.enrichmentLevel !== '' ||
    filters.caseLevelEvaluation !== '';

  const handleSelect = (ruleId) => {
    onSelectRule(ruleId);
    onHide();
  };

  return (
    <Modal 
      show={show} 
      onHide={onHide} 
      size="lg" 
      centered
      className="rule-browse-modal"
      contentClassName="border"
      style={{ '--bs-modal-border-radius': '8px' }}
    >
      <Modal.Header 
        closeButton 
        style={{ 
          height: '42px', 
          minHeight: '42px', 
          padding: '0 12px',
          backgroundColor: 'rgba(151, 61, 218, 0.06)',
          borderBottom: '1px solid rgba(151, 61, 218, 0.15)'
        }}
      >
        <Modal.Title 
          className="d-flex align-items-center gap-2"
          style={{ fontSize: '0.9rem', fontWeight: 600, color: '#212529' }}
        >
          <span>Browse Rule IDs</span>
          {/* Count badge - DataFlowBadge style */}
          <div 
            className="d-flex align-items-stretch"
            style={{ 
              height: '24px',
              border: '1px solid #dee2e6',
              borderRadius: '6px',
              overflow: 'hidden',
              fontSize: '11px',
              backgroundColor: '#fff'
            }}
          >
            <span 
              className="d-flex align-items-center justify-content-center px-2"
              style={{ 
                backgroundColor: '#f8f9fa',
                borderRight: '1px solid #dee2e6',
                color: '#6c757d'
              }}
            >
              <i className="bi bi-funnel" style={{ fontSize: '11px' }}></i>
            </span>
            <span className="d-flex align-items-center gap-1 px-2">
              <span style={{ fontWeight: 600, color: hasActiveFilters ? '#973DDA' : '#212529' }}>
                {filteredRules.length}
              </span>
              <span style={{ color: '#adb5bd' }}>/</span>
              <span style={{ color: '#6c757d' }}>{rules?.length || 0}</span>
            </span>
          </div>
        </Modal.Title>
      </Modal.Header>

      <Modal.Body className="p-0">
        {/* Filter Section */}
        <div className="p-3 border-bottom" style={{ backgroundColor: '#fff' }}>
          {/* Search */}
          <div className="position-relative mb-3">
            <i 
              className="bi bi-search position-absolute top-50 translate-middle-y text-muted" 
              style={{ left: '12px', fontSize: '0.85rem' }} 
            ></i>
            <Form.Control
              type="text"
              placeholder="Search by Rule ID..."
              value={searchTerm}
              onChange={(e) => setSearchTerm(e.target.value)}
              className="ps-5"
              style={{ fontSize: '0.9rem' }}
            />
            {searchTerm && (
              <i 
                className="bi bi-x position-absolute top-50 translate-middle-y text-muted"
                style={{ right: '12px', cursor: 'pointer', fontSize: '1rem' }}
                onClick={() => setSearchTerm('')}
              ></i>
            )}
          </div>

          {/* Filter Row 1: Health System & Service Line */}
          <Row className="g-2 mb-2">
            <Col md={6}>
              <Form.Group>
                <Form.Label className="text-uppercase text-muted mb-1" style={{ fontSize: '0.65rem' }}>
                  Health System
                </Form.Label>
                <Form.Select
                  size="sm"
                  value={filters.healthSystem}
                  onChange={(e) => setFilters(prev => ({ ...prev, healthSystem: e.target.value }))}
                  style={{ fontSize: '0.85rem' }}
                >
                  <option value="">All Health Systems</option>
                  {filterOptions.healthSystems?.map(hs => (
                    <option key={hs} value={hs}>{hs}</option>
                  ))}
                </Form.Select>
              </Form.Group>
            </Col>
            <Col md={6}>
              <Form.Group>
                <Form.Label className="text-uppercase text-muted mb-1" style={{ fontSize: '0.65rem' }}>
                  Service Line
                </Form.Label>
                <Form.Select
                  size="sm"
                  value={filters.serviceLine}
                  onChange={(e) => setFilters(prev => ({ ...prev, serviceLine: e.target.value }))}
                  style={{ fontSize: '0.85rem' }}
                >
                  <option value="">All Service Lines</option>
                  {filterOptions.serviceLines?.map(sl => (
                    <option key={sl} value={sl}>{sl}</option>
                  ))}
                </Form.Select>
              </Form.Group>
            </Col>
          </Row>

          {/* Filter Row 2: Enrichment Level & Case Level Eval */}
          <Row className="g-2 mb-3">
            <Col md={6}>
              <Form.Group>
                <Form.Label className="text-uppercase text-muted mb-1" style={{ fontSize: '0.65rem' }}>
                  Enrichment Level
                </Form.Label>
                <Form.Select
                  size="sm"
                  value={filters.enrichmentLevel}
                  onChange={(e) => setFilters(prev => ({ ...prev, enrichmentLevel: e.target.value }))}
                  style={{ fontSize: '0.85rem' }}
                >
                  <option value="">All Levels</option>
                  {filterOptions.enrichmentLevels?.map(lvl => (
                    <option key={lvl} value={lvl}>Level {lvl}</option>
                  ))}
                </Form.Select>
              </Form.Group>
            </Col>
            <Col md={6}>
              <Form.Group>
                <Form.Label className="text-uppercase text-muted mb-1" style={{ fontSize: '0.65rem' }}>
                  Case-Level Evaluation
                </Form.Label>
                <Form.Select
                  size="sm"
                  value={filters.caseLevelEvaluation}
                  onChange={(e) => setFilters(prev => ({ ...prev, caseLevelEvaluation: e.target.value }))}
                  style={{ fontSize: '0.85rem' }}
                >
                  <option value="">All</option>
                  <option value="true">Enabled</option>
                  <option value="false">Disabled</option>
                </Form.Select>
              </Form.Group>
            </Col>
          </Row>

          {/* Label Types Toggle Buttons */}
          <div>
            <Form.Label className="text-uppercase text-muted mb-1 d-block" style={{ fontSize: '0.65rem' }}>
              Label Types
            </Form.Label>
            <div className="d-flex flex-wrap gap-1">
              {filterOptions.labelTypes?.map(lt => (
                <Badge
                  key={lt}
                  bg={filters.labelTypes.includes(lt) ? 'primary' : 'light'}
                  text={filters.labelTypes.includes(lt) ? 'white' : 'dark'}
                  className="px-2 py-1 cursor-pointer border"
                  style={{ cursor: 'pointer', fontSize: '0.75rem' }}
                  onClick={() => toggleLabelType(lt)}
                >
                  {lt}
                </Badge>
              ))}
            </div>
          </div>

          {/* Clear Filters Button */}
          {hasActiveFilters && (
            <div className="mt-3 text-end">
              <Button 
                variant="outline-secondary" 
                size="sm"
                onClick={clearFilters}
                className="d-inline-flex align-items-center gap-1"
              >
                <i className="bi bi-x" style={{ fontSize: '0.9rem' }}></i>
                Clear Filters
              </Button>
            </div>
          )}
        </div>

        {/* Results List */}
        <div style={{ maxHeight: '400px', overflowY: 'auto' }}>
          {isLoading ? (
            <div className="p-5 text-center">
              <Spinner animation="border" variant="primary" />
              <div className="text-muted mt-2">Loading rules...</div>
            </div>
          ) : filteredRules.length === 0 ? (
            <div className="p-5 text-center text-muted">
              <i className="bi bi-funnel mb-2 opacity-50 d-block" style={{ fontSize: '2rem' }}></i>
              <div>No rules match your filters</div>
              {hasActiveFilters && (
                <Button 
                  variant="link" 
                  size="sm" 
                  onClick={clearFilters}
                  className="mt-2"
                >
                  Clear all filters
                </Button>
              )}
            </div>
          ) : (
            <ListGroup variant="flush">
              {filteredRules.map(rule => (
                <ListGroup.Item
                  key={rule.rule_id}
                  action
                  active={rule.rule_id === selectedRuleId}
                  onClick={() => handleSelect(rule.rule_id)}
                  className="py-2 px-3 border-0"
                  style={{ 
                    borderBottom: '1px solid #f0f0f0',
                    transition: 'background-color 0.15s ease'
                  }}
                >
                  {/* Row 1: Rule ID + Pills + Case Count */}
                  <div className="d-flex align-items-center justify-content-between mb-1">
                    <div className="d-flex align-items-center gap-2 flex-wrap">
                      <span className="fw-semibold" style={{ fontSize: '0.85rem', color: '#212529' }}>
                        {rule.rule_id}
                      </span>
                      {/* Health System - subtle lilac */}
                      {ensureArray(rule.health_systems).map(hs => (
                        <span 
                          key={hs} 
                          className="px-2 rounded-pill"
                          style={{ 
                            fontSize: '0.65rem', 
                            fontWeight: 500,
                            backgroundColor: 'rgba(151, 61, 218, 0.1)',
                            color: '#973DDA'
                          }}
                        >
                          {hs}
                        </span>
                      ))}
                      {/* Service Line - subtle neutral */}
                      {ensureArray(rule.service_lines).map(sl => (
                        <span 
                          key={sl} 
                          className="px-2 rounded-pill"
                          style={{ 
                            fontSize: '0.65rem', 
                            fontWeight: 500,
                            backgroundColor: 'rgba(0, 0, 0, 0.05)',
                            color: '#666'
                          }}
                        >
                          {sl}
                        </span>
                      ))}
                    </div>
                    <div className="d-flex align-items-center gap-2">
                      <span className="fw-bold" style={{ fontSize: '0.9rem', color: '#973DDA' }}>
                        {rule.case_count?.toLocaleString()}
                      </span>
                      <span className="text-muted" style={{ fontSize: '0.6rem' }}>cases</span>
                      {rule.rule_id === selectedRuleId && (
                        <i className="bi bi-check-circle-fill" style={{ fontSize: '0.75rem', color: '#973DDA' }}></i>
                      )}
                    </div>
                  </div>

                  {/* Row 2: Label types as subtle text + Enrichment */}
                  {(ensureArray(rule.label_types).length > 0 || rule.enrichment_level != null) && (
                    <div className="text-muted" style={{ fontSize: '0.7rem' }}>
                      {ensureArray(rule.label_types).join(' · ')}
                      {ensureArray(rule.label_types).length > 0 && rule.enrichment_level != null && ' · '}
                      {rule.enrichment_level != null && (
                        <span style={{ color: '#973DDA', fontWeight: 500 }}>L{rule.enrichment_level}</span>
                      )}
                    </div>
                  )}
                </ListGroup.Item>
              ))}
            </ListGroup>
          )}
        </div>
      </Modal.Body>

      <Modal.Footer className="border-top py-2" style={{ backgroundColor: '#fff' }}>
        <div className="text-muted" style={{ fontSize: '0.75rem' }}>
          Showing {filteredRules.length} of {rules?.length || 0} rule IDs
        </div>
        <Button 
          variant="outline-secondary" 
          size="sm" 
          onClick={onHide}
          style={{ fontSize: '0.8rem' }}
        >
          Close
        </Button>
      </Modal.Footer>
    </Modal>
  );
};

export default RuleBrowseModal;


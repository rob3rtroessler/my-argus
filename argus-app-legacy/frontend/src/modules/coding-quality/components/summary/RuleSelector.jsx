import React, { useState, useMemo } from 'react';
import { Form, Spinner, ListGroup, Button } from 'react-bootstrap';
import RuleBrowseModal from './RuleBrowseModal';

const RuleSelector = ({ 
  rules = [], 
  selectedRuleId, 
  onSelectRule,
  isLoading 
}) => {
  const [searchTerm, setSearchTerm] = useState('');
  const [isFocused, setIsFocused] = useState(false);
  const [showBrowseModal, setShowBrowseModal] = useState(false);

  // Filter Rules based on Search
  const filteredRules = useMemo(() => {
      if (!searchTerm) return [];
      const lower = searchTerm.toLowerCase();
      return rules.filter(r => 
          r.rule_id.toLowerCase().includes(lower)
      ).slice(0, 20); // Limit results for performance
  }, [rules, searchTerm]);

  const handleSelect = (ruleId) => {
      onSelectRule(ruleId);
      setSearchTerm(''); // Clear search on select
      setIsFocused(false);
  };

  return (
    <div className="position-relative">
        <Form.Group className="m-0">
            <div className="d-flex justify-content-between align-items-center mb-1">
              {selectedRuleId ? (
                <Form.Label className="text-uppercase text-muted small m-0" style={{ fontSize: '0.65rem', letterSpacing: '0.5px' }}>
                    Rule ID
                </Form.Label>
              ) : (
                <Form.Label className="text-muted small m-0 fst-italic" style={{ fontSize: '0.75rem' }}>
                    Select a Rule ID
                </Form.Label>
              )}
              <Button
                variant="link"
                size="sm"
                className="p-0 text-muted d-flex align-items-center gap-1"
                style={{ fontSize: '0.7rem', textDecoration: 'none' }}
                onClick={() => setShowBrowseModal(true)}
              >
                <i className="bi bi-folder2-open" style={{ fontSize: '0.75rem' }}></i>
                Browse
              </Button>
            </div>
            <Form.Control
                type="text"
                placeholder={selectedRuleId || "Search..."}
                value={searchTerm}
                onChange={(e) => setSearchTerm(e.target.value)}
                onFocus={() => setIsFocused(true)}
                onBlur={() => setTimeout(() => setIsFocused(false), 200)} 
                className="form-control shadow-none border"
                style={{ 
                    fontSize: '0.85rem', 
                    backgroundColor: isFocused ? '#fff' : '#f8f9fa',
                    borderColor: isFocused ? 'var(--cmx-purple)' : '#dee2e6'
                }}
            />
            {isLoading && (
                <div className="position-absolute top-50 end-0 translate-middle-y me-2 pt-3">
                    <Spinner size="sm" animation="border" variant="primary" style={{width: '0.8rem', height: '0.8rem'}} />
                </div>
            )}
        </Form.Group>

        {/* Autocomplete Dropdown */}
        {isFocused && searchTerm && (
            <div 
                className="position-absolute w-100 bg-white shadow-sm rounded mt-1 overflow-auto border" 
                style={{ zIndex: 1050, maxHeight: '300px' }}
            >
                 <ListGroup variant="flush">
                    {filteredRules.length === 0 ? (
                        <div className="p-2 text-muted small text-center">No rules found</div>
                    ) : (
                        filteredRules.map(rule => (
                            <ListGroup.Item 
                                key={rule.rule_id}
                                action
                                onClick={() => handleSelect(rule.rule_id)}
                                className="py-2 px-3 small border-bottom"
                            >
                                <div className="fw-bold text-dark" style={{fontSize: '0.8rem'}}>{rule.rule_id}</div>
                                <div className="text-muted" style={{fontSize: '0.7rem'}}>
                                    {rule.case_count} cases
                                </div>
                            </ListGroup.Item>
                        ))
                    )}
                 </ListGroup>
            </div>
        )}

        {/* Browse Modal */}
        <RuleBrowseModal
          show={showBrowseModal}
          onHide={() => setShowBrowseModal(false)}
          rules={rules}
          selectedRuleId={selectedRuleId}
          onSelectRule={handleSelect}
          isLoading={isLoading}
        />
    </div>
  );
};

export default RuleSelector;

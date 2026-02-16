import React, { useState, useRef, useEffect, useMemo } from 'react';
import { Dropdown, Form, Button } from 'react-bootstrap';
// useRef still needed for FilterRow autocomplete

// Field definitions with their data extraction logic
const FIELDS = [
    { value: 'cpt', label: 'CPT', type: 'code' },
    { value: 'icd', label: 'ICD', type: 'code' },
    { value: 'modifier', label: 'MOD', type: 'code' },
    { value: 'assessment_semantic', label: 'Assessment', type: 'category' },
    { value: 'assessment_detailed', label: 'Category', type: 'category' }
];

// Operators based on field type
const CODE_OPERATORS = [
    { value: 'is_in', label: 'is in' },
    { value: 'is_not_in', label: 'is not in' },
    { value: 'is_exactly', label: 'is exactly' }
];

const CATEGORY_OPERATORS = [
    { value: 'equals', label: 'is' },
    { value: 'not_equals', label: 'is not' }
];

// Semantic assessment mapping
const SEMANTIC_ASSESSMENTS = [
    { value: 'TP', label: 'TP (True Positive)' },
    { value: 'FN', label: 'FN (False Negative)' },
    { value: 'FP', label: 'FP (False Positive)' }
];

// Compact filter row with autocomplete
const FilterRow = ({ filter, index, onChange, onRemove, availableValues, isOnly }) => {
    const [inputValue, setInputValue] = useState(filter.value || '');
    const [showSuggestions, setShowSuggestions] = useState(false);
    const [highlightedIndex, setHighlightedIndex] = useState(-1);
    const inputRef = useRef(null);
    const suggestionsRef = useRef(null);
    
    const fieldConfig = FIELDS.find(f => f.value === filter.field);
    const operators = fieldConfig?.type === 'category' ? CATEGORY_OPERATORS : CODE_OPERATORS;
    
    // Get available values for the current field
    const fieldValues = useMemo(() => {
        if (filter.field === 'assessment_semantic') {
            return SEMANTIC_ASSESSMENTS.map(a => a.value);
        }
        return availableValues?.[filter.field] || [];
    }, [filter.field, availableValues]);
    
    // Filter suggestions based on input
    const suggestions = useMemo(() => {
        if (!inputValue.trim()) return fieldValues.slice(0, 20);
        const lower = inputValue.toLowerCase();
        return fieldValues
            .filter(v => v.toLowerCase().includes(lower))
            .slice(0, 15);
    }, [inputValue, fieldValues]);
    
    const handleInputChange = (e) => {
        setInputValue(e.target.value);
        setShowSuggestions(true);
        setHighlightedIndex(-1);
    };
    
    const handleSelectValue = (value) => {
        setInputValue(value);
        onChange(index, { ...filter, value });
        setShowSuggestions(false);
    };
    
    const handleInputBlur = () => {
        // Delay to allow click on suggestion
        setTimeout(() => {
            setShowSuggestions(false);
            if (inputValue !== filter.value) {
                onChange(index, { ...filter, value: inputValue });
            }
        }, 150);
    };
    
    const handleKeyDown = (e) => {
        if (!showSuggestions || suggestions.length === 0) return;
        
        if (e.key === 'ArrowDown') {
            e.preventDefault();
            setHighlightedIndex(prev => Math.min(prev + 1, suggestions.length - 1));
        } else if (e.key === 'ArrowUp') {
            e.preventDefault();
            setHighlightedIndex(prev => Math.max(prev - 1, 0));
        } else if (e.key === 'Enter' && highlightedIndex >= 0) {
            e.preventDefault();
            handleSelectValue(suggestions[highlightedIndex]);
        } else if (e.key === 'Escape') {
            setShowSuggestions(false);
        }
    };
    
    // Sync input value with filter value
    useEffect(() => {
        setInputValue(filter.value || '');
    }, [filter.value]);

    return (
        <div className="d-flex align-items-center gap-1 mb-2" style={{ fontSize: '11px' }}>
            {/* Value Input with Autocomplete */}
            <div className="position-relative" style={{ flex: 1, minWidth: '90px' }}>
                <Form.Control
                    ref={inputRef}
                    size="sm"
                    type="text"
                    placeholder="Value..."
                    value={inputValue}
                    onChange={handleInputChange}
                    onFocus={() => setShowSuggestions(true)}
                    onBlur={handleInputBlur}
                    onKeyDown={handleKeyDown}
                    style={{ fontSize: '11px', padding: '4px 8px' }}
                    autoComplete="off"
                />
                {showSuggestions && suggestions.length > 0 && (
                    <div 
                        ref={suggestionsRef}
                        className="position-absolute bg-white border rounded shadow-sm"
                        style={{ 
                            top: '100%', 
                            left: 0, 
                            right: 0, 
                            maxHeight: '150px', 
                            overflowY: 'auto',
                            zIndex: 1050,
                            fontSize: '10px'
                        }}
                    >
                        {suggestions.map((val, i) => (
                            <div
                                key={val}
                                className={`px-2 py-1 cursor-pointer ${i === highlightedIndex ? 'bg-primary text-white' : 'hover-bg-light'}`}
                                style={{ cursor: 'pointer' }}
                                onMouseDown={() => handleSelectValue(val)}
                                onMouseEnter={() => setHighlightedIndex(i)}
                            >
                                {val}
                            </div>
                        ))}
                    </div>
                )}
            </div>
            
            {/* Operator */}
            <Form.Select 
                size="sm" 
                value={filter.operator}
                onChange={(e) => onChange(index, { ...filter, operator: e.target.value })}
                style={{ width: '75px', fontSize: '10px', padding: '4px 4px' }}
            >
                {operators.map(o => <option key={o.value} value={o.value}>{o.label}</option>)}
            </Form.Select>
            
            {/* Field */}
            <Form.Select 
                size="sm" 
                value={filter.field}
                onChange={(e) => {
                    const newField = e.target.value;
                    const newFieldConfig = FIELDS.find(f => f.value === newField);
                    const newOperators = newFieldConfig?.type === 'category' ? CATEGORY_OPERATORS : CODE_OPERATORS;
                    onChange(index, { 
                        ...filter, 
                        field: newField, 
                        operator: newOperators[0].value,
                        value: '' // Clear value when field changes
                    });
                    setInputValue('');
                }}
                style={{ width: '85px', fontSize: '10px', padding: '4px 4px' }}
            >
                {FIELDS.map(f => <option key={f.value} value={f.value}>{f.label}</option>)}
            </Form.Select>
            
            {/* Remove Button */}
            {!isOnly && (
                <button 
                    type="button"
                    className="btn btn-link btn-sm p-0 text-muted"
                    onClick={() => onRemove(index)}
                    style={{ fontSize: '12px', lineHeight: 1, width: '16px' }}
                >
                    <i className="bi bi-x"></i>
                </button>
            )}
        </div>
    );
};

const createEmptyFilter = () => ({ value: '', operator: 'is_in', field: 'cpt' });

const TileFilterDropdown = ({ filters = [], onFiltersChange, onApply, onClear, availableValues = {} }) => {
    const [show, setShow] = useState(false);
    const [localFilters, setLocalFilters] = useState(
        filters.length > 0 ? filters : [createEmptyFilter()]
    );
    
    useEffect(() => {
        if (filters.length > 0) {
            setLocalFilters(filters);
        } else {
            setLocalFilters([createEmptyFilter()]);
        }
    }, [filters]);
    
    const handleChange = (index, updated) => {
        const next = [...localFilters];
        next[index] = updated;
        setLocalFilters(next);
    };
    
    const handleAdd = () => setLocalFilters([...localFilters, createEmptyFilter()]);
    
    const handleRemove = (index) => {
        const next = localFilters.filter((_, i) => i !== index);
        setLocalFilters(next.length > 0 ? next : [createEmptyFilter()]);
    };
    
    const handleApply = () => {
        const valid = localFilters.filter(f => f.value.trim());
        onFiltersChange?.(valid);
        onApply?.(valid);
        setShow(false);
    };
    
    const handleClear = () => {
        setLocalFilters([createEmptyFilter()]);
        onFiltersChange?.([]);
        onClear?.();
        setShow(false);
    };
    
    const hasActive = filters.length > 0 && filters.some(f => f.value.trim());
    const hasLocalChanges = localFilters.some(f => f.value.trim());
    
    return (
        <Dropdown show={show} onToggle={setShow} align="end">
            <Dropdown.Toggle 
                as="div" 
                bsPrefix="custom-dropdown-toggle" 
                className="p-0 border-0 bg-transparent"
            >
                <button
                    type="button"
                    className={`btn-icon-border ${show ? 'bg-light text-primary border-primary' : ''}`}
                    onClick={() => setShow(!show)}
                    title={hasActive ? `${filters.length} filter(s) active` : 'Add filters'}
                    style={{
                        position: 'relative',
                        background: hasActive && !show ? '#e8dff5' : undefined,
                        borderColor: hasActive ? '#973DDA' : undefined
                    }}
                >
                    <i 
                        className={`bi bi-funnel${hasActive ? '-fill' : ''}`}
                        style={{ color: hasActive ? '#973DDA' : undefined }}
                    />
                    {hasActive && (
                        <span 
                            className="position-absolute"
                            style={{ 
                                top: '-5px', 
                                right: '-5px', 
                                width: '12px',
                                height: '12px',
                                color: '#973DDA',
                                background: '#fff',
                                border: '1.5px solid #973DDA',
                                borderRadius: '50%',
                                display: 'grid',
                                placeItems: 'center',
                                fontSize: '7px',
                                fontWeight: '700',
                                fontFamily: 'system-ui, -apple-system, sans-serif',
                                lineHeight: 1
                            }}
                        >
                            {filters.length}
                        </span>
                    )}
                </button>
            </Dropdown.Toggle>

            <Dropdown.Menu 
                className="p-0 border-0 shadow" 
                style={{ minWidth: '320px', background: 'transparent' }}
            >
                <div 
                    className="bg-white p-3"
                    style={{ 
                        border: '1px solid #e9ecef',
                        borderRadius: '6px',
                    }}
                >
                    {/* Filter Section */}
                    <div className="mb-2">
                        <div 
                            className="text-uppercase fw-bold mb-2" 
                            style={{ fontSize: '0.6rem', letterSpacing: '0.5px', color: '#973DDA' }}
                        >
                            Filters {hasActive && <span style={{ color: '#6c757d' }}>({filters.length} active)</span>}
                        </div>
                        
                        {/* Filter Rows */}
                        {localFilters.map((filter, i) => (
                            <FilterRow
                                key={i}
                                filter={filter}
                                index={i}
                                onChange={handleChange}
                                onRemove={handleRemove}
                                availableValues={availableValues}
                                isOnly={localFilters.length === 1}
                            />
                        ))}
                        
                        {/* Add Button */}
                        <button 
                            type="button"
                            className="btn btn-link btn-sm p-0"
                            onClick={handleAdd}
                            style={{ fontSize: '0.7rem', color: '#973DDA', textDecoration: 'none' }}
                        >
                            <i className="bi bi-plus me-1"></i>Add filter
                        </button>
                    </div>

                    <hr className="my-2" style={{ borderColor: '#e9ecef' }} />
                    
                    {/* Footer */}
                    <div className="d-flex justify-content-between align-items-center">
                        <span className="text-muted fst-italic" style={{ fontSize: '0.6rem' }}>
                            All filters must match
                        </span>
                        <div className="d-flex gap-2">
                            <Button 
                                variant="link" 
                                size="sm" 
                                className="p-0"
                                onClick={handleClear}
                                disabled={!hasActive && !hasLocalChanges}
                                style={{ fontSize: '0.7rem', color: '#6c757d', textDecoration: 'none' }}
                            >
                                Clear
                            </Button>
                            <Button 
                                size="sm"
                                onClick={handleApply}
                                style={{ 
                                    fontSize: '0.7rem', 
                                    padding: '4px 12px',
                                    backgroundColor: '#973DDA',
                                    borderColor: '#973DDA'
                                }}
                            >
                                Apply
                            </Button>
                        </div>
                    </div>
                </div>
            </Dropdown.Menu>
        </Dropdown>
    );
};

export default TileFilterDropdown;

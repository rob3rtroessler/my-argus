import React from 'react';

/**
 * BucketFilter
 * 
 * Filter bar for selecting which buckets to show in the calendar.
 * Shows bucket chips with colors, allows multi-select.
 */
const BucketFilter = ({ buckets, selectedBuckets, onToggleBucket, onSelectAll, onClearAll }) => {
  const allSelected = selectedBuckets.length === buckets.length;
  const noneSelected = selectedBuckets.length === 0;

  return (
    <div className="bucket-filter d-flex align-items-center gap-2 flex-wrap">
      <span className="text-muted small me-2">
        <i className="bi bi-funnel me-1"></i>
        Buckets:
      </span>
      
      {buckets.map(bucket => {
        const isSelected = selectedBuckets.includes(bucket.id);
        return (
          <button
            key={bucket.id}
            className={`btn btn-sm bucket-chip ${isSelected ? 'active' : ''}`}
            style={{
              '--bucket-color': bucket.color,
              backgroundColor: isSelected ? bucket.color : 'transparent',
              color: isSelected ? 'white' : bucket.color,
              borderColor: bucket.color,
            }}
            onClick={() => onToggleBucket(bucket.id)}
          >
            <i className={`${bucket.icon} me-1`}></i>
            {bucket.name}
            {bucket.shared && <i className="bi bi-people-fill ms-1" style={{ fontSize: '0.7em' }}></i>}
          </button>
        );
      })}

      <div className="ms-auto d-flex gap-1">
        <button
          className="btn btn-sm btn-outline-secondary"
          onClick={onSelectAll}
          disabled={allSelected}
        >
          All
        </button>
        <button
          className="btn btn-sm btn-outline-secondary"
          onClick={onClearAll}
          disabled={noneSelected}
        >
          None
        </button>
      </div>
    </div>
  );
};

export default BucketFilter;

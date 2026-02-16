/**
 * TileLoader - Centralized loading animation for tiles
 * 
 * A subtle, centered loading indicator for use within tiles.
 * Always horizontally and vertically centered.
 * 
 * Props:
 *   text     - Loading text (default: 'Loading...')
 *   size     - 'sm' | 'md' | 'lg' (default: 'md')
 *   showText - Whether to show text (default: true)
 * 
 * Usage:
 *   <TileLoader />
 *   <TileLoader text="Loading tasks..." />
 *   <TileLoader size="sm" showText={false} />
 */
import React from 'react';

const TileLoader = ({ 
  text = 'Loading...', 
  size = 'md',
  showText = true,
}) => {
  return (
    <div className={`tile-loader tile-loader--${size}`}>
      <div className="tile-loader__spinner">
        <div className="tile-loader__spinner-ring"></div>
        <div className="tile-loader__spinner-ring"></div>
      </div>
      {showText && <span className="tile-loader__text">{text}</span>}
    </div>
  );
};

export default TileLoader;

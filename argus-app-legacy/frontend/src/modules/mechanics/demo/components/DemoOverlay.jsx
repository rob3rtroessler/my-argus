// Demo Overlay - Renders annotations (text boxes, arrows, etc.) over the dashboard
import React, { useState, useEffect } from 'react';
import { useDemo } from '../context/DemoContext';

const DemoOverlay = () => {
  const { currentSlide, currentStep, isPlaying } = useDemo();

  if (!isPlaying || !currentSlide) return null;

  // If showAllAnnotations is true, show all; otherwise show up to current step
  const visibleAnnotations = currentSlide.showAllAnnotations 
    ? (currentSlide.annotations || [])
    : (currentSlide.annotations?.slice(0, currentStep) || []);

  return (
    <div 
      className="demo-overlay"
      style={{
        position: 'fixed',
        top: 0,
        left: 0,
        right: 0,
        bottom: 0,
        pointerEvents: 'none', // Allow clicks through to dashboard
        zIndex: 1000,
      }}
    >
      {/* Render annotations */}
      {visibleAnnotations.map((annotation, index) => {
        if (annotation.type === 'text' || annotation.type === 'text-box') {
          return (
            <TextAnnotation 
              key={`${annotation.id || index}`}
              annotation={annotation} 
            />
          );
        }
        return null;
      })}
    </div>
  );
};

// Text Annotation Component (with optional arrow to target)
const TextAnnotation = ({ annotation }) => {
  const { text, content, position, style = {}, target, connectionPoint = 'right' } = annotation;
  const [targetPos, setTargetPos] = useState(null);
  const [arrowStart, setArrowStart] = useState(null);
  const textRef = React.useRef(null);

  const textContent = text || content;

  // Track target position (handle both coordinate and element-based)
  useEffect(() => {
    if (!target) return;

    const updateTargetPos = () => {
      // Check if target is coordinate-based (object with x, y) or element-based (string selector)
      if (typeof target === 'object' && target.x !== undefined) {
        // Coordinate-based target (percentage)
        setTargetPos({
          x: (target.x / 100) * window.innerWidth,
          y: (target.y / 100) * window.innerHeight
        });
      } else {
        // Legacy element-based target
        const element = document.querySelector(target);
        if (element) {
          const rect = element.getBoundingClientRect();
          setTargetPos({
            x: rect.left + rect.width / 2,
            y: rect.top + rect.height / 2
          });
        }
      }
    };

    updateTargetPos();
    window.addEventListener('resize', updateTargetPos);
    window.addEventListener('scroll', updateTargetPos);

    return () => {
      window.removeEventListener('resize', updateTargetPos);
      window.removeEventListener('scroll', updateTargetPos);
    };
  }, [target]);

  // Calculate arrow start position based on connection point
  useEffect(() => {
    if (!target || !textRef.current) return;

    const updateArrowStart = () => {
      const rect = textRef.current.getBoundingClientRect();
      let x, y;
      
      switch(connectionPoint) {
        case 'top':
          x = rect.left + rect.width / 2;
          y = rect.top;
          break;
        case 'bottom':
          x = rect.left + rect.width / 2;
          y = rect.bottom;
          break;
        case 'left':
          x = rect.left;
          y = rect.top + rect.height / 2;
          break;
        case 'right':
        default:
          x = rect.right;
          y = rect.top + rect.height / 2;
          break;
      }
      
      setArrowStart({ x, y });
    };

    updateArrowStart();
    window.addEventListener('resize', updateArrowStart);
    window.addEventListener('scroll', updateArrowStart);

    return () => {
      window.removeEventListener('resize', updateArrowStart);
      window.removeEventListener('scroll', updateArrowStart);
    };
  }, [target, connectionPoint]);

  // Text box position
  const boxX = position.x;
  const boxY = position.y;

  return (
    <>
      {/* Arrow to target (if target specified) */}
      {target && targetPos && arrowStart && (
        <svg
          style={{
            position: 'fixed',
            top: 0,
            left: 0,
            width: '100%',
            height: '100%',
            pointerEvents: 'none',
            zIndex: 999
          }}
        >
          <defs>
            <marker
              id={`arrowhead-${annotation.id}`}
              markerWidth="10"
              markerHeight="10"
              refX="9"
              refY="3"
              orient="auto"
            >
              <polygon
                points="0 0, 10 3, 0 6"
                fill="var(--cmx-purple)"
              />
            </marker>
          </defs>
          <line
            x1={arrowStart.x}
            y1={arrowStart.y}
            x2={targetPos.x}
            y2={targetPos.y}
            stroke="var(--cmx-purple)"
            strokeWidth="2"
            markerEnd={`url(#arrowhead-${annotation.id})`}
          />
        </svg>
      )}

      {/* Text box */}
      <div 
        ref={textRef}
        className="demo-text-annotation"
        style={{
          position: 'fixed',
          left: `${boxX}%`,
          top: `${boxY}%`,
          transform: 'translate(-50%, -50%)',
          pointerEvents: 'auto',
          ...style
        }}
      >
        {textContent}
      </div>
    </>
  );
};

export default DemoOverlay;

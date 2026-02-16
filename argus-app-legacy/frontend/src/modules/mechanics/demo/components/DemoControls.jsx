// Demo Controls - Integrated into menu bar during demo playback
import React from 'react';
import { useDemo } from '../context/DemoContext';

const DemoControls = () => {
  const { 
    currentSlideIndex, 
    totalSlides, 
    currentStep,
    totalSteps,
    isFirstSlide,
    isFirstStep,
    isLastSlide,
    isLastStep,
    previous,
    next,
    exitDemo 
  } = useDemo();

  const isAtStart = isFirstSlide && isFirstStep;
  const isAtEnd = isLastSlide && isLastStep;

  return (
    <div className="d-flex align-items-center gap-2">
      {/* Previous Button */}
      <button
        className="btn btn-sm btn-outline-secondary"
        onClick={previous}
        disabled={isAtStart}
        title="Previous (← or Backspace)"
        style={{ minWidth: '80px' }}
      >
        <i className="bi bi-chevron-left me-1"></i>
        Previous
      </button>

      {/* Slide Counter */}
      <span 
        className="badge bg-secondary text-white px-3 py-2"
        style={{ fontSize: '14px', fontWeight: '500' }}
      >
        Slide {currentSlideIndex + 1} / {totalSlides}
      </span>

      {/* Next Button */}
      <button
        className="btn btn-sm btn-outline-secondary"
        onClick={next}
        disabled={isAtEnd}
        title="Next (→ or Space)"
        style={{ minWidth: '80px' }}
      >
        Next
        <i className="bi bi-chevron-right ms-1"></i>
      </button>

      {/* Exit Button */}
      <button
        className="btn btn-sm btn-outline-danger ms-2"
        onClick={exitDemo}
        title="Exit demo (ESC)"
      >
        <i className="bi bi-x-lg"></i>
        <span className="ms-1 d-none d-md-inline">Exit</span>
      </button>
    </div>
  );
};

export default DemoControls;

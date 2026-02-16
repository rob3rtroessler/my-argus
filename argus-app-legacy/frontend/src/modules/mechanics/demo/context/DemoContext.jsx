// Demo Context - Manages demo playback state and navigation
import React, { createContext, useContext, useState, useCallback, useEffect } from 'react';

const DemoContext = createContext(null);

export const DemoProvider = ({ children }) => {
  // Core state
  const [isPlaying, setIsPlaying] = useState(false);
  const [currentDemo, setCurrentDemo] = useState(null);
  const [currentSlideIndex, setCurrentSlideIndex] = useState(0);
  const [currentStep, setCurrentStep] = useState(0);

  // Current slide
  const currentSlide = currentDemo?.slides?.[currentSlideIndex] || null;
  const totalSlides = currentDemo?.slides?.length || 0;
  const isFirstSlide = currentSlideIndex === 0;
  const isLastSlide = currentSlideIndex === totalSlides - 1;

  // Steps in current slide (annotations)
  const totalSteps = currentSlide?.annotations?.length || 0;
  const isFirstStep = currentStep === 0;
  const isLastStep = currentStep >= totalSteps;

  // Navigation methods
  const startDemo = useCallback((demoConfig) => {
    setCurrentDemo(demoConfig);
    setCurrentSlideIndex(0);
    setCurrentStep(0);
    setIsPlaying(true);
  }, []);

  const exitDemo = useCallback(() => {
    setIsPlaying(false);
    setCurrentDemo(null);
    setCurrentSlideIndex(0);
    setCurrentStep(0);
  }, []);

  const stopDemo = useCallback(() => {
    setIsPlaying(false);
    setCurrentDemo(null);
    setCurrentSlideIndex(0);
    setCurrentStep(0);
  }, []);

  // Navigate to next step or slide
  const next = useCallback(() => {
    // If slide shows all annotations at once, skip steps and go to next slide
    if (currentSlide?.showAllAnnotations) {
      if (!isLastSlide) {
        setCurrentSlideIndex(prev => prev + 1);
        setCurrentStep(0);
      }
    } else {
      // Sequential mode: go through steps
      if (!isLastStep) {
        // Advance to next annotation step
        setCurrentStep(prev => prev + 1);
      } else if (!isLastSlide) {
        // Move to next slide and reset step
        setCurrentSlideIndex(prev => prev + 1);
        setCurrentStep(0);
      }
    }
  }, [currentSlide, isLastStep, isLastSlide]);

  // Navigate to previous step or slide
  const previous = useCallback(() => {
    // If slide shows all annotations at once, skip steps and go to previous slide
    if (currentSlide?.showAllAnnotations) {
      if (!isFirstSlide) {
        setCurrentSlideIndex(prev => prev - 1);
        setCurrentStep(0);
      }
    } else {
      // Sequential mode: go through steps
      if (!isFirstStep) {
        // Go back one annotation step
        setCurrentStep(prev => prev - 1);
      } else if (!isFirstSlide) {
        // Go to previous slide, start at last step
        setCurrentSlideIndex(prev => prev - 1);
        // Will be set correctly after slide changes
        setCurrentStep(999); // Temp value, will be clamped
      }
    }
  }, [currentSlide, isFirstStep, isFirstSlide]);

  // Legacy methods (for compatibility)
  const nextSlide = useCallback(() => {
    if (!isLastSlide) {
      setCurrentSlideIndex(prev => prev + 1);
      setCurrentStep(0);
    }
  }, [isLastSlide]);

  const prevSlide = useCallback(() => {
    if (!isFirstSlide) {
      setCurrentSlideIndex(prev => prev - 1);
      setCurrentStep(0);
    }
  }, [isFirstSlide]);

  const jumpToSlide = useCallback((index) => {
    if (index >= 0 && index < totalSlides) {
      setCurrentSlideIndex(index);
      setCurrentStep(0);
    }
  }, [totalSlides]);

  // Clamp step to valid range when slide changes
  useEffect(() => {
    if (currentStep > totalSteps) {
      setCurrentStep(totalSteps);
    }
  }, [currentSlideIndex, currentStep, totalSteps]);

  // Keyboard shortcuts
  useEffect(() => {
    if (!isPlaying) return;

    const handleKeyDown = (e) => {
      switch (e.key) {
        case 'ArrowRight':
        case ' ':
          e.preventDefault();
          next();
          break;
        case 'ArrowLeft':
          e.preventDefault();
          previous();
          break;
        case 'Escape':
          e.preventDefault();
          exitDemo();
          break;
        case 'Home':
          e.preventDefault();
          jumpToSlide(0);
          break;
        case 'End':
          e.preventDefault();
          jumpToSlide(totalSlides - 1);
          break;
        default:
          break;
      }
    };

    window.addEventListener('keydown', handleKeyDown);
    return () => window.removeEventListener('keydown', handleKeyDown);
  }, [isPlaying, next, previous, exitDemo, jumpToSlide, totalSlides]);

  const value = {
    // State
    isPlaying,
    currentDemo,
    currentSlide,
    currentSlideIndex,
    totalSlides,
    isFirstSlide,
    isLastSlide,
    
    // Step state
    currentStep,
    totalSteps,
    isFirstStep,
    isLastStep,
    
    // Methods
    startDemo,
    exitDemo,
    stopDemo,
    next,
    previous,
    nextSlide,
    prevSlide,
    jumpToSlide,
  };

  return (
    <DemoContext.Provider value={value}>
      {children}
    </DemoContext.Provider>
  );
};

export const useDemo = () => {
  const context = useContext(DemoContext);
  if (!context) {
    throw new Error('useDemo must be used within DemoProvider');
  }
  return context;
};

export default DemoContext;

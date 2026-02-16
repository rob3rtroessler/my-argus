// Demo Builder Context - Manages visual demo creation
import React, { createContext, useContext, useState, useCallback } from 'react';

const DemoBuilderContext = createContext();

export const useDemoBuilder = () => {
  const context = useContext(DemoBuilderContext);
  if (!context) {
    throw new Error('useDemoBuilder must be used within DemoBuilderProvider');
  }
  return context;
};

export const DemoBuilderProvider = ({ children }) => {
  const [isBuilding, setIsBuilding] = useState(false);
  const [demo, setDemo] = useState(null);
  const [currentSlideIndex, setCurrentSlideIndex] = useState(0);
  const [selectedAnnotation, setSelectedAnnotation] = useState(null);
  const [arrowModeAnnotationId, setArrowModeAnnotationId] = useState(null);
  const [isPreviewing, setIsPreviewing] = useState(false);
  const [showFloatingPanel, setShowFloatingPanel] = useState(true);

  // Start building a new demo
  const startBuilder = useCallback((module, name = 'New Demo') => {
    // Default tile configurations for E/M Analytics
    const defaultEMTiles = [
      { 
        id: 'em_summary',
        layout: { x: 0, y: 0, w: 4, h: 9 }
      },
      { 
        id: 'em_specialty_list',
        layout: { x: 4, y: 0, w: 3, h: 9 }
      },
      { 
        id: 'em_provider_list',
        layout: { x: 0, y: 9, w: 7, h: 8 }
      },
      { 
        id: 'em_explorer',
        layout: { x: 7, y: 0, w: 5, h: 17 }
      }
    ];

    setDemo({
      id: `${module}-${Date.now()}`,
      name,
      description: '',
      module,
      version: '1.0',
      slides: [
        {
          title: 'Slide 1',
          tiles: module === 'em-analytics' ? defaultEMTiles : [],
          annotations: []
        }
      ]
    });
    setCurrentSlideIndex(0);
    setIsBuilding(true);
    setIsPreviewing(false);
    setShowFloatingPanel(true);
  }, []);

  // Load existing demo for editing
  const loadDemoForEditing = useCallback((demoData) => {
    // Convert demo data to builder format
    const builderDemo = {
      ...demoData,
      slides: demoData.slides.map(slide => ({
        ...slide,
        tiles: slide.tiles.map(tile => ({
          id: tile.id,
          layout: tile.position ? {
            x: tile.position.x,
            y: tile.position.y,
            w: tile.position.w,
            h: tile.position.h
          } : tile.layout,
          highlight: tile.highlight
        })),
        annotations: slide.annotations.map((ann, index) => ({
          ...ann,
          id: ann.id || `annotation-${Date.now()}-${index}`
        }))
      }))
    };

    setDemo(builderDemo);
    setCurrentSlideIndex(0);
    setIsBuilding(true);
    setIsPreviewing(false);
    setShowFloatingPanel(true);
  }, []);

  // Exit builder
  const exitBuilder = useCallback(() => {
    setIsBuilding(false);
    setDemo(null);
    setCurrentSlideIndex(0);
    setSelectedAnnotation(null);
    setIsPreviewing(false);
  }, []);

  // Update demo metadata
  const updateMetadata = useCallback((updates) => {
    setDemo(prev => ({ ...prev, ...updates }));
  }, []);

  // Get current slide
  const getCurrentSlide = useCallback(() => {
    if (!demo || currentSlideIndex >= demo.slides.length) return null;
    return demo.slides[currentSlideIndex];
  }, [demo, currentSlideIndex]);

  // Add new slide
  const addSlide = useCallback(() => {
    setDemo(prev => ({
      ...prev,
      slides: [
        ...prev.slides,
        {
          title: `Slide ${prev.slides.length + 1}`,
          tiles: [],
          annotations: []
        }
      ]
    }));
    setCurrentSlideIndex(demo.slides.length); // Switch to new slide
  }, [demo]);

  // Update slide
  const updateSlide = useCallback((index, updates) => {
    setDemo(prev => ({
      ...prev,
      slides: prev.slides.map((slide, i) => 
        i === index ? { ...slide, ...updates } : slide
      )
    }));
  }, []);

  // Delete slide
  const deleteSlide = useCallback((index) => {
    setDemo(prev => {
      const newSlides = prev.slides.filter((_, i) => i !== index);
      // Ensure at least one slide
      if (newSlides.length === 0) {
        newSlides.push({
          title: 'Slide 1',
          tiles: [],
          annotations: []
        });
      }
      return { ...prev, slides: newSlides };
    });
    // Adjust current slide index if needed
    if (currentSlideIndex >= demo.slides.length - 1) {
      setCurrentSlideIndex(Math.max(0, demo.slides.length - 2));
    }
  }, [demo, currentSlideIndex]);

  // Reorder slides
  const reorderSlides = useCallback((fromIndex, toIndex) => {
    setDemo(prev => {
      const newSlides = [...prev.slides];
      const [removed] = newSlides.splice(fromIndex, 1);
      newSlides.splice(toIndex, 0, removed);
      return { ...prev, slides: newSlides };
    });
  }, []);

  // Toggle tile in current slide
  const toggleTile = useCallback((tileId) => {
    const slide = getCurrentSlide();
    if (!slide) return;

    const existingIndex = slide.tiles.findIndex(t => t.id === tileId);
    
    if (existingIndex >= 0) {
      // Remove tile
      updateSlide(currentSlideIndex, {
        tiles: slide.tiles.filter((_, i) => i !== existingIndex)
      });
    } else {
      // Add tile with default highlight (no layout data yet - will be captured on drag/resize)
      updateSlide(currentSlideIndex, {
        tiles: [...slide.tiles, { id: tileId, highlight: true }]
      });
    }
  }, [currentSlideIndex, getCurrentSlide, updateSlide]);

  // Update tile layout (position and size) - called when user drags/resizes
  const updateTileLayout = useCallback((tileId, layout) => {
    const slide = getCurrentSlide();
    if (!slide) return;

    const tileIndex = slide.tiles.findIndex(t => t.id === tileId);
    if (tileIndex < 0) return; // Tile not in slide

    const updatedTiles = [...slide.tiles];
    updatedTiles[tileIndex] = {
      ...updatedTiles[tileIndex],
      layout: layout // { x, y, w, h }
    };

    updateSlide(currentSlideIndex, { tiles: updatedTiles });
  }, [currentSlideIndex, getCurrentSlide, updateSlide]);

  // Save all layouts from grid (called when layout changes)
  const saveLayouts = useCallback((allLayouts) => {
    const slide = getCurrentSlide();
    if (!slide) return;

    // Update each tile with its layout data
    const updatedTiles = slide.tiles.map(tile => {
      // Find layout for this tile in the lg breakpoint
      const layout = allLayouts.lg?.find(l => l.i === tile.id);
      if (layout) {
        return {
          ...tile,
          layout: {
            x: layout.x,
            y: layout.y,
            w: layout.w,
            h: layout.h
          }
        };
      }
      return tile;
    });

    updateSlide(currentSlideIndex, { tiles: updatedTiles });
  }, [currentSlideIndex, getCurrentSlide, updateSlide]);

  // Update tile settings
  const updateTile = useCallback((tileId, updates) => {
    const slide = getCurrentSlide();
    if (!slide) return;

    updateSlide(currentSlideIndex, {
      tiles: slide.tiles.map(t => 
        t.id === tileId ? { ...t, ...updates } : t
      )
    });
  }, [currentSlideIndex, getCurrentSlide, updateSlide]);

  // Add annotation to current slide
  const addAnnotation = useCallback((annotation) => {
    const slide = getCurrentSlide();
    if (!slide) return;

    const newAnnotation = {
      id: `annotation-${Date.now()}`,
      ...annotation
    };

    updateSlide(currentSlideIndex, {
      annotations: [...slide.annotations, newAnnotation]
    });

    return newAnnotation.id;
  }, [currentSlideIndex, getCurrentSlide, updateSlide]);

  // Update annotation
  const updateAnnotation = useCallback((annotationId, updates) => {
    const slide = getCurrentSlide();
    if (!slide) return;

    updateSlide(currentSlideIndex, {
      annotations: slide.annotations.map(a => 
        a.id === annotationId ? { ...a, ...updates } : a
      )
    });
  }, [currentSlideIndex, getCurrentSlide, updateSlide]);

  // Delete annotation
  const deleteAnnotation = useCallback((annotationId) => {
    const slide = getCurrentSlide();
    if (!slide) return;

    updateSlide(currentSlideIndex, {
      annotations: slide.annotations.filter(a => a.id !== annotationId)
    });

    if (selectedAnnotation === annotationId) {
      setSelectedAnnotation(null);
    }
  }, [currentSlideIndex, getCurrentSlide, updateSlide, selectedAnnotation]);

  // Export demo as JSON
  const exportDemo = useCallback(() => {
    if (!demo) return null;

    // Map tile IDs to types for playback compatibility
    const TILE_ID_TO_TYPE = {
      'em_summary': 'EM_SUMMARY',
      'em_specialty_list': 'EM_SPECIALTY_LIST',
      'em_provider_list': 'EM_PROVIDER_LIST',
      'em_explorer': 'EM_EXPLORER',
    };

    // Clean up and format for export
    return {
      ...demo,
      slides: demo.slides.map(slide => {
        const slideData = {
          title: slide.title,
          tiles: slide.tiles.map(tile => {
            // If tile has layout data, format as position
            if (tile.layout) {
              return {
                id: tile.id,
                type: TILE_ID_TO_TYPE[tile.id] || tile.id.toUpperCase(),
                position: {
                  x: tile.layout.x,
                  y: tile.layout.y,
                  w: tile.layout.w,
                  h: tile.layout.h
                },
                highlight: tile.highlight !== false
              };
            }
            // Fallback for tiles without layout
            return {
              id: tile.id,
              type: TILE_ID_TO_TYPE[tile.id] || tile.id.toUpperCase(),
              highlight: tile.highlight !== false
            };
          }),
          annotations: slide.annotations.map(({ id, ...rest }) => rest) // Remove temporary IDs
        };

        // Add showAllAnnotations flag if true
        if (slide.showAllAnnotations) {
          slideData.showAllAnnotations = true;
        }

        return slideData;
      })
    };
  }, [demo]);

  // Save demo to localStorage
  const handleSaveDemo = useCallback(() => {
    if (!demo) return;

    const demoData = exportDemo();
    
    try {
      const storageKey = `demo-${demoData.module}-${demoData.id}`;
      localStorage.setItem(storageKey, JSON.stringify(demoData));
      
      // Update demos index
      const demosIndex = JSON.parse(localStorage.getItem('demos-index') || '[]');
      const existingIndex = demosIndex.findIndex(d => d.id === demoData.id);
      
      if (existingIndex >= 0) {
        // Update existing demo
        demosIndex[existingIndex] = {
          ...demosIndex[existingIndex],
          name: demoData.name,
          description: demoData.description,
          storageKey,
          updatedAt: new Date().toISOString()
        };
        alert(`Demo "${demoData.name}" updated successfully!`);
      } else {
        // Add new demo
        demosIndex.push({
          id: demoData.id,
          name: demoData.name,
          description: demoData.description,
          module: demoData.module,
          storageKey,
          createdAt: new Date().toISOString()
        });
        alert(`Demo "${demoData.name}" saved successfully!`);
      }
      
      localStorage.setItem('demos-index', JSON.stringify(demosIndex));
    } catch (err) {
      console.error('Failed to save demo:', err);
      alert('Failed to save demo. Storage might be full.');
    }
  }, [demo, exportDemo]);

  // Preview demo
  const handlePreview = useCallback(() => {
    setIsPreviewing(prev => !prev);
  }, []);

  // Floating panel toggle
  const toggleFloatingPanel = useCallback(() => {
    setShowFloatingPanel(prev => !prev);
  }, []);

  const value = {
    // State
    isBuilding,
    demo,
    currentSlideIndex,
    currentSlide: getCurrentSlide(),
    selectedAnnotation,
    arrowModeAnnotationId,
    isPreviewing,
    showFloatingPanel,

    // Actions
    startBuilder,
    loadDemoForEditing,
    exitBuilder,
    updateMetadata,
    handleSaveDemo,
    handlePreview,
    
    // Slide management
    addSlide,
    updateSlide,
    deleteSlide,
    reorderSlides,
    setCurrentSlideIndex,

    // Tile management
    toggleTile,
    updateTile,
    updateTileLayout,
    saveLayouts,

    // Annotation management
    addAnnotation,
    updateAnnotation,
    deleteAnnotation,
    setSelectedAnnotation,
    setArrowModeAnnotationId,

    // Export
    exportDemo,
    toggleFloatingPanel
  };

  return (
    <DemoBuilderContext.Provider value={value}>
      {children}
    </DemoBuilderContext.Provider>
  );
};

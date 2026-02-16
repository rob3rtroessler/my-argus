# Demo Mechanic - Interactive Dashboard Storytelling

## Overview

A presentation mode that transforms dashboard configurations into interactive, step-by-step data stories. Users can curate "slides" that progressively build and explain the dashboard while maintaining full interactivity.

---

## Goals

### Primary Goals
1. **Progressive Disclosure**: Introduce dashboard components incrementally, starting simple and building complexity
2. **Contextual Learning**: Provide text annotations, highlights, and explanations at each step
3. **Interactive Storytelling**: Maintain live data and component interactivity throughout the demo
4. **Reusable Framework**: Generic mechanism that works across all modules (E/M Analytics, Quality Report, etc.)
5. **Easy Authoring**: Simple configuration format for creating demo sequences

### Secondary Goals
- Onboarding tool for new users
- Sales/demo presentations with live data
- Training materials embedded in the application
- Feature highlights and walkthroughs

---

## Use Cases

### Use Case 1: E/M Analytics Progressive Build
```
Slide 1: Summary tile (centered, large) + "Start with the big picture"
Slide 2: Add Specialty List (left) + "Drill into specific areas"
Slide 3: Add Explorer (right) + "Visualize patterns"
Slide 4: Add Provider List (bottom) + "Identify individuals"
Slide 5: Trigger specialty selection + "See connections in action"
Slide 6: Final dashboard layout + "Your complete workflow"
```

### Use Case 2: Feature Walkthrough
```
Slide 1: Single tile + highlight data flow badge + "New feature: Track data connections"
Slide 2: Open connections menu + "Configure how tiles interact"
Slide 3: Show data flowing between tiles + "Live updates across the dashboard"
```

### Use Case 3: Onboarding Flow
```
Slide 1: Empty dashboard + "Welcome to Argus"
Slide 2: Add first tile + "Start by adding a tile"
Slide 3: Resize/move tile + "Customize your layout"
Slide 4: Add second tile + "Build your analysis workflow"
```

---

## Core Concepts

### 1. Slide
A single frame in the presentation with:
- **Layout**: Component positions, sizes, z-indexes
- **Annotations**: Text overlays, arrows, highlights
- **Interactions**: Programmatic clicks, filters, or state changes
- **Transitions**: How to animate from previous slide

### 2. Demo Sequence
An ordered collection of slides with:
- **Metadata**: Title, description, module
- **Slides**: Array of slide configurations
- **Initial State**: Starting dashboard state
- **Final State**: Ending dashboard state

### 3. Presentation Controller
UI for navigating the demo:
- Next/Previous buttons
- Progress indicator
- Exit button
- Optional: Auto-advance timer

---

## User Interface

### Entry Point: Demo Button

Located next to "Customize" button in dashboard header:

```
┌──────────────────────────────────────────────────────────┐
│  Argus E/M Analytics                                      │
│                              [Customize] [Demo] [🔍]      │
└──────────────────────────────────────────────────────────┘
```

**On Click:**
- **Create New Demo**: Start demo builder
- **Load Demo**: Select from saved demos
- **Run Demo**: Play existing demo (if available)

---

## Demo Builder Mode

### Builder Interface

```
┌──────────────────────────────────────────────────────────────┐
│  Demo Builder                        [Save] [Preview] [Exit] │
├──────────────────────────────────────────────────────────────┤
│  ┌─────────────┬────────────────────────────────────────┐   │
│  │ Slides      │  Canvas (Live Dashboard)               │   │
│  │             │                                         │   │
│  │ 1. ⭐ Intro │  ┌──────────────────────────────────┐  │   │
│  │ 2. Summary  │  │                                  │  │   │
│  │ 3. + Spec.. │  │     [Summary Tile Preview]       │  │   │
│  │ 4. + Expl.. │  │                                  │  │   │
│  │             │  └──────────────────────────────────┘  │   │
│  │ [+ Add Slide]│                                        │   │
│  │             │  [+ Add Tile]  [+ Add Text Box]        │   │
│  └─────────────┴────────────────────────────────────────┘   │
├──────────────────────────────────────────────────────────────┤
│  Slide Properties                                            │
│  Name: [Intro                           ]                    │
│  Duration: [5s ▼] or [Manual advance ☑]                     │
│  Transition: [Fade ▼]                                        │
└──────────────────────────────────────────────────────────────┘
```

### Building a Slide: Step-by-Step

#### Step 1: Select Module
```
┌─────────────────────────────────────┐
│  Create New Demo                    │
├─────────────────────────────────────┤
│  Select Module:                     │
│  ○ E/M Analytics                    │
│  ○ Quality Report                   │
│  ○ Coding Quality                   │
│  ○ Feedback Loop                    │
│                                     │
│  Demo Name: [___________________]   │
│                                     │
│           [Cancel]  [Create]        │
└─────────────────────────────────────┘
```

#### Step 2: Build Slide 1
```
Canvas (empty initially):
┌─────────────────────────────────────────┐
│                                         │
│    "Click [+ Add Tile] to start"       │
│                                         │
└─────────────────────────────────────────┘

Actions:
• Click [+ Add Tile] → Select tile type → Place/size on canvas
• Click [+ Add Text Box] → Draw box → Enter text
• Click [+ Add Arrow] → Click from → Click to
• Drag tiles to position/resize
```

#### Step 3: Add Tile
```
┌─────────────────────────────────────┐
│  Add Tile to Slide 1                │
├─────────────────────────────────────┤
│  Select Tile Type:                  │
│  ○ E/M Summary                      │
│  ○ E/M Specialty List               │
│  ○ E/M Provider List                │
│  ○ E/M Explorer                     │
│                                     │
│  Initial Position:                  │
│  ◉ Centered                         │
│  ○ Custom                           │
│                                     │
│  Initial Size:                      │
│  ◉ Large (8x6)                      │
│  ○ Medium (6x4)                     │
│  ○ Small (4x3)                      │
│  ○ Custom                           │
│                                     │
│           [Cancel]  [Add]           │
└─────────────────────────────────────┘
```

#### Step 4: Add Text Box
```
Canvas with tile:
┌─────────────────────────────────────────┐
│                                         │
│     ┌─────────────────────┐            │
│     │   [Summary Tile]     │            │
│     └─────────────────────┘            │
│                                         │
│  → Click to place text box              │
└─────────────────────────────────────────┘

After clicking:
┌─────────────────────────────────────────┐
│  ┌────────────────────────────┐         │
│  │ Start with the big picture │ ← Edit  │
│  └────────────────────────────┘         │
│     ┌─────────────────────┐            │
│     │   [Summary Tile]     │            │
│     └─────────────────────┘            │
└─────────────────────────────────────────┘

Text Box Editor:
• Rich text (bold, italic)
• Position (drag or snap to edges)
• Style (spotlight, callout, tooltip)
• Pointer/arrow to element
```

#### Step 5: Add Next Slide
```
Click [+ Add Slide]:
• Copies current layout (optional)
• Or starts fresh
• Add/remove/reposition tiles
• Add new annotations
```

### Builder Features

**Left Panel - Slide List:**
- Thumbnail preview of each slide
- Drag to reorder slides
- Duplicate slide
- Delete slide
- Current slide highlighted

**Canvas - Live Dashboard:**
- WYSIWYG editor
- Drag tiles to position
- Resize tiles with handles
- Add text boxes by clicking
- Add arrows by dragging
- Preview mode toggle

**Right Panel - Properties:**
- Slide settings (name, duration, transition)
- Tile properties (position, size, visibility)
- Annotation properties (text, style, position)
- Interaction triggers (clicks, filters)

**Top Bar - Actions:**
- **Save**: Save demo configuration
- **Preview**: Run demo from current slide
- **Export**: Export as JSON/shareable format
- **Exit**: Return to dashboard

---

## Architecture

### High-Level Components

**Demo Controls - Integrated into Menu Bar:**

Normal Mode:
```
┌──────────────────────────────────────────────────────────────┐
│  Argus E/M Analytics                                          │
│                              [Customize] [Demo] [🔍]          │
└──────────────────────────────────────────────────────────────┘
```

Demo Playback Mode:
```
┌──────────────────────────────────────────────────────────────┐
│  Argus E/M Analytics                                          │
│                  [◀ Prev] [Slide 2/6] [Next ▶] [✕ Exit]     │
└──────────────────────────────────────────────────────────────┘
```

**Architecture Layers:**
```
┌─────────────────────────────────────────────────────────────┐
│                   Presentation Layer                         │
│  • Renders annotations (text, arrows, highlights)           │
│  • Controls layout transitions                               │
│  • Manages slide state                                       │
└─────────────────────────────────────────────────────────────┘
┌─────────────────────────────────────────────────────────────┐
│                   Dashboard Layer                            │
│  • Live, interactive components                              │
│  • Responds to programmatic interactions                     │
│  • Real data (or demo data)                                  │
└─────────────────────────────────────────────────────────────┘
```

### Mode States

The system has three modes:

1. **Normal Mode**: Regular dashboard operation
2. **Demo Builder Mode**: Visual editor for creating demos
3. **Demo Playback Mode**: Presenting/watching a demo

### Key Components

#### 1. `DemoProvider` (Context)
- Manages demo state (current slide, playing, paused)
- Provides navigation methods (next, prev, jumpTo)
- Tracks demo progress and history
- Handles keyboard shortcuts (arrow keys, ESC)

#### 2. `DemoSequence` (Component)
- Wraps dashboard page in demo mode
- Renders presentation overlay
- Coordinates transitions between slides
- Manages animation timing

#### 3. `SlideRenderer` (Component)
- Applies current slide configuration
- Renders annotations and overlays
- Triggers programmatic interactions
- Handles transitions

#### 4. `DemoController` (Component)
- Navigation UI (next/prev/exit)
- Progress indicator
- Optional transcript/notes panel

#### 5. `AnnotationOverlay` (Component)
- Text boxes with arrows/pointers
- Highlight boxes around components
- Dimming/spotlighting effects
- Custom graphics (arrows, circles, etc.)

---

## Configuration Format

### Option A: JSON Configuration

```json
{
  "id": "em-analytics-intro",
  "title": "E/M Analytics Walkthrough",
  "module": "em-analytics",
  "version": "1.0.0",
  "slides": [
    {
      "id": "slide-1",
      "duration": 5000,
      "layout": {
        "tiles": [
          {
            "id": "summary",
            "type": "EM_SUMMARY",
            "position": { "x": 2, "y": 2, "w": 8, "h": 6 }
          }
        ]
      },
      "annotations": [
        {
          "type": "text-box",
          "content": "Start with the **big picture**: overall E/M coding patterns",
          "position": { "x": "50%", "y": "10%" },
          "style": "spotlight"
        }
      ],
      "transitions": {
        "enter": "fade-scale",
        "exit": "slide-left"
      }
    },
    {
      "id": "slide-2",
      "duration": null,
      "layout": {
        "tiles": [
          {
            "id": "summary",
            "type": "EM_SUMMARY",
            "position": { "x": 0, "y": 0, "w": 6, "h": 4 }
          },
          {
            "id": "specialty-list",
            "type": "EM_SPECIALTY_LIST",
            "position": { "x": 6, "y": 0, "w": 6, "h": 4 }
          }
        ]
      },
      "annotations": [
        {
          "type": "arrow",
          "from": "summary",
          "to": "specialty-list",
          "label": "Drill down by specialty"
        }
      ],
      "actions": [
        {
          "trigger": "on-enter",
          "type": "animate-tiles",
          "tiles": ["summary", "specialty-list"]
        }
      ]
    }
  ]
}
```

### Option B: JavaScript/DSL Configuration

```javascript
export const emAnalyticsDemo = createDemoSequence({
  id: 'em-analytics-intro',
  title: 'E/M Analytics Walkthrough',
  module: 'em-analytics',
  
  slides: [
    slide({
      id: 'intro',
      layout: centered(
        tile('summary', 'EM_SUMMARY', { w: 8, h: 6 })
      ),
      annotations: [
        textBox({
          content: 'Start with the **big picture**',
          position: 'top-center',
          style: 'spotlight'
        })
      ],
      transition: 'fade-scale'
    }),
    
    slide({
      id: 'add-specialty',
      layout: grid([
        tile('summary', 'EM_SUMMARY', { x: 0, y: 0, w: 6, h: 4 }),
        tile('specialty-list', 'EM_SPECIALTY_LIST', { x: 6, y: 0, w: 6, h: 4 })
      ]),
      annotations: [
        arrow({ from: 'summary', to: 'specialty-list', label: 'Drill down' })
      ],
      onEnter: () => {
        animateTiles(['summary', 'specialty-list']);
      }
    })
  ]
});
```

### Option C: Markdown + YAML Frontmatter

```markdown
---
id: em-analytics-intro
title: E/M Analytics Walkthrough
module: em-analytics
---

## Slide 1: The Big Picture

**Layout:**
- Summary tile (centered, 8x6)

**Annotations:**
- Text: "Start with the big picture"
- Position: top-center
- Style: spotlight

**Transition:** fade-scale

---

## Slide 2: Drill into Specialties

**Layout:**
- Summary tile (0,0, 6x4)
- Specialty List (6,0, 6x4)

**Annotations:**
- Arrow: summary → specialty-list
- Label: "Drill down by specialty"

**Actions:**
- On Enter: Animate tiles

---
```

---

## Technical Implementation

### Phase 1: Core Infrastructure
1. Create `DemoProvider` context for state management
2. Build `DemoSequence` wrapper component
3. Implement basic navigation (next/prev/exit)
4. Create slide transition system
5. Build annotation rendering system

### Phase 2: Layout Engine
1. Integrate with existing GridContainer
2. Implement smooth layout transitions
3. Add tile scaling/positioning animations
4. Handle responsive behavior

### Phase 3: Interaction System
1. Programmatic click/interaction API
2. State manipulation methods
3. Filter/selection triggers
4. Data flow visualization

### Phase 4: Demo Builder (CRITICAL)
1. **Builder UI**: Three-panel layout (slides, canvas, properties)
2. **Tile Placement**: Drag-and-drop + resize handles
3. **Text Box Editor**: Rich text + positioning
4. **Slide Management**: Add, duplicate, delete, reorder
5. **Preview Mode**: Test demo without saving
6. **Save/Load**: Persist demo configurations
7. **Export/Import**: Share demos between systems

### Phase 5: Advanced Features
1. Arrow/pointer annotations
2. Programmatic interactions (clicks, filters)
3. Transition customization
4. Animation timing controls
5. Demo templates/presets

---

## Integration Points

### Dashboard Integration
```jsx
// In EMAnalyticsPage.jsx (or any page)
import { DemoSequence } from '@/modules/mechanics/demo';
import emAnalyticsDemo from './demos/intro-walkthrough';

function EMAnalyticsPage() {
  const [demoMode, setDemoMode] = useState(false);
  
  return demoMode ? (
    <DemoSequence 
      sequence={emAnalyticsDemo}
      onExit={() => setDemoMode(false)}
    >
      {/* Regular dashboard content */}
      <EMProvider>
        <GridContainer tiles={tiles} />
      </EMProvider>
    </DemoSequence>
  ) : (
    <EMProvider>
      <GridContainer tiles={tiles} />
    </EMProvider>
  );
}
```

### Tile Integration
```jsx
// Tiles need to support programmatic interactions
function EMSummaryTile({ demoMode, onDemoInteraction }) {
  useEffect(() => {
    if (demoMode && onDemoInteraction) {
      // Register available demo actions
      onDemoInteraction.register('highlight-opportunity', () => {
        // Highlight the opportunity card
      });
    }
  }, [demoMode, onDemoInteraction]);
  
  // Rest of tile implementation
}
```

---

## UI/UX Considerations

### Navigation
- **Keyboard**: Arrow keys (next/prev), ESC (exit), Space (pause/resume)
- **Mouse**: Click anywhere to advance (optional)
- **Touch**: Swipe left/right on mobile

### Visual Design
- **Overlay**: Semi-transparent dark background (0.3 opacity)
- **Spotlight**: Brighten focused components, dim others
- **Annotations**: Clean, minimal design with subtle animations
- **Transitions**: Smooth, not jarring (300-500ms duration)

### Accessibility
- **Screen readers**: Announce slide changes and annotations
- **Keyboard navigation**: Full keyboard support
- **Skip option**: "Skip demo" or "Don't show again"
- **Pause/Resume**: User control over pacing

---

## Complete User Workflow

### Creating a Demo (Author Perspective)

1. **Start**: Click [Demo] → "Create New Demo"
2. **Configure**: Choose module, enter demo name
3. **Slide 1**: 
   - Click [+ Add Tile] → Select "E/M Summary" → Choose "Centered, Large"
   - Click [+ Add Text Box] → Place above tile → Type "Start with the big picture"
   - Set transition: "Fade in"
4. **Slide 2**:
   - Click [+ Add Slide]
   - Move existing Summary tile to left (drag or properties panel)
   - Click [+ Add Tile] → Select "Specialty List" → Place right
   - Add arrow: Summary → Specialty List
   - Add text: "Drill into specific areas"
5. **Continue** building slides 3-6...
6. **Preview**: Click [Preview] to test the flow
7. **Refine**: Adjust timings, transitions, text
8. **Save**: Click [Save] → Give demo a name
9. **Share**: Export or mark as "Featured Demo"

### Watching a Demo (Viewer Perspective)

1. **Start**: Click [Demo] → "Run Demo" or select saved demo
2. **Watch**: Automatic advance or click [Next]
3. **Interact**: Tiles remain functional (can click, filter, explore)
4. **Control**: Pause, skip, or exit anytime
5. **Learn**: Read annotations, follow flow
6. **Finish**: Dashboard in final state, ready to use

### Managing Demos

**Save Locations:**
- Personal demos (your account)
- Team demos (shared with team)
- System demos (built-in, curated)

**Discovery:**
- "Featured" tag for recommended demos
- Search by module, topic, or creator
- Sort by popularity, recency, duration

---

## Open Questions

### Critical Decisions

1. **Demo Storage Strategy**:
   - **Option A**: Database (flexible, user-created, requires backend)
     - Store as JSON in database
     - User permissions (own, team, public)
     - Version history
   - **Option B**: LocalStorage (simple, no backend, limited)
     - Store as JSON in browser
     - Export/import for sharing
     - No collaboration
   - **Recommended**: Hybrid (LocalStorage for personal, DB for shared)

2. **Data Strategy**: Live vs. Demo Data?
   - **Live Data**: Real-time, always accurate, unpredictable
   - **Demo Data**: Curated, predictable, may be stale
   - **Recommended**: Live data with optional "snapshot" mode
     - Builder can "freeze" current data state
     - Ensures consistent demo playback

3. **Builder Complexity**: How much control?
   - **Simple**: Pre-defined layouts, limited customization
   - **Medium**: Drag-drop tiles, text boxes, basic arrows
   - **Advanced**: Full CSS control, animations, custom graphics
   - **Recommended**: Start medium, expand to advanced

4. **Tile Interactions During Demo**:
   - **Read-only**: Tiles visible but not interactive
   - **Limited**: Can hover, but not change filters/state
   - **Full**: Completely interactive, may break demo flow
   - **Recommended**: Configurable per slide
     - Builder can mark slides as "interactive" or "locked"

### Nice-to-Have Features

5. **Recording/Playback**: Auto-generate demos from user sessions?
   - Record user interactions → Convert to demo
   - Useful for creating demos from actual workflows
   - Technical challenge: Capturing all state changes

6. **Branching**: Conditional slide paths?
   - "If specialty selected, show slide X, else show slide Y"
   - Enables interactive tutorials
   - Adds significant complexity

7. **Collaboration**: Multi-user demo sessions?
   - Presenter controls, viewers follow
   - Real-time sync (like Google Slides present mode)
   - Requires WebSocket infrastructure

8. **Templates**: Pre-built demo structures?
   - "Progressive Build" template (1 tile → 2 → 3 → 4)
   - "Feature Highlight" template (single tile + annotations)
   - "Workflow Tutorial" template (interactions + explanations)

---

## Success Metrics

### User Engagement
- % of users who complete demos
- Average time spent in demo mode
- Drop-off points (which slides lose users)

### Learning Outcomes
- Feature adoption after viewing demo
- Reduction in support tickets
- User confidence scores

### Business Impact
- Sales demo effectiveness
- Time-to-value for new users
- Training cost reduction

---

## Future Enhancements

1. **Demo Studio**: Visual editor for creating demos
2. **Voice Narration**: Audio track synchronized with slides
3. **Screen Recording**: Export demos as video
4. **Interactive Quizzes**: Test comprehension at key points
5. **Demo Templates**: Pre-built patterns for common flows
6. **Multi-language**: Localized demos
7. **Analytics Dashboard**: Track demo performance

---

## Related Patterns

- **Guided Tours**: Step-by-step UI walkthroughs (like Intro.js, Shepherd)
- **Presentation Mode**: Dashboard as slides (like PowerPoint)
- **Interactive Tutorials**: Learn-by-doing experiences
- **Story Scrolling**: Scroll-based narrative (like data journalism)

---

## Implementation Priorities

### MVP (Minimum Viable Product) - REVISED APPROACH

**Goal**: Play hardcoded demo with manual JSON authoring

**Phase 1a: Playback Only (THIS SPRINT)**
1. Demo button in header (next to Customize)
2. Click Demo → Load hardcoded JSON demo
3. Playback mode:
   - Controls integrated into menu bar (Prev/Slide X/Y/Next/Exit)
   - Render tiles based on slide configuration
   - Text box annotations overlay
   - Basic transitions (fade)
4. Navigation: Next/Prev/Exit
5. Keyboard shortcuts (arrows, ESC)

**Phase 1b: Manual JSON Authoring (ITERATION)**
- Create demo JSON files in `/modules/mechanics/demos/`
- Hand-craft slide configurations
- Test and refine
- Build library of demos

**Phase 1c: Builder UI (LATER)**
- Visual editor (only after playback works well)
- Generate JSON configs
- Save to LocalStorage

**Benefits of This Approach:**
- Faster iteration (no builder UI initially)
- Define JSON structure through real use
- Validate architecture with working demos
- Builder is nice-to-have, not critical path

**Timeline**: 
- Phase 1a (Playback): 1 week
- Phase 1b (Iteration): Ongoing
- Phase 1c (Builder): 2-3 weeks after Phase 1a

### Phase 2: Enhanced Builder

**Goal**: Professional demo creation tools

**Features:**
1. Arrow annotations (point from/to elements)
2. Drag-to-reorder slides
3. Duplicate slides
4. More transition options
5. Tile-level animations
6. Text box styles (spotlight, callout, tooltip)
7. Preview mode (test without saving)

**Timeline**: 2-3 weeks after MVP

### Phase 3: Production Ready

**Goal**: Full-featured demo platform

**Features:**
1. Database storage (save/load demos)
2. Demo library (browse, search, filter)
3. Sharing & permissions (public, team, private)
4. Programmatic interactions (trigger clicks, filters)
5. Demo templates
6. Export/import
7. Analytics (track demo views, completion rates)

**Timeline**: 4-6 weeks after Phase 2

---

## Immediate Next Steps

### Milestone 1: Technical Foundation (Week 1)

1. **Create folder structure**:
   ```
   /modules/mechanics/demo/
     /components/
       DemoButton.jsx
       DemoBuilder.jsx
       DemoPlayback.jsx
       SlideList.jsx
       Canvas.jsx
       PropertiesPanel.jsx
     /hooks/
       useDemoState.js
       useSlideManager.js
     /utils/
       demoStorage.js
       slideTransitions.js
   ```

2. **Build DemoProvider context**:
   - Manage demo state (slides, current slide, mode)
   - Navigation methods (next, prev, jumpTo)
   - CRUD operations (add/edit/delete slides)

3. **Create DemoButton component**:
   - Integrate into dashboard header
   - Modal with "Create New" / "Load Demo" options

4. **Basic slide data structure**:
   ```javascript
   {
     id: 'demo-123',
     name: 'E/M Analytics Intro',
     module: 'em-analytics',
     slides: [
       {
         id: 'slide-1',
         name: 'Overview',
         tiles: [
           { id: 'summary-1', type: 'EM_SUMMARY', x: 2, y: 2, w: 8, h: 6 }
         ],
         annotations: [
           { type: 'text', content: 'Big picture', x: '50%', y: '10%' }
         ],
         transition: 'fade',
         duration: 5000
       }
     ]
   }
   ```

### Milestone 2: Builder UI (Week 2)

1. **Slide list panel**: Display, select, add slides
2. **Canvas**: Render tiles (read-only for now)
3. **Add tile button**: Simple modal to select tile type
4. **Properties panel**: Edit slide name, transition, duration

### Milestone 3: Playback (Week 3)

1. **Playback mode**: Full-screen overlay
2. **Navigation**: Next/Prev buttons, keyboard shortcuts
3. **Transitions**: Fade between slides
4. **Text annotations**: Render text boxes on canvas

### Milestone 4: Polish & Testing

1. **Save/load from LocalStorage**
2. **Error handling** and validation
3. **Responsive design**
4. **Testing** with real E/M Analytics data
5. **Documentation** for end users

---

## Decision: Configuration Format

**Chosen**: **JavaScript/JSON** (Option A from earlier)

**Rationale**:
- Easy to parse and validate
- Compatible with LocalStorage and database
- Can extend with functions if needed (JSON + eval for advanced cases)
- Familiar to developers
- Visual builder generates this format

**Example Structure**:
```json
{
  "id": "em-intro-demo",
  "name": "E/M Analytics Introduction",
  "module": "em-analytics",
  "version": "1.0.0",
  "created": "2026-01-27T12:00:00Z",
  "author": "user@example.com",
  "slides": [
    {
      "id": "slide-1",
      "name": "Big Picture",
      "tiles": [
        {
          "id": "summary-tile",
          "type": "EM_SUMMARY",
          "position": { "x": 2, "y": 2, "w": 8, "h": 6 }
        }
      ],
      "annotations": [
        {
          "id": "text-1",
          "type": "text-box",
          "content": "Start with the **overall** E/M coding patterns",
          "position": { "x": "50%", "y": "10%" },
          "style": {
            "background": "rgba(151, 61, 218, 0.1)",
            "fontSize": "18px",
            "padding": "12px",
            "borderRadius": "8px"
          }
        }
      ],
      "transition": {
        "type": "fade",
        "duration": 500
      },
      "displayDuration": 5000
    }
  ]
}
```

---

## Next Steps

### Immediate Implementation (This Sprint):

**Day 1: Foundation**
1. ✅ Review and finalize this document
2. Create folder structure:
   ```
   /modules/mechanics/
     /demo/
       /components/
         DemoControls.jsx      (Menu bar controls)
         DemoOverlay.jsx       (Annotations layer)
       /hooks/
         useDemoPlayback.js    (Navigation logic)
       /utils/
         demoLoader.js         (Load JSON configs)
         slideRenderer.js      (Apply slide layout)
       /demos/
         em-analytics-intro.json  (First demo)
   ```
3. Create demo JSON schema + example

**Day 2-3: Playback Core**
1. Build `DemoProvider` context (state management)
2. Integrate Demo button into menu bar
3. Menu bar controls (Prev/Slide/Next/Exit)
4. Basic slide navigation logic

**Day 4-5: Rendering & Polish**
1. Render tiles from slide config
2. Text box annotations overlay
3. Fade transitions between slides
4. Keyboard shortcuts
5. Test with E/M Analytics demo

**Next Sprint: Iterate & Expand**
1. Create more demo JSONs
2. Refine JSON structure based on learnings
3. Add more annotation types (arrows, highlights)
4. Improve transitions
5. (Optional) Start builder UI

---

## Visual Demo Builder

### Overview

The **Demo Builder** is a visual authoring tool that allows you to create interactive demos without writing JSON by hand. It provides a WYSIWYG interface where you can:
- Create and manage slides
- Select which tiles appear on each slide
- Add text annotations by clicking on the dashboard
- Preview demos in real-time
- Export as JSON files

### Getting Started

#### 1. Launch the Builder

1. Navigate to any module page (e.g., E/M Analytics)
2. Click the **⋮** (three dots) next to the **Demo** button in the topbar
3. Click **"Create New Demo"**
4. The builder opens with a fresh demo

#### 2. Builder Interface

**Top Bar (Builder Controls)**
- **Demo Info**: Shows demo name and current slide
- **Add Slide**: Creates a new slide
- **Preview**: Plays the demo to see how it looks
- **Export**: Downloads the demo as JSON
- **Save**: Saves and downloads the demo
- **Exit**: Closes the builder (prompts to confirm)

**Left Sidebar**
- **Demo Settings**: Edit name, description, module
- **Slide List**: Navigate between slides, delete slides
- **Slide Settings**: Edit title, duration for current slide

**Main Canvas**
- Dashboard with visual highlights showing selected/unselected tiles
- Click tiles to include/exclude them from the current slide
- Click anywhere else to add text annotations

**Right Panel (when annotation selected)**
- Edit annotation text
- Adjust font size
- Change background color
- Delete annotation

### Creating a Demo

#### Step 1: Configure Demo Metadata

1. In the **Demo Settings** section, set:
   - **Name**: "Introduction to E/M Analytics"
   - **Description**: "A guided tour of the dashboard"
2. The **Module** and **ID** are automatically set

#### Step 2: Build Slides

**For Each Slide:**

1. **Select the slide** in the sidebar (or create a new one)
2. **Edit slide settings**:
   - Title: "Welcome to E/M Analytics"
   - Duration: 5-10 seconds (default: 5)
3. **Select tiles** to show:
   - Click tiles in the dashboard
   - Selected tiles have **solid purple outline**
   - Unselected tiles are **greyed out with dashed outline**
4. **Add annotations**:
   - Click on the dashboard where you want text
   - A purple text box appears
   - Edit text in the right panel
   - Drag to reposition
   - Adjust styling (size, color)

#### Step 3: Preview & Iterate

1. Click **Preview** to test the demo
2. The builder UI hides and demo plays
3. Click **Edit** to return to builder
4. Refine slides, annotations, and timing

#### Step 4: Save

1. Click **Save** (or **Export**)
2. A JSON file downloads: `{module}-{timestamp}.json`
3. Place the file in `/frontend/src/modules/mechanics/demo/demos/`
4. Update `demoLoader.js` to register it (if needed)
5. Go to **Demo Manager** (⋮) and select your new demo

### Best Practices

**Slide Design**
- Keep slides focused: 2-4 tiles per slide
- Use consistent duration (5-7 seconds works well)
- Order slides logically (overview → details)

**Annotations**
- Be concise: 1-2 sentences max
- Position near relevant tiles
- Use high contrast colors for readability
- Don't overlap important UI elements

**Tile Selection**
- Start with overview (all tiles)
- Progressively focus on specific tiles
- End with full dashboard view

**Timing**
- 5s: Quick overview, one concept
- 7s: Standard slide with 2-3 tiles
- 10s+: Complex slide, multiple annotations

### Builder Shortcuts & Tips

**Keyboard**
- `Esc`: Deselect annotation
- `Delete`: Remove selected annotation (use right panel button)

**Mouse**
- **Click tile**: Toggle inclusion in slide
- **Click canvas**: Add new annotation
- **Drag annotation**: Reposition
- **Click annotation**: Select for editing

**Visual Cues**
- **Solid purple outline** = Tile included in current slide
- **Dashed grey outline** = Tile not in current slide
- **Purple border** = Selected annotation
- **Crosshair cursor** = Click to add annotation

### Architecture

**Components**
- `DemoBuilderContext.jsx`: State management (demo, slides, annotations)
- `DemoBuilderControls.jsx`: Top bar with actions
- `DemoBuilderSidebar.jsx`: Slide management panel
- `DemoBuilderOverlay.jsx`: Interactive canvas (click-to-add, drag)

**Flow**
1. User clicks "Create New Demo" → `startBuilder()` initializes empty demo
2. Builder shows current dashboard with overlay
3. Clicks on tiles → `toggleTile()` updates slide.tiles[]
4. Clicks on canvas → `addAnnotation()` creates annotation
5. Save → `exportDemo()` generates JSON structure
6. Download → User places in `/demos/` folder

**State Structure**
```javascript
{
  demo: {
    id, name, description, module, version,
    slides: [
      {
        title, duration,
        tiles: [{ id, highlight }],
        annotations: [{ type, position, text, style }]
      }
    ]
  },
  currentSlideIndex: 0,
  selectedAnnotation: 'annotation-123',
  isPreviewing: false
}
```

### Troubleshooting

**Tiles not clickable**
- Ensure `TileWrapper` has `data-tile-id` attribute
- Check console for click handler errors

**Annotations not draggable**
- Must click and drag (not just click)
- Selected annotation has purple border

**Preview not working**
- Check that slides have tiles/annotations
- Verify demo structure in console
- Check `DemoContext` is properly wired

**Save not working**
- Browser might block downloads
- Check console for export errors
- Manually export via browser DevTools if needed

### Future Enhancements

**Planned Features**
- Undo/redo
- Copy/paste slides
- Annotation templates
- Arrow/highlight annotations
- Animation controls
- Cloud save/share
- Demo templates library

**Integration Ideas**
- Save directly to backend (no JSON files)
- Share demos with team
- Version control for demos
- Analytics on demo views
- A/B testing different demos

---

## References & Inspiration

- [Reveal.js](https://revealjs.com/) - HTML presentation framework
- [Intro.js](https://introjs.com/) - Step-by-step guide
- [Shepherd.js](https://shepherdjs.dev/) - Site tour library
- [Observable Notebooks](https://observablehq.com/) - Interactive data stories
- [Scrollama](https://github.com/russellgoldenberg/scrollama) - Scrollytelling library

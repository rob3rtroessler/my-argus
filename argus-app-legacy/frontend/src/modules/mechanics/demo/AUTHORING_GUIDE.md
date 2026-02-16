# Demo Authoring Guide - Manual JSON Edition

## How to Create & Edit Demos

For now, demos are authored by editing JSON files directly. The visual builder will come later, but JSON editing gives you full control!

---

## Quick Start

### 1. Open the Demo JSON File

Navigate to:
```
/modules/mechanics/demo/demos/em-analytics-intro.json
```

### 2. Understanding the Structure

```json
{
  "id": "unique-demo-id",           // Unique identifier
  "name": "Display Name",            // Shown in UI (future)
  "module": "em-analytics",          // Which module this demo is for
  "slides": [                        // Array of slides
    {
      "id": "slide-1",               // Unique slide ID
      "name": "Slide Name",          // For reference
      "tiles": [...],                // Tiles to show on this slide
      "annotations": [...]           // Text boxes, arrows, etc.
    }
  ]
}
```

---

## Editing Tiles

### Tile Structure

Each slide has a `tiles` array. Each tile looks like this:

```json
{
  "id": "summary-1",                 // Unique ID for this tile instance
  "type": "EM_SUMMARY",              // Tile type (see Available Tile Types below)
  "title": "E/M Summary",            // Title shown in tile header
  "position": {
    "x": 2,                          // X position (0-11, grid is 12 columns wide)
    "y": 1,                          // Y position (0-infinity)
    "w": 8,                          // Width (1-12 columns)
    "h": 6                           // Height (rows)
  }
}
```

### Available Tile Types (E/M Analytics)

- `EM_SUMMARY` - E/M Summary tile
- `EM_SPECIALTY_LIST` - Specialty Breakdown
- `EM_PROVIDER_LIST` - Provider Breakdown
- `EM_EXPLORER` - E/M Explorer (scatterplot)

### Grid System

The dashboard uses a 12-column grid:

```
┌─────────────────────────────────────────────┐
│ 0  1  2  3  4  5  6  7  8  9  10 11        │ ← Column numbers
├─────────────────────────────────────────────┤
│                                             │
│  [Tile with w=6 spans 6 columns]           │
│                                             │
└─────────────────────────────────────────────┘
```

**Common Layouts:**

**Full Width (12 columns):**
```json
{ "x": 0, "y": 0, "w": 12, "h": 4 }
```

**Half Width (6 columns each):**
```json
{ "x": 0, "y": 0, "w": 6, "h": 4 },  // Left half
{ "x": 6, "y": 0, "w": 6, "h": 4 }   // Right half
```

**Three Columns (4 each):**
```json
{ "x": 0, "y": 0, "w": 4, "h": 4 },  // Left
{ "x": 4, "y": 0, "w": 4, "h": 4 },  // Middle
{ "x": 8, "y": 0, "w": 4, "h": 4 }   // Right
```

**Centered Tile:**
```json
{ "x": 2, "y": 1, "w": 8, "h": 6 }   // Centered, large
```

### Example: Adding a Tile to a Slide

**Before (1 tile):**
```json
{
  "id": "slide-1",
  "name": "Just Summary",
  "tiles": [
    {
      "id": "summary-1",
      "type": "EM_SUMMARY",
      "title": "E/M Summary",
      "position": { "x": 0, "y": 0, "w": 12, "h": 4 }
    }
  ]
}
```

**After (2 tiles side-by-side):**
```json
{
  "id": "slide-1",
  "name": "Summary + Specialty",
  "tiles": [
    {
      "id": "summary-1",
      "type": "EM_SUMMARY",
      "title": "E/M Summary",
      "position": { "x": 0, "y": 0, "w": 6, "h": 4 }  // Left half
    },
    {
      "id": "specialty-1",
      "type": "EM_SPECIALTY_LIST",
      "title": "Specialty Breakdown",
      "position": { "x": 6, "y": 0, "w": 6, "h": 4 }  // Right half
    }
  ]
}
```

---

## Editing Text Annotations

### Text Box Structure

```json
{
  "id": "text-1",                    // Unique ID
  "type": "text-box",                // Always "text-box" for text
  "content": "Your text here",       // The text to display
  "position": {
    "x": "50%",                      // X position (can be % or px)
    "y": "10%"                       // Y position (can be % or px)
  },
  "style": {                         // CSS styles (optional)
    "background": "rgba(151, 61, 218, 0.95)",  // Background color
    "color": "white",                           // Text color
    "fontSize": "18px",                         // Font size
    "fontWeight": "500",                        // Font weight
    "padding": "16px 24px",                     // Padding
    "borderRadius": "8px",                      // Rounded corners
    "boxShadow": "0 4px 12px rgba(0,0,0,0.15)", // Shadow
    "textAlign": "center",                      // Text alignment
    "maxWidth": "600px"                         // Max width
  }
}
```

### Editing Text Content

**Basic Text:**
```json
"content": "This is my text"
```

**Bold Text (using Markdown):**
```json
"content": "This is **bold** text"
```

**Multiple Lines (use \n):**
```json
"content": "First line\nSecond line"
```

### Positioning

**Percentage (responsive):**
```json
"position": { "x": "50%", "y": "10%" }   // Center top
"position": { "x": "25%", "y": "50%" }   // Left center
"position": { "x": "75%", "y": "90%" }   // Right bottom
```

**Pixels (absolute):**
```json
"position": { "x": "100px", "y": "50px" }
```

### Common Positions

```
┌─────────────────────────────────────────────┐
│ (10%, 5%)     (50%, 5%)      (90%, 5%)      │ ← Top
│                                             │
│ (10%, 50%)    (50%, 50%)     (90%, 50%)     │ ← Middle
│                                             │
│ (10%, 95%)    (50%, 95%)     (90%, 95%)     │ ← Bottom
└─────────────────────────────────────────────┘
```

### Styling Options

**Purple CMX Style (current):**
```json
"style": {
  "background": "rgba(151, 61, 218, 0.95)",
  "color": "white",
  "fontSize": "18px",
  "fontWeight": "500",
  "padding": "16px 24px",
  "borderRadius": "8px",
  "boxShadow": "0 4px 12px rgba(0,0,0,0.15)",
  "textAlign": "center",
  "maxWidth": "600px"
}
```

**White Card Style:**
```json
"style": {
  "background": "white",
  "color": "#333",
  "fontSize": "16px",
  "fontWeight": "400",
  "padding": "20px",
  "borderRadius": "12px",
  "boxShadow": "0 8px 24px rgba(0,0,0,0.12)",
  "border": "1px solid #e0e0e0",
  "maxWidth": "500px"
}
```

**Minimal Transparent:**
```json
"style": {
  "background": "rgba(0,0,0,0.75)",
  "color": "white",
  "fontSize": "14px",
  "padding": "8px 16px",
  "borderRadius": "4px"
}
```

---

## Complete Example: Creating a 3-Slide Demo

```json
{
  "id": "my-custom-demo",
  "name": "My Custom Demo",
  "module": "em-analytics",
  "slides": [
    {
      "id": "slide-1",
      "name": "Introduction",
      "tiles": [],  // No tiles, just text
      "annotations": [
        {
          "id": "text-1",
          "type": "text-box",
          "content": "Welcome to **E/M Analytics**\nLet's explore the dashboard",
          "position": { "x": "50%", "y": "40%" },
          "style": {
            "background": "rgba(151, 61, 218, 0.95)",
            "color": "white",
            "fontSize": "24px",
            "fontWeight": "600",
            "padding": "24px 32px",
            "borderRadius": "12px",
            "textAlign": "center"
          }
        }
      ]
    },
    {
      "id": "slide-2",
      "name": "Summary View",
      "tiles": [
        {
          "id": "summary-1",
          "type": "EM_SUMMARY",
          "title": "E/M Summary",
          "position": { "x": 2, "y": 1, "w": 8, "h": 6 }
        }
      ],
      "annotations": [
        {
          "id": "text-2",
          "type": "text-box",
          "content": "Start with the **big picture**",
          "position": { "x": "50%", "y": "8%" },
          "style": {
            "background": "rgba(151, 61, 218, 0.95)",
            "color": "white",
            "fontSize": "18px",
            "padding": "16px 24px",
            "borderRadius": "8px"
          }
        }
      ]
    },
    {
      "id": "slide-3",
      "name": "Complete View",
      "tiles": [
        {
          "id": "summary-1",
          "type": "EM_SUMMARY",
          "title": "E/M Summary",
          "position": { "x": 0, "y": 0, "w": 6, "h": 4 }
        },
        {
          "id": "specialty-1",
          "type": "EM_SPECIALTY_LIST",
          "title": "Specialty Breakdown",
          "position": { "x": 6, "y": 0, "w": 6, "h": 4 }
        }
      ],
      "annotations": [
        {
          "id": "text-3",
          "type": "text-box",
          "content": "Your complete workflow",
          "position": { "x": "50%", "y": "8%" },
          "style": {
            "background": "rgba(151, 61, 218, 0.95)",
            "color": "white",
            "fontSize": "18px",
            "padding": "16px 24px",
            "borderRadius": "8px"
          }
        }
      ]
    }
  ]
}
```

---

## Workflow: Making Changes

### Step 1: Edit JSON
Open `/modules/mechanics/demo/demos/em-analytics-intro.json`

### Step 2: Save File
Changes are detected immediately (hot reload)

### Step 3: Test
1. Go to E/M Analytics page
2. Click Demo button
3. Navigate through slides
4. Check layout and text

### Step 4: Iterate
Adjust positions, text, styling until it looks right

---

## Tips & Tricks

### 1. Start Simple
- Begin with 2-3 slides
- Add one tile at a time
- Test frequently

### 2. Copy Existing Slides
- Duplicate a working slide
- Modify incrementally
- Less prone to syntax errors

### 3. Use Consistent Naming
```
slide-1, slide-2, slide-3
summary-1, specialty-1, explorer-1
text-1, text-2, text-3
```

### 4. Grid Math
- Total width = 12 columns
- Half = 6 columns
- Third = 4 columns
- Quarter = 3 columns

### 5. Tile Stacking
Tiles on the same row should have same `y` value:
```json
{ "x": 0, "y": 0, "w": 6, "h": 4 },
{ "x": 6, "y": 0, "w": 6, "h": 4 }   // Same y=0
```

### 6. Testing Positions
- Start with large tiles (easier to see)
- Shrink and position once content is set
- Use browser DevTools to inspect positions

---

## Common Issues

### Issue: Text Not Appearing
**Cause:** Position outside viewport
**Fix:** Check x/y values are within bounds

### Issue: Tiles Overlapping
**Cause:** x + w > 12 (too wide)
**Fix:** Ensure x + w ≤ 12

### Issue: JSON Syntax Error
**Cause:** Missing comma, quote, or bracket
**Fix:** Use a JSON validator or IDE with JSON support

### Issue: Tile Not Showing
**Cause:** Wrong tile type or ID collision
**Fix:** Check `type` matches available types

---

## Future: Visual Builder

Later, we'll add a visual builder where you can:
- Click to add tiles
- Drag to position
- Click to add text boxes
- Edit inline
- See preview in real-time

But for now, JSON editing gives you maximum control and teaches you the structure!

---

## Quick Reference

### Tile Types (E/M Analytics)
- `EM_SUMMARY`
- `EM_SPECIALTY_LIST`
- `EM_PROVIDER_LIST`
- `EM_EXPLORER`

### Grid Columns
0-11 (12 total)

### Common Widths
- Full: w=12
- Half: w=6
- Third: w=4
- Quarter: w=3

### Text Position Presets
- Top Center: `{ "x": "50%", "y": "8%" }`
- Middle Center: `{ "x": "50%", "y": "50%" }`
- Bottom Center: `{ "x": "50%", "y": "92%" }`

### CMX Purple
`rgba(151, 61, 218, 0.95)`

---

## Need Help?

Check the existing `em-analytics-intro.json` for a working example!

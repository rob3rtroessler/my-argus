# Style Guide

## Design Principles

Argus follows a clean, modern design inspired by productivity tools like Linear, Notion, and Things 3.

### Core Principles

1. **Minimal Chrome** - Focus on content, not UI elements
2. **Consistent Spacing** - 8px grid system
3. **Subtle Interactions** - Hover states, smooth transitions
4. **Clear Hierarchy** - Typography and color establish importance

---

## Colors

### Brand Colors

```css
--argus-primary: #6366f1;      /* Indigo - primary actions */
--argus-secondary: #8b5cf6;    /* Purple - AI/Argus elements */
--argus-success: #10b981;      /* Emerald - confirmed, success */
--argus-warning: #f59e0b;      /* Amber - tentative, warnings */
--argus-danger: #ef4444;       /* Red - cancelled, errors */
```

### Neutral Colors

```css
--text-primary: #1f2937;       /* Dark gray - main text */
--text-secondary: #6b7280;     /* Medium gray - secondary text */
--text-muted: #9ca3af;         /* Light gray - hints, timestamps */
--border-color: #e5e7eb;       /* Borders, dividers */
--bg-surface: #ffffff;         /* Card backgrounds */
--bg-page: #f9fafb;            /* Page background */
```

### Change Source Colors

Used in history displays:

```css
--source-user: #6366f1;        /* User changes - indigo */
--source-ai: #8b5cf6;          /* AI/Argus changes - purple */
--source-rule: #f59e0b;        /* Rule-based - amber */
--source-sync: #3b82f6;        /* Sync operations - blue */
```

---

## Typography

### Font Stack

```css
font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 
             'Helvetica Neue', Arial, sans-serif;
```

### Scale

| Element | Size | Weight | Line Height |
|---------|------|--------|-------------|
| Page Title | 24px | 600 | 1.2 |
| Section Header | 18px | 600 | 1.3 |
| Card Title | 16px | 500 | 1.4 |
| Body Text | 14px | 400 | 1.5 |
| Small/Caption | 12px | 400 | 1.4 |
| Tiny/Timestamp | 11px | 400 | 1.3 |

---

## Components

### Modals

Two-panel layout for detail views:

```
┌─────────────────────────────────────────────────┐
│ [Icon] Type Label          [Delete] [X Close]  │ Header
├───────────────────────┬─────────────────────────┤
│                       │ Sphere: [Dropdown]      │
│ Title Input           │ Scope:  [Dropdown]      │
│                       │ ─────────────────────── │
│ Description           │ Type:   [Dropdown]      │
│ [Textarea]            │ Status: [Dropdown]      │
│                       │ ─────────────────────── │
│ ─────────────────     │ Location: [Input]       │
│                       │ Start:    [DateTime]    │
│ History               │ End:      [DateTime]    │
│ [Collapsible]         │ Link:     [Input]       │
│                       │                         │
├───────────────────────┴─────────────────────────┤
│                     [Cancel] [Save Changes]     │ Footer
└─────────────────────────────────────────────────┘
```

### History Entries

```
┌─────────────────────────────────────────────────┐
│ ● Title updated    by you    Feb 1, 2:30 PM  ▼ │ Summary
├─────────────────────────────────────────────────┤
│ Reason: Updated title                           │
│                                                 │
│ title                                           │
│   - Team Meeting                                │ Expanded
│   + Team Standup                                │ Details
└─────────────────────────────────────────────────┘
```

### Buttons

```css
/* Primary action */
.btn-primary {
  background: var(--argus-primary);
  color: white;
  border: none;
  padding: 8px 16px;
  border-radius: 6px;
  font-weight: 500;
}

/* Secondary/outline */
.btn-outline-secondary {
  background: transparent;
  border: 1px solid var(--border-color);
  color: var(--text-secondary);
}

/* Icon button (in headers) */
.task-modal-v2-action {
  width: 32px;
  height: 32px;
  border-radius: 6px;
  background: transparent;
  border: none;
  color: var(--text-secondary);
}
```

---

## Icons

Using Bootstrap Icons (`bi-*`):

| Purpose | Icon |
|---------|------|
| Create | `bi-plus-circle` |
| Edit | `bi-pencil` |
| Delete | `bi-trash` |
| Close | `bi-x-lg` |
| Expand | `bi-chevron-down` |
| Collapse | `bi-chevron-up` |
| User | `bi-person` |
| AI/Argus | Custom `<ArgusIcon />` |
| Rule | `bi-gear-fill` |
| Calendar | `bi-calendar-event` |
| Tag/Classify | `bi-tag` |
| History | `bi-clock-history` |

### ArgusIcon Component

Custom animated icon for AI actions:

```jsx
<ArgusIcon 
  size={20} 
  variant="running"  // 'inactive', 'running', 'active', 'overridden'
/>
```

---

## Spacing

8px grid system:

```css
--spacing-xs: 4px;
--spacing-sm: 8px;
--spacing-md: 16px;
--spacing-lg: 24px;
--spacing-xl: 32px;
```

### Modal Spacing

```css
.task-modal-v2-header { padding: 16px 20px; }
.task-modal-v2-body { padding: 0; }
.task-modal-v2-content { padding: 20px; }
.task-modal-v2-sidebar { padding: 20px; }
.task-modal-v2-footer { padding: 16px 20px; }
```

---

## Animations

### Transitions

```css
/* Default transition */
transition: all 0.15s ease;

/* Hover states */
transition: background-color 0.15s ease, color 0.15s ease;

/* Modal appearance */
transition: opacity 0.2s ease, transform 0.2s ease;
```

### History Expand/Collapse

```css
.reasoning-entry-details {
  max-height: 0;
  overflow: hidden;
  transition: max-height 0.2s ease;
}

.reasoning-entry.expanded .reasoning-entry-details {
  max-height: 500px;
}
```

---

## Responsive Design

### Breakpoints

```css
/* Mobile */
@media (max-width: 576px) { ... }

/* Tablet */
@media (max-width: 768px) { ... }

/* Desktop */
@media (min-width: 992px) { ... }
```

### Modal Responsiveness

On mobile, the two-panel layout stacks vertically:

```css
@media (max-width: 768px) {
  .task-modal-v2-body {
    flex-direction: column;
  }
  .task-modal-v2-sidebar {
    border-left: none;
    border-top: 1px solid var(--border-color);
  }
}
```

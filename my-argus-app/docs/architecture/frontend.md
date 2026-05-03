# Frontend Architecture

## Overview

The Argus frontend is a React application using:
- **Vite** for build tooling
- **React Bootstrap** for UI components
- **Axios** for API calls
- **React Context** for state management

---

## Calendar System

### Components

```
frontend/src/
├── pages/
│   └── CalendarPage.jsx       # Main calendar page
├── components/calendar/
│   ├── EventDetailModal.jsx   # Event view/edit modal with history
│   ├── DayColumn.jsx          # Day view column
│   ├── TimeGrid.jsx           # Time grid overlay
│   └── TaskSidebar.jsx        # Task list sidebar
└── services/
    ├── api.js                 # Base API with interceptors
    └── eventApiService.js     # Event-specific API helpers
```

### CalendarPage.jsx

The main calendar view with:
- Week/day navigation
- Event rendering on time grid
- Click-to-create events
- Drag-to-schedule (future)

**Key State:**
```javascript
const [events, setEvents] = useState([]);           // All events
const [selectedItem, setSelectedItem] = useState(null);  // Currently selected event
const [showItemModal, setShowItemModal] = useState(false);
const [showCreateModal, setShowCreateModal] = useState(false);
```

**Event Click Flow:**
```javascript
const handleItemClick = (item) => {
  if (item.isTask) {
    setSelectedTaskId(item.taskId);
    setShowTaskModal(true);
  } else {
    setSelectedItem(item);      // Set the event
    setShowItemModal(true);     // Open the modal
  }
};
```

### EventDetailModal.jsx

A two-panel modal for viewing/editing events:

**Left Panel:**
- Title input
- Description textarea
- **History section** (collapsible)

**Right Panel:**
- Sphere selector
- Scope selector
- Event type
- Status
- Location
- Start/End time
- Meeting link

**Props:**
```javascript
<EventDetailModal
  show={showItemModal}
  onHide={handleCloseModal}
  eventId={selectedItem?.eventId || selectedItem?.id}
  isCreateMode={false}
  scopes={scopes}
  spheres={spheres}
  getScopeColor={getScopeColor}
  onUpdate={handleEventUpdate}
  onDelete={handleEventDelete}
/>
```

---

## Event History Display

### Loading History

When the modal opens with an existing event:

```javascript
useEffect(() => {
  if (show && eventId && !isCreateMode) {
    loadEvent();
    loadEventHistory();  // Fetch history from API
  }
}, [show, eventId, isCreateMode]);

const loadEventHistory = async () => {
  const historyData = await api.get(`/events/${eventId}/history`);
  setEntityHistory(historyData || []);
};
```

**Note:** The `api.get()` interceptor returns `response.data` directly, so no `.data` access needed.

### Rendering History

The history section is collapsible and shows:
- Total change count
- Timeline of changes (newest first)
- Expandable entries with details

```jsx
<div className="reasoning-history-card">
  <button 
    className="reasoning-history-header"
    onClick={() => setHistoryExpanded(!historyExpanded)}
  >
    <span>Change History</span>
    <span>{historyCount} changes</span>
  </button>
  
  {historyExpanded && (
    <div className="reasoning-timeline">
      {entityHistory.map((entry, idx) => (
        <HistoryEntry key={entry.history_id} entry={entry} />
      ))}
    </div>
  )}
</div>
```

### History Entry Display

Each entry shows:
- **Change icon** (created, deleted, classified, updated)
- **Change label** (e.g., "Title updated", "Classified")
- **Source indicator** (user icon, AI icon, or rule gear)
- **Timestamp**
- **Expandable details** with old → new values

```javascript
// Get change type icon
const getChangeIcon = (changeType) => {
  switch (changeType) {
    case 'created': return 'bi-plus-circle';
    case 'deleted': return 'bi-trash';
    case 'classified': return 'bi-tag';
    default: return 'bi-pencil';
  }
};

// Format field values for display
const formatFieldValue = (fieldName, value) => {
  if (fieldName === 'scope_id') {
    const scope = scopes.find(s => s.id === value);
    return scope?.name || value;
  }
  // ... other field formatting
};
```

---

## Event API Service

### `eventApiService.js`

Handles conversion between frontend (camelCase) and backend (snake_case):

```javascript
// Convert backend → frontend
const toFrontend = (event) => ({
  id: event.event_id,
  eventId: event.event_id,
  title: event.title,
  startTime: event.start_time,
  endTime: event.end_time,
  allDay: event.is_all_day,
  sphereId: event.sphere_id,
  scopeId: event.scope_id,
  // ...
});

// Convert frontend → backend
const toBackend = (event) => {
  const result = {};
  if (event.title !== undefined) result.title = event.title;
  if (event.startTime !== undefined) result.start_time = event.startTime;
  if (event.allDay !== undefined) result.is_all_day = event.allDay;
  // ...
  return result;
};
```

### API Methods

```javascript
export const eventApiService = {
  getAll: async (filters) => { /* GET /api/events */ },
  getById: async (id) => { /* GET /api/events/{id} */ },
  create: async (event) => { /* POST /api/events */ },
  update: async (id, updates) => { /* PUT /api/events/{id} */ },
  delete: async (id) => { /* DELETE /api/events/{id} */ },
};
```

---

## Data Flow

### Creating an Event

```
User clicks time slot → handleCreateEventFromDrag()
                             ↓
                    setShowCreateModal(true)
                             ↓
         EventDetailModal opens (isCreateMode=true)
                             ↓
              User fills form, clicks "Create Event"
                             ↓
                      handleSave() called
                             ↓
              eventApiService.create(payload)
                             ↓
               POST /api/events → Backend
                             ↓
         Backend creates event + records history
                             ↓
              Returns { success: true, event_id }
                             ↓
                  Modal closes, calendar refreshes
```

### Updating an Event

```
User clicks event → handleItemClick(item)
                           ↓
         setSelectedItem(item), setShowItemModal(true)
                           ↓
         EventDetailModal opens with eventId
                           ↓
       useEffect triggers loadEvent() + loadEventHistory()
                           ↓
         GET /api/events/{id} + GET /api/events/{id}/history
                           ↓
              Form populated, history displayed
                           ↓
          User makes changes, clicks "Save Changes"
                           ↓
                    handleSave() called
                           ↓
           eventApiService.update(eventId, payload)
                           ↓
             PUT /api/events/{id} → Backend
                           ↓
   Backend updates event + records history for each changed field
                           ↓
                Returns { success: true }
                           ↓
         loadEventHistory() refreshes history display
```

---

## Styling

### CSS Classes (in `index.css`)

```css
/* History card container */
.reasoning-history-card { ... }

/* Collapsible header */
.reasoning-history-header { ... }
.reasoning-history-header.expanded { ... }

/* Timeline of entries */
.reasoning-timeline { ... }

/* Individual entry */
.reasoning-entry { ... }
.reasoning-entry.expanded { ... }

/* Entry summary row */
.reasoning-entry-summary { ... }

/* Entry details (old/new values) */
.reasoning-entry-details { ... }
.entry-diff { ... }
.diff-item { ... }
.diff-old { ... }
.diff-new { ... }
```

---

## Future Enhancements

1. **Real-time history updates** - WebSocket for live history streaming
2. **Undo/Redo** - Use history to restore previous states
3. **AI attribution** - Show Argus icon for AI-driven changes
4. **Batch history view** - See all changes across entities in a session
5. **History filtering** - Filter by change type, source, date range

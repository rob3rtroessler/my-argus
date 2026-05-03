-- Seed 002: Wedding Tasks and Events
-- Wedding in Germany planning tasks and calendar events
-- 
-- Run after: 001_default_data.sql and 002_events_table.sql migration

-- ============================================================================
-- WEDDING TASKS (Family/Wedding in Germany)
-- ============================================================================

INSERT INTO tasks (user_id, title, description, status, priority, energy_level, scope_id, sphere_id, due_date)
VALUES 
    -- Planning tasks
    (1, 'Finalize Guest List', 'Complete the final guest list for the wedding', 
     'pending', 'high', 'high_focus', 'scp_family_wedding_de', 'sph_family', CURRENT_DATE + 14),
    
    (1, 'Create RSVP Form', 'Set up online RSVP form for guests', 
     'pending', 'high', 'medium', 'scp_family_wedding_de', 'sph_family', CURRENT_DATE + 21),
    
    (1, 'Reach out to all guests', 'Send save-the-dates and RSVP links to all guests', 
     'pending', 'high', 'medium', 'scp_family_wedding_de', 'sph_family', CURRENT_DATE + 30),
    
    (1, 'Follow up with guests', 'Follow up with guests who have not responded to RSVP', 
     'pending', 'medium', 'low_energy', 'scp_family_wedding_de', 'sph_family', CURRENT_DATE + 60),
    
    -- Vendor tasks
    (1, 'Pay 900 Euro deposit', 'Pay deposit for wedding venue', 
     'pending', 'urgent', 'low_energy', 'scp_family_wedding_de', 'sph_family', CURRENT_DATE + 7),
    
    (1, 'Find photographer', 'Research and book wedding photographer', 
     'pending', 'high', 'high_focus', 'scp_family_wedding_de', 'sph_family', CURRENT_DATE + 45),
    
    (1, 'Find DJ', 'Research and book DJ for wedding reception', 
     'pending', 'medium', 'medium', 'scp_family_wedding_de', 'sph_family', CURRENT_DATE + 60)
ON CONFLICT DO NOTHING;

-- ============================================================================
-- EVENTS
-- ============================================================================

-- Wedding Day - August 16, 2026
INSERT INTO events (user_id, title, description, location, start_time, end_time, all_day, scope_id, sphere_id, event_type, status, optimization_status, reasoning_history)
VALUES (
    1, 
    'Wedding Day!', 
    'Wedding celebration in Germany',
    'Germany',
    '2026-08-16 14:00:00',
    '2026-08-16 23:59:00',
    false,
    'scp_family_wedding_de',
    'sph_family',
    'event',
    'confirmed',
    'manual_init',
    '[{"timestamp": "2026-01-15T10:00:00Z", "input_type": "manual", "change_type": "init", "title": "Wedding Day!", "start_time": "2026-08-16T14:00:00", "status": "confirmed", "event_type": "event", "scope_id": "scp_family_wedding_de", "sphere_id": "sph_family"}]'::jsonb
)
ON CONFLICT DO NOTHING;

-- Recurring work schedule - Monday to Friday 8:30-17:30
-- RRULE format: FREQ=WEEKLY;BYDAY=MO,TU,WE,TH,FR
INSERT INTO events (user_id, title, description, start_time, end_time, all_day, scope_id, sphere_id, event_type, recurrence_rule, status, optimization_status, reasoning_history)
VALUES (
    1,
    'Work',
    'Regular work hours at CodaMetrix',
    '2026-02-02 08:30:00',
    '2026-02-02 17:30:00',
    false,
    'scp_codametrix_misc',
    'sph_codametrix',
    'work_block',
    'FREQ=WEEKLY;BYDAY=MO,TU,WE,TH,FR',
    'confirmed',
    'manual_init',
    '[{"timestamp": "2026-01-15T10:00:00Z", "input_type": "manual", "change_type": "init", "title": "Work", "start_time": "2026-02-02T08:30:00", "end_time": "2026-02-02T17:30:00", "status": "confirmed", "event_type": "work_block", "scope_id": "scp_codametrix_misc", "sphere_id": "sph_codametrix"}]'::jsonb
)
ON CONFLICT DO NOTHING;

-- Done!
SELECT 'Seed 002 complete - Wedding tasks and events added!' as status;

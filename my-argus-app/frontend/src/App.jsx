import React, { useState, useEffect } from 'react';
import { HashRouter, Routes, Route } from 'react-router-dom';
import { Spinner, Container, Alert } from 'react-bootstrap';

// Layouts & Pages
import DashboardLayout from '@/layouts/DashboardLayout';
import HomePage from '@/pages/HomePage';
import CalendarPage from '@/pages/CalendarPage';
import SpheresPage from '@/pages/SpheresPage';
import ScopeDetailPage from '@/pages/ScopeDetailPage';
import ZettelkastenPage from '@/pages/ZettelkastenPage';
import TasksPage from '@/pages/TasksPage';
import MessagesPage from '@/pages/MessagesPage';
import ContextPage from '@/pages/ContextPage';
import DecisionsPage from '@/pages/DecisionsPage';
import LogsPage from '@/pages/LogsPage';

// Services
import api from '@/services/api';

function App() {
  const [user, setUser] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);

  useEffect(() => {
    // Fetch current user on mount
    api.get('/me')
      .then(data => {
        setUser(data);
        setLoading(false);
      })
      .catch(err => {
        console.error('Failed to fetch user:', err);
        setError('Could not authenticate. Check your connection.');
        setLoading(false);
      });
  }, []);

  if (loading) {
    return (
      <Container className="vh-100 d-flex align-items-center justify-content-center">
        <div className="text-center">
          <Spinner animation="border" variant="primary" className="mb-2" />
          <p className="text-muted">Loading My Argus...</p>
        </div>
      </Container>
    );
  }

  if (error) {
    return (
      <Container className="vh-100 d-flex align-items-center justify-content-center">
        <Alert variant="danger" className="shadow-sm">
          <Alert.Heading>Connection Error</Alert.Heading>
          <p>{error}</p>
          <hr />
          <div className="d-flex justify-content-end">
            <button className="btn btn-outline-danger btn-sm" onClick={() => window.location.reload()}>
              Retry
            </button>
          </div>
        </Alert>
      </Container>
    );
  }

  return (
    <HashRouter>
      <Routes>
        <Route path="/" element={<DashboardLayout user={user} />}>
          <Route index element={<HomePage />} />
          <Route path="calendar" element={<CalendarPage />} />
          <Route path="spheres" element={<SpheresPage />} />
          <Route path="scopes/:scopeId" element={<ScopeDetailPage />} />
          <Route path="zettelkasten" element={<ZettelkastenPage />} />
          <Route path="zettelkasten/:zettelId" element={<div className="p-4">Note detail view coming soon...</div>} />
          <Route path="tasks" element={<TasksPage />} />
          <Route path="messages" element={<MessagesPage />} />
          <Route path="context" element={<ContextPage />} />
          <Route path="decisions" element={<DecisionsPage />} />
          <Route path="logs" element={<LogsPage />} />
          {/* Legacy routes redirect */}
          <Route path="buckets" element={<SpheresPage />} />
          <Route path="buckets/:bucketId" element={<div className="p-4">Redirecting to scopes...</div>} />
          <Route path="*" element={<div className="p-4 text-danger">404 Not Found</div>} />
        </Route>
      </Routes>
    </HashRouter>
  );
}

export default App;

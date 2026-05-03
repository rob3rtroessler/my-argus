import React from 'react';
import { HashRouter, Routes, Route } from 'react-router-dom';
import { Spinner, Container } from 'react-bootstrap';

// Auth
import { AuthProvider, useAuth } from '@/context/AuthContext';

// Layouts & Pages
import DashboardLayout from '@/layouts/DashboardLayout';
import LoginPage from '@/pages/LoginPage';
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
import AccountsPage from '@/pages/AccountsPage';

/**
 * Main app content - uses auth context
 */
function AppContent() {
  const { user, isLoading, isAuthenticated } = useAuth();

  if (isLoading) {
    return (
      <Container className="vh-100 d-flex align-items-center justify-content-center">
        <div className="text-center">
          <Spinner animation="border" variant="primary" className="mb-2" />
          <p className="text-muted">Loading Argus...</p>
        </div>
      </Container>
    );
  }

  return (
    <Routes>
      {/* Login page - accessible to everyone */}
      <Route path="/login" element={<LoginPage />} />
      
      {/* Main app - works for both authenticated and unauthenticated (dev mode) */}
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
          <Route path="accounts" element={<AccountsPage />} />
        {/* Legacy routes redirect */}
        <Route path="buckets" element={<SpheresPage />} />
        <Route path="buckets/:bucketId" element={<div className="p-4">Redirecting to scopes...</div>} />
        <Route path="*" element={<div className="p-4 text-danger">404 Not Found</div>} />
      </Route>
    </Routes>
  );
}

function App() {
  return (
    <AuthProvider>
      <HashRouter>
        <AppContent />
      </HashRouter>
    </AuthProvider>
  );
}

export default App;

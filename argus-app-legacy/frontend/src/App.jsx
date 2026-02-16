import React, { useState, useEffect } from 'react';
import { HashRouter, Routes, Route } from 'react-router-dom';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
// import { ReactQueryDevtools } from '@tanstack/react-query-devtools';
import { Spinner, Container, Alert } from 'react-bootstrap';

// Layouts & Pages
import DashboardLayout from '@/layouts/DashboardLayout';
import CodingQualityPage from '@/pages/CodingQualityPage';
import FeedbackLoopPage from '@/pages/FeedbackLoopPage';
import EMAnalyticsPage from '@/pages/EMAnalyticsPage';
import QualityReportPage from '@/modules/quality-report/pages/QualityReportPage';
import CustomerValidationPage from '@/modules/customer-validation/pages/CustomerValidationPage';
import CuratorPage from '@/pages/CuratorPage';

// Services
import api from '@/services/api';

// Create a client
const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      refetchOnWindowFocus: false, // Disable aggressive refetching
      retry: 1,
      staleTime: 5 * 60 * 1000, // 5 minutes cache by default
    },
  },
});

function App() {
  const [user, setUser] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);

  useEffect(() => {
    // Initial user fetch (could be moved to a useUser hook later)
    api.get('/me')
      .then(data => {
        setUser(data.current_user);
        setLoading(false);
      })
      .catch(err => {
        console.error('Failed to fetch user:', err);
        setError('Could not authenticate session.');
        setLoading(false);
      });
  }, []);

  if (loading) {
    return (
      <Container className="vh-100 d-flex align-items-center justify-content-center">
        <div className="text-center">
          <Spinner animation="border" variant="primary" className="mb-2" />
          <p className="text-muted">Loading Argus...</p>
        </div>
      </Container>
    );
  }

  if (error) {
    return (
      <Container className="vh-100 d-flex align-items-center justify-content-center">
        <Alert variant="danger" className="shadow-sm">
          <Alert.Heading>Authentication Error</Alert.Heading>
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
    <QueryClientProvider client={queryClient}>
      <HashRouter>
        <Routes>
          <Route path="/" element={<DashboardLayout user={user} />}>
            <Route index element={<CodingQualityPage />} />
            <Route path="quality-report" element={<QualityReportPage />} />
            <Route path="customer-validation" element={<CustomerValidationPage />} />
            <Route path="em-analytics" element={<EMAnalyticsPage />} />
            <Route path="feedback-loop" element={<FeedbackLoopPage />} />
            <Route path="curator" element={<CuratorPage />} />
            <Route path="settings" element={<div className="p-4">Settings Placeholder</div>} />
            <Route path="*" element={<div className="p-4 text-danger">404 Not Found</div>} />
          </Route>
        </Routes>
      </HashRouter>
      {/* <ReactQueryDevtools initialIsOpen={false} /> */}
    </QueryClientProvider>
  );
}

export default App;

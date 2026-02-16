import axios from 'axios';

// Create axios instance with default config
const api = axios.create({
  baseURL: '/api', // Proxy will handle the rest
  timeout: 30000,  // 30s timeout
  headers: {
    'Content-Type': 'application/json',
  },
});

// Add response interceptor for error handling
api.interceptors.response.use(
  (response) => {
    return response.data; // Return just the data object, not the full axios response
  },
  (error) => {
    // Standardize error format
    const message = error.response?.data?.detail || error.message || 'An unknown error occurred';
    console.error('[API Error]', message);
    return Promise.reject({ ...error, message });
  }
);

export default api;


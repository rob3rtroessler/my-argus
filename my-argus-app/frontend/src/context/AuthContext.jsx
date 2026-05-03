/**
 * AuthContext - Authentication State Management
 * 
 * Provides:
 * - Current user state (loaded from /api/auth/me)
 * - Loading state during auth check
 * - Login/logout functions
 * - isAuthenticated flag
 */

import React, { createContext, useContext, useState, useEffect, useCallback } from 'react';

const AuthContext = createContext(null);

// API base - in dev mode, Vite proxies /api to the backend
const API_BASE = '/api';

// Backend URL for OAuth redirects (browser navigation, not fetch)
const BACKEND_URL = import.meta.env.PROD ? '' : 'http://localhost:8000';

export function AuthProvider({ children }) {
  const [user, setUser] = useState(null);
  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState(null);

  /**
   * Check if user is authenticated by calling /api/auth/me
   */
  const checkAuth = useCallback(async () => {
    try {
      setIsLoading(true);
      setError(null);
      
      const response = await fetch(`${API_BASE}/auth/me`, {
        credentials: 'include', // Important: send cookies
      });
      
      if (response.ok) {
        const userData = await response.json();
        setUser(userData);
        console.log('[Auth] User authenticated:', userData.email);
      } else if (response.status === 401) {
        // Not authenticated - this is expected for logged-out users
        setUser(null);
        console.log('[Auth] User not authenticated');
      } else {
        throw new Error(`Auth check failed: ${response.status}`);
      }
    } catch (err) {
      console.error('[Auth] Auth check error:', err);
      setError(err.message);
      setUser(null);
    } finally {
      setIsLoading(false);
    }
  }, []);

  /**
   * Redirect to Google OAuth login
   * Goes directly to backend (not through proxy) for proper OAuth redirect handling
   */
  const login = useCallback(() => {
    window.location.href = `${BACKEND_URL}/api/auth/google/login`;
  }, []);

  /**
   * Log out by calling backend and clearing state
   */
  const logout = useCallback(async () => {
    try {
      await fetch(`${API_BASE}/auth/logout`, {
        method: 'POST',
        credentials: 'include',
      });
      setUser(null);
      console.log('[Auth] User logged out');
      // Optionally redirect to login page
      // window.location.href = '/login';
    } catch (err) {
      console.error('[Auth] Logout error:', err);
    }
  }, []);

  // Check auth status on mount
  useEffect(() => {
    checkAuth();
  }, [checkAuth]);

  const value = {
    user,
    isLoading,
    isAuthenticated: !!user,
    error,
    login,
    logout,
    refreshAuth: checkAuth,
  };

  return (
    <AuthContext.Provider value={value}>
      {children}
    </AuthContext.Provider>
  );
}

/**
 * Hook to access auth context
 */
export function useAuth() {
  const context = useContext(AuthContext);
  if (!context) {
    throw new Error('useAuth must be used within an AuthProvider');
  }
  return context;
}

export default AuthContext;

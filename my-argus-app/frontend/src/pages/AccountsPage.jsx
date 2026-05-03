/**
 * AccountsPage - Manage Connected Google Accounts
 * 
 * Allows users to connect multiple Gmail/Calendar accounts
 * for syncing emails and events into Argus.
 */

import React, { useState, useEffect } from 'react';
import { useSearchParams } from 'react-router-dom';
import { Alert, Spinner } from 'react-bootstrap';
import { useAuth } from '@/context/AuthContext';
import api from '@/services/api';

const AccountsPage = () => {
  const { user, isAuthenticated } = useAuth();
  const [searchParams] = useSearchParams();
  const [accounts, setAccounts] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);
  const [success, setSuccess] = useState(null);

  // Check for success/error in URL params
  useEffect(() => {
    if (searchParams.get('success')) {
      setSuccess('Account connected successfully!');
      setTimeout(() => setSuccess(null), 5000);
    }
    if (searchParams.get('error')) {
      setError(`Connection failed: ${searchParams.get('error')}`);
    }
  }, [searchParams]);

  // Load connected accounts
  useEffect(() => {
    loadAccounts();
  }, []);

  const loadAccounts = async () => {
    try {
      setLoading(true);
      const data = await api.get('/accounts');
      setAccounts(data);
    } catch (err) {
      console.error('Failed to load accounts:', err);
      setError('Failed to load connected accounts');
    } finally {
      setLoading(false);
    }
  };

  const connectAccount = () => {
    // Redirect to backend OAuth flow
    window.location.href = 'http://localhost:8000/api/accounts/connect';
  };

  const disconnectAccount = async (accountId) => {
    if (!confirm('Are you sure you want to disconnect this account?')) return;
    
    try {
      await api.delete(`/accounts/${accountId}`);
      setAccounts(accounts.filter(a => a.account_id !== accountId));
      setSuccess('Account disconnected');
      setTimeout(() => setSuccess(null), 3000);
    } catch (err) {
      setError('Failed to disconnect account');
    }
  };

  if (!isAuthenticated) {
    return (
      <div className="accounts-page">
        <div className="accounts-container">
          <h2>Connected Accounts</h2>
          <p className="text-muted">Please sign in to manage connected accounts.</p>
        </div>
      </div>
    );
  }

  return (
    <div className="accounts-page">
      <div className="accounts-container">
        {/* Primary Account Section */}
        <div className="primary-account-section">
          <div className="section-label">Your Argus Account</div>
          <div className="primary-account-card">
            <div className="account-info">
              <div className="account-avatar primary">
                {user?.picture ? (
                  <img src={user.picture} alt={user.name} />
                ) : (
                  <i className="bi bi-person-circle"></i>
                )}
              </div>
              <div className="account-details">
                <div className="account-name">{user?.name || 'User'}</div>
                <div className="account-email">{user?.email}</div>
                <div className="account-meta">
                  <span className="badge-primary">Primary Account</span>
                  <span className="badge-auth">Signed in with Google</span>
                </div>
              </div>
            </div>
          </div>
        </div>

        {/* Connected Accounts Section */}
        <div className="connected-accounts-section">
          <div className="accounts-header">
            <div>
              <div className="section-label">Connected Accounts for Syncing</div>
              <p className="text-muted">
                Connect additional Gmail and Calendar accounts to sync their emails and events into Argus.
              </p>
            </div>
            <button className="btn-connect-account" onClick={connectAccount}>
              <svg viewBox="0 0 24 24" width="18" height="18">
                <path fill="#4285F4" d="M22.56 12.25c0-.78-.07-1.53-.2-2.25H12v4.26h5.92c-.26 1.37-1.04 2.53-2.21 3.31v2.77h3.57c2.08-1.92 3.28-4.74 3.28-8.09z"/>
                <path fill="#34A853" d="M12 23c2.97 0 5.46-.98 7.28-2.66l-3.57-2.77c-.98.66-2.23 1.06-3.71 1.06-2.86 0-5.29-1.93-6.16-4.53H2.18v2.84C3.99 20.53 7.7 23 12 23z"/>
                <path fill="#FBBC05" d="M5.84 14.09c-.22-.66-.35-1.36-.35-2.09s.13-1.43.35-2.09V7.07H2.18C1.43 8.55 1 10.22 1 12s.43 3.45 1.18 4.93l2.85-2.22.81-.62z"/>
                <path fill="#EA4335" d="M12 5.38c1.62 0 3.06.56 4.21 1.64l3.15-3.15C17.45 2.09 14.97 1 12 1 7.7 1 3.99 3.47 2.18 7.07l3.66 2.84c.87-2.6 3.3-4.53 6.16-4.53z"/>
              </svg>
              Connect Account
            </button>
          </div>

        {success && <Alert variant="success" dismissible onClose={() => setSuccess(null)}>{success}</Alert>}
        {error && <Alert variant="danger" dismissible onClose={() => setError(null)}>{error}</Alert>}

        {loading ? (
          <div className="accounts-loading">
            <Spinner animation="border" size="sm" />
            <span>Loading accounts...</span>
          </div>
        ) : accounts.length === 0 ? (
          <div className="accounts-empty">
            <i className="bi bi-inbox"></i>
            <h4>No connected accounts</h4>
            <p>Connect a Google account to start syncing your emails and calendar events.</p>
          </div>
        ) : (
          <div className="accounts-list">
            {accounts.map(account => (
              <div key={account.account_id} className="account-card">
                <div className="account-info">
                  <div className="account-avatar">
                    {account.picture ? (
                      <img src={account.picture} alt={account.name} />
                    ) : (
                      <i className="bi bi-person-circle"></i>
                    )}
                  </div>
                  <div className="account-details">
                    <div className="account-name">{account.name || account.email}</div>
                    <div className="account-email">{account.email}</div>
                    <div className="account-meta">
                      {account.sync_gmail && <span className="badge-sync">Gmail</span>}
                      {account.sync_calendar && <span className="badge-sync">Calendar</span>}
                      {account.last_gmail_sync_at && (
                        <span className="sync-time">
                          Last sync: {new Date(account.last_gmail_sync_at).toLocaleDateString()}
                        </span>
                      )}
                    </div>
                  </div>
                </div>
                <div className="account-actions">
                  <button 
                    className="btn-disconnect"
                    onClick={() => disconnectAccount(account.account_id)}
                  >
                    <i className="bi bi-x-lg"></i>
                    Disconnect
                  </button>
                </div>
              </div>
            ))}
          </div>
        )}
        </div>
      </div>

      <style>{`
        .accounts-page {
          padding: 32px;
          max-width: 800px;
          margin: 0 auto;
        }

        .accounts-container {
          display: flex;
          flex-direction: column;
          gap: 24px;
        }

        .section-label {
          font-size: 0.75rem;
          font-weight: 600;
          text-transform: uppercase;
          letter-spacing: 0.5px;
          color: #6b7280;
          margin-bottom: 12px;
        }

        .primary-account-section {
          background: white;
          border-radius: 12px;
          padding: 20px 24px;
          box-shadow: 0 1px 3px rgba(0,0,0,0.1);
        }

        .primary-account-card {
          display: flex;
          justify-content: space-between;
          align-items: center;
        }

        .primary-account-card .account-avatar.primary {
          width: 56px;
          height: 56px;
          border: 3px solid #6366f1;
        }

        .badge-primary {
          font-size: 0.7rem;
          padding: 2px 8px;
          background: #6366f1;
          color: white;
          border-radius: 12px;
          font-weight: 500;
        }

        .badge-auth {
          font-size: 0.7rem;
          padding: 2px 8px;
          background: #f3f4f6;
          color: #6b7280;
          border-radius: 12px;
          font-weight: 500;
        }

        .connected-accounts-section {
          background: white;
          border-radius: 12px;
          padding: 20px 24px;
          box-shadow: 0 1px 3px rgba(0,0,0,0.1);
        }

        .accounts-header {
          display: flex;
          justify-content: space-between;
          align-items: flex-start;
          margin-bottom: 20px;
          padding-bottom: 16px;
          border-bottom: 1px solid #e5e7eb;
        }

        .accounts-header p {
          margin: 4px 0 0 0;
          font-size: 0.85rem;
        }

        .btn-connect-account {
          display: flex;
          align-items: center;
          gap: 8px;
          padding: 10px 16px;
          background: white;
          border: 1px solid #e5e7eb;
          border-radius: 8px;
          font-size: 0.9rem;
          font-weight: 500;
          cursor: pointer;
          transition: all 0.2s;
        }

        .btn-connect-account:hover {
          background: #f9fafb;
          border-color: #d1d5db;
          box-shadow: 0 2px 4px rgba(0,0,0,0.05);
        }

        .accounts-loading {
          display: flex;
          align-items: center;
          gap: 12px;
          padding: 40px;
          justify-content: center;
          color: #6b7280;
        }

        .accounts-empty {
          text-align: center;
          padding: 60px 20px;
          color: #6b7280;
        }

        .accounts-empty i {
          font-size: 3rem;
          margin-bottom: 16px;
          opacity: 0.5;
        }

        .accounts-empty h4 {
          margin: 0 0 8px 0;
          color: #374151;
        }

        .accounts-empty p {
          margin: 0;
          font-size: 0.9rem;
        }

        .accounts-list {
          display: flex;
          flex-direction: column;
          gap: 12px;
        }

        .account-card {
          display: flex;
          justify-content: space-between;
          align-items: center;
          padding: 16px;
          background: #f9fafb;
          border-radius: 8px;
          border: 1px solid #e5e7eb;
        }

        .account-info {
          display: flex;
          align-items: center;
          gap: 12px;
        }

        .account-avatar {
          width: 48px;
          height: 48px;
          border-radius: 50%;
          overflow: hidden;
          background: #e5e7eb;
          display: flex;
          align-items: center;
          justify-content: center;
        }

        .account-avatar img {
          width: 100%;
          height: 100%;
          object-fit: cover;
        }

        .account-avatar i {
          font-size: 2rem;
          color: #9ca3af;
        }

        .account-name {
          font-weight: 600;
          color: #111827;
        }

        .account-email {
          font-size: 0.85rem;
          color: #6b7280;
        }

        .account-meta {
          display: flex;
          gap: 8px;
          margin-top: 4px;
          align-items: center;
        }

        .badge-sync {
          font-size: 0.7rem;
          padding: 2px 8px;
          background: #dbeafe;
          color: #1d4ed8;
          border-radius: 12px;
          font-weight: 500;
        }

        .sync-time {
          font-size: 0.75rem;
          color: #9ca3af;
        }

        .btn-disconnect {
          display: flex;
          align-items: center;
          gap: 4px;
          padding: 6px 12px;
          background: transparent;
          border: 1px solid #e5e7eb;
          border-radius: 6px;
          font-size: 0.8rem;
          color: #6b7280;
          cursor: pointer;
          transition: all 0.2s;
        }

        .btn-disconnect:hover {
          background: #fef2f2;
          border-color: #fecaca;
          color: #dc2626;
        }
      `}</style>
    </div>
  );
};

export default AccountsPage;

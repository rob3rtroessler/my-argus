# Databricks notebook source
# MAGIC %sql
# MAGIC -- Emails table (Delta Lake)
# MAGIC -- Adjust the database/schema name as needed before running (e.g., `USE my_catalog.my_schema;`)
# MAGIC -- This schema is designed for storing messages synced from Gmail, including headers, recipients,
# MAGIC -- body variants, labels, and attachment metadata.
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS dev.core.emails (
# MAGIC   -- Stable Gmail identifiers
# MAGIC   email_id STRING NOT NULL,           -- Gmail message id (unique per message)
# MAGIC   thread_id STRING,                   -- Gmail thread id
# MAGIC
# MAGIC   -- Header fields
# MAGIC   subject STRING,
# MAGIC   from_name STRING,
# MAGIC   from_email STRING,
# MAGIC   reply_to STRING,
# MAGIC   in_reply_to STRING,                 -- Message-Id this email replies to
# MAGIC   references ARRAY<STRING>,           -- Message-Ids in the References header
# MAGIC
# MAGIC   -- Recipients
# MAGIC   to_recipients ARRAY<STRING>,        -- RFC5322 email addresses
# MAGIC   cc_recipients ARRAY<STRING>,
# MAGIC   bcc_recipients ARRAY<STRING>,
# MAGIC
# MAGIC   -- Times
# MAGIC   sent_at TIMESTAMP,                  -- Date header
# MAGIC   received_at TIMESTAMP,              -- Server receipt (if available)
# MAGIC   gmail_internal_date TIMESTAMP,      -- Gmail internalDate (ms since epoch) mapped to TIMESTAMP
# MAGIC   received_date DATE,                 -- Derived for partitioning
# MAGIC
# MAGIC   -- Content
# MAGIC   snippet STRING,                     -- Gmail snippet
# MAGIC   body_text STRING,                   -- Plaintext body
# MAGIC   body_html STRING,                   -- HTML body
# MAGIC   raw_headers STRING,                 -- Raw headers if you choose to persist them
# MAGIC
# MAGIC   -- Labels & flags
# MAGIC   labels ARRAY<STRING>,               -- Gmail label names
# MAGIC   is_read BOOLEAN,
# MAGIC   is_starred BOOLEAN,
# MAGIC   importance STRING,                  -- e.g., 'high' if parsed from headers (optional)
# MAGIC   spam_flag BOOLEAN,                  -- If message is marked as spam
# MAGIC
# MAGIC   -- Size/metrics
# MAGIC   message_size_bytes BIGINT,
# MAGIC
# MAGIC   -- Attachments
# MAGIC   has_attachments BOOLEAN,
# MAGIC   attachments ARRAY<STRUCT<
# MAGIC     filename STRING,
# MAGIC     mime_type STRING,
# MAGIC     size_bytes BIGINT,
# MAGIC     attachment_id STRING              -- Gmail attachment id for retrieval
# MAGIC   >>,
# MAGIC
# MAGIC   -- Gmail change tracking
# MAGIC   gmail_history_id STRING,
# MAGIC
# MAGIC   -- Operational metadata
# MAGIC   created_at TIMESTAMP,
# MAGIC   updated_at TIMESTAMP
# MAGIC )
# MAGIC USING delta
# MAGIC PARTITIONED BY (received_date)
# MAGIC TBLPROPERTIES (
# MAGIC   'delta.columnMapping.mode' = 'name',
# MAGIC   'delta.minReaderVersion' = '2',
# MAGIC   'delta.minWriterVersion' = '5'
# MAGIC );
# MAGIC
# MAGIC -- Optional constraints & comments (uncomment to enforce in environments that support them)
# MAGIC -- ALTER TABLE gmail_emails SET TBLPROPERTIES ('quality' = 'silver');
# MAGIC -- ALTER TABLE gmail_emails ALTER COLUMN email_id COMMENT 'Gmail message id';
# MAGIC -- ALTER TABLE gmail_emails ADD CONSTRAINT email_id_not_null CHECK (email_id IS NOT NULL) NOT ENFORCED;
# MAGIC
# MAGIC -- Suggested upsert key for ingestion from Gmail API: email_id
# MAGIC -- Suggested dedupe key within a thread: (thread_id, email_id)
# MAGIC
# MAGIC -- Insert 3 dummy rows for testing
# MAGIC INSERT INTO dev.core.emails VALUES
# MAGIC (
# MAGIC   '18c5f2a3b4d5e6f7',                                    -- email_id
# MAGIC   'thread_001',                                          -- thread_id
# MAGIC   'Welcome to Our Service',                              -- subject
# MAGIC   'Support Team',                                        -- from_name
# MAGIC   'support@example.com',                                 -- from_email
# MAGIC   NULL,                                                  -- reply_to
# MAGIC   NULL,                                                  -- in_reply_to
# MAGIC   NULL,                                                  -- references
# MAGIC   array('user@gmail.com'),                               -- to_recipients
# MAGIC   NULL,                                                  -- cc_recipients
# MAGIC   NULL,                                                  -- bcc_recipients
# MAGIC   timestamp('2025-11-15 09:30:00'),                      -- sent_at
# MAGIC   timestamp('2025-11-15 09:30:15'),                      -- received_at
# MAGIC   timestamp('2025-11-15 09:30:15'),                      -- gmail_internal_date
# MAGIC   date('2025-11-15'),                                    -- received_date
# MAGIC   'Welcome to our platform! We are excited to have you on board.',  -- snippet
# MAGIC   'Hello,\n\nWelcome to our platform! We are excited to have you on board.\n\nBest regards,\nSupport Team',  -- body_text
# MAGIC   '<html><body><p>Hello,</p><p>Welcome to our platform! We are excited to have you on board.</p><p>Best regards,<br>Support Team</p></body></html>',  -- body_html
# MAGIC   NULL,                                                  -- raw_headers
# MAGIC   array('INBOX', 'UNREAD'),                              -- labels
# MAGIC   false,                                                 -- is_read
# MAGIC   false,                                                 -- is_starred
# MAGIC   NULL,                                                  -- importance
# MAGIC   false,                                                 -- spam_flag
# MAGIC   4523,                                                  -- message_size_bytes
# MAGIC   false,                                                 -- has_attachments
# MAGIC   NULL,                                                  -- attachments
# MAGIC   '12345',                                               -- gmail_history_id
# MAGIC   current_timestamp(),                                   -- created_at
# MAGIC   NULL                                                   -- updated_at
# MAGIC ),
# MAGIC (
# MAGIC   '18c5f2a3b4d5e6f8',                                    -- email_id
# MAGIC   'thread_002',                                          -- thread_id
# MAGIC   'Your Invoice for November',                           -- subject
# MAGIC   'Billing Department',                                  -- from_name
# MAGIC   'billing@company.com',                                 -- from_email
# MAGIC   'billing@company.com',                                 -- reply_to
# MAGIC   NULL,                                                  -- in_reply_to
# MAGIC   NULL,                                                  -- references
# MAGIC   array('user@gmail.com'),                               -- to_recipients
# MAGIC   array('accounting@gmail.com'),                         -- cc_recipients
# MAGIC   NULL,                                                  -- bcc_recipients
# MAGIC   timestamp('2025-11-14 14:22:00'),                      -- sent_at
# MAGIC   timestamp('2025-11-14 14:22:10'),                      -- received_at
# MAGIC   timestamp('2025-11-14 14:22:10'),                      -- gmail_internal_date
# MAGIC   date('2025-11-14'),                                    -- received_date
# MAGIC   'Please find attached your invoice for November 2025.',  -- snippet
# MAGIC   'Dear Customer,\n\nPlease find attached your invoice for November 2025.\n\nTotal Amount: $149.99\n\nThank you for your business.\n\nBilling Department',  -- body_text
# MAGIC   '<html><body><p>Dear Customer,</p><p>Please find attached your invoice for November 2025.</p><p>Total Amount: $149.99</p><p>Thank you for your business.</p><p>Billing Department</p></body></html>',  -- body_html
# MAGIC   NULL,                                                  -- raw_headers
# MAGIC   array('INBOX', 'IMPORTANT'),                           -- labels
# MAGIC   true,                                                  -- is_read
# MAGIC   true,                                                  -- is_starred
# MAGIC   'high',                                                -- importance
# MAGIC   false,                                                 -- spam_flag
# MAGIC   8934,                                                  -- message_size_bytes
# MAGIC   true,                                                  -- has_attachments
# MAGIC   array(
# MAGIC     named_struct('filename', 'invoice_nov_2025.pdf', 'mime_type', 'application/pdf', 'size_bytes', 45678, 'attachment_id', 'att_001')
# MAGIC   ),                                                     -- attachments
# MAGIC   '12346',                                               -- gmail_history_id
# MAGIC   current_timestamp(),                                   -- created_at
# MAGIC   NULL                                                   -- updated_at
# MAGIC ),
# MAGIC (
# MAGIC   '18c5f2a3b4d5e6f9',                                    -- email_id
# MAGIC   'thread_002',                                          -- thread_id (same thread as previous)
# MAGIC   'Re: Your Invoice for November',                       -- subject
# MAGIC   'John Doe',                                            -- from_name
# MAGIC   'user@gmail.com',                                      -- from_email
# MAGIC   NULL,                                                  -- reply_to
# MAGIC   '<msg-id-001@company.com>',                            -- in_reply_to
# MAGIC   array('<msg-id-001@company.com>'),                     -- references
# MAGIC   array('billing@company.com'),                          -- to_recipients
# MAGIC   array('accounting@gmail.com'),                         -- cc_recipients
# MAGIC   NULL,                                                  -- bcc_recipients
# MAGIC   timestamp('2025-11-14 15:45:00'),                      -- sent_at
# MAGIC   timestamp('2025-11-14 15:45:05'),                      -- received_at
# MAGIC   timestamp('2025-11-14 15:45:05'),                      -- gmail_internal_date
# MAGIC   date('2025-11-14'),                                    -- received_date
# MAGIC   'Thank you for the invoice. Payment will be processed shortly.',  -- snippet
# MAGIC   'Hi,\n\nThank you for the invoice. Payment will be processed shortly.\n\nBest regards,\nJohn Doe',  -- body_text
# MAGIC   '<html><body><p>Hi,</p><p>Thank you for the invoice. Payment will be processed shortly.</p><p>Best regards,<br>John Doe</p></body></html>',  -- body_html
# MAGIC   NULL,                                                  -- raw_headers
# MAGIC   array('SENT'),                                         -- labels
# MAGIC   true,                                                  -- is_read
# MAGIC   false,                                                 -- is_starred
# MAGIC   NULL,                                                  -- importance
# MAGIC   false,                                                 -- spam_flag
# MAGIC   3201,                                                  -- message_size_bytes
# MAGIC   false,                                                 -- has_attachments
# MAGIC   NULL,                                                  -- attachments
# MAGIC   '12347',                                               -- gmail_history_id
# MAGIC   current_timestamp(),                                   -- created_at
# MAGIC   NULL                                                   -- updated_at
# MAGIC );
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql 
# MAGIC
# MAGIC SELECT
# MAGIC                 email_id,
# MAGIC                 thread_id,
# MAGIC                 subject,
# MAGIC                 from_name,
# MAGIC                 from_email,
# MAGIC                 to_recipients,
# MAGIC                 cc_recipients,
# MAGIC                 sent_at,
# MAGIC                 received_at,
# MAGIC                 received_date,
# MAGIC                 snippet,
# MAGIC                 labels,
# MAGIC                 is_read,
# MAGIC                 is_starred,
# MAGIC                 has_attachments,
# MAGIC                 attachments,
# MAGIC                 message_size_bytes,
# MAGIC                 created_at
# MAGIC             FROM dev.core.emails

# COMMAND ----------


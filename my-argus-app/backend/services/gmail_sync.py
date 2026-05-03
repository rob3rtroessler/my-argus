"""
Gmail Sync Service

Fetches emails from Gmail and stores them in the messages table.
Supports batched syncing with pagination and date filters.
"""

import os
import logging
import base64
from datetime import datetime
from typing import List, Dict, Any, Optional, Callable

from backend.services.google_auth import build_gmail_service
from backend.queries.exec import run_sql

logger = logging.getLogger(__name__)


async def sync_emails_for_account(
    conn,
    account_id: int,
    user_id: int,
    access_token: str,
    refresh_token: str,
    max_results: int = 500,
    query: str = None,
    after_date: str = None,
    before_date: str = None,
    batch_size: int = 100,
    progress_callback: Callable[[int, int], None] = None,
) -> Dict[str, Any]:
    """
    Sync emails from Gmail for a connected account with batched pagination.
    
    Args:
        conn: Database connection
        account_id: Connected account ID
        user_id: User ID
        access_token: Gmail access token
        refresh_token: Gmail refresh token
        max_results: Total max emails to fetch (default 500)
        query: Optional Gmail search query (e.g., "is:unread", "label:INBOX")
        after_date: Fetch emails after this date (format: YYYY/MM/DD or YYYY-MM-DD)
        before_date: Fetch emails before this date (format: YYYY/MM/DD or YYYY-MM-DD)
        batch_size: How many to fetch per API call (max 500)
        progress_callback: Optional callback(fetched, total) for progress updates
    
    Returns:
        Dict with sync stats (fetched, new, updated, errors)
    """
    logger.info(f"[Gmail Sync] Starting sync for account {account_id}, user {user_id}")
    logger.info(f"[Gmail Sync] max_results={max_results}, after={after_date}, before={before_date}")
    
    # Build Gmail service
    gmail = build_gmail_service(access_token=access_token, refresh_token=refresh_token)
    
    # Build search query
    query_parts = []
    if query:
        query_parts.append(query)
    if after_date:
        # Convert YYYY-MM-DD to YYYY/MM/DD for Gmail
        date_str = after_date.replace("-", "/")
        query_parts.append(f"after:{date_str}")
    if before_date:
        date_str = before_date.replace("-", "/")
        query_parts.append(f"before:{date_str}")
    
    final_query = " ".join(query_parts) if query_parts else None
    logger.info(f"[Gmail Sync] Query: {final_query or '(all messages)'}")
    
    stats = {"fetched": 0, "new": 0, "updated": 0, "errors": 0, "total_found": 0}
    page_token = None
    all_message_refs = []
    
    # Phase 1: Collect all message IDs with pagination
    while len(all_message_refs) < max_results:
        list_params = {
            "userId": "me",
            "maxResults": min(batch_size, max_results - len(all_message_refs)),
        }
        if final_query:
            list_params["q"] = final_query
        if page_token:
            list_params["pageToken"] = page_token
        
        results = gmail.users().messages().list(**list_params).execute()
        messages = results.get("messages", [])
        
        if not messages:
            break
            
        all_message_refs.extend(messages)
        logger.info(f"[Gmail Sync] Collected {len(all_message_refs)} message refs...")
        
        page_token = results.get("nextPageToken")
        if not page_token:
            break
    
    stats["total_found"] = len(all_message_refs)
    logger.info(f"[Gmail Sync] Total messages to process: {stats['total_found']}")
    
    # Phase 2: Fetch full messages in batches
    for i, msg_ref in enumerate(all_message_refs):
        try:
            # Fetch full message
            msg = gmail.users().messages().get(
                userId="me",
                id=msg_ref["id"],
                format="full"
            ).execute()
            
            # Parse and store message
            is_new = await _store_message(conn, account_id, user_id, msg)
            stats["fetched"] += 1
            if is_new:
                stats["new"] += 1
            else:
                stats["updated"] += 1
            
            # Progress callback
            if progress_callback and (i + 1) % 10 == 0:
                progress_callback(stats["fetched"], stats["total_found"])
                
        except Exception as e:
            logger.error(f"[Gmail Sync] Error processing message {msg_ref['id']}: {e}")
            stats["errors"] += 1
    
    # Update last sync time
    await run_sql(
        conn,
        """
        UPDATE connected_accounts 
        SET last_gmail_sync_at = %(now)s
        WHERE account_id = %(account_id)s
        """,
        {
            "now": datetime.utcnow(),
            "account_id": account_id,
        }
    )
    
    logger.info(f"[Gmail Sync] Completed: {stats}")
    return stats


async def _store_message(conn, account_id: int, user_id: int, msg: Dict) -> bool:
    """
    Parse Gmail message and store/update in database.
    Returns True if new message, False if updated existing.
    
    Uses the new schema with:
    - scope_id as partition key (defaults to '_unclassified')
    - Separate gmail_* columns for Gmail state vs Argus state
    """
    msg_id = msg["id"]
    thread_id = msg.get("threadId")
    
    # Parse headers
    headers = {h["name"].lower(): h["value"] for h in msg.get("payload", {}).get("headers", [])}
    raw_headers = {h["name"]: h["value"] for h in msg.get("payload", {}).get("headers", [])}
    
    subject = headers.get("subject", "(no subject)")
    from_header = headers.get("from", "")
    to_header = headers.get("to", "")
    cc_header = headers.get("cc", "")
    bcc_header = headers.get("bcc", "")
    reply_to = headers.get("reply-to", "")
    
    # Parse from name/email
    from_name, from_email = _parse_email_address(from_header)
    
    # Parse to/cc/bcc lists (with names)
    to_emails, to_names = _parse_email_list_with_names(to_header)
    cc_emails, cc_names = _parse_email_list_with_names(cc_header) if cc_header else ([], [])
    bcc_emails = _parse_email_list(bcc_header) if bcc_header else []  # BCC names not needed
    
    # Parse date
    gmail_internal_date = None
    if msg.get("internalDate"):
        gmail_internal_date = datetime.fromtimestamp(int(msg["internalDate"]) / 1000)
    
    # Get snippet
    snippet = msg.get("snippet", "")
    
    # Parse labels
    label_ids = msg.get("labelIds", [])
    
    # Gmail state (what Gmail currently shows)
    gmail_is_unread = "UNREAD" in label_ids
    gmail_is_starred = "STARRED" in label_ids
    gmail_is_important = "IMPORTANT" in label_ids
    gmail_is_draft = "DRAFT" in label_ids
    gmail_is_sent = "SENT" in label_ids
    gmail_is_trash = "TRASH" in label_ids
    gmail_is_spam = "SPAM" in label_ids
    
    # Determine Gmail category
    gmail_category = None
    for label in label_ids:
        if label.startswith("CATEGORY_"):
            gmail_category = label.replace("CATEGORY_", "").lower()
            break
    
    # Size and history
    gmail_size_estimate = msg.get("sizeEstimate")
    gmail_history_id = msg.get("historyId")
    
    # Get body (improved extraction)
    body_text, body_html = _extract_body(msg.get("payload", {}))
    
    now = datetime.utcnow()
    
    # Check if message exists (need to include scope_id in lookup since it's part of PK)
    # For existing messages, we need to find by message_id and user_id
    existing = await run_sql(
        conn,
        "SELECT message_id, scope_id FROM messages WHERE message_id = %(msg_id)s AND user_id = %(user_id)s",
        {"msg_id": msg_id, "user_id": user_id}
    )
    
    if existing:
        # Update existing message - sync Gmail state, but preserve Argus state
        existing_scope_id = existing[0]["scope_id"]
        await run_sql(
            conn,
            """
            UPDATE messages SET
                gmail_labels = %(gmail_labels)s,
                gmail_is_unread = %(gmail_is_unread)s,
                gmail_is_starred = %(gmail_is_starred)s,
                gmail_is_important = %(gmail_is_important)s,
                gmail_is_draft = %(gmail_is_draft)s,
                gmail_is_sent = %(gmail_is_sent)s,
                gmail_is_trash = %(gmail_is_trash)s,
                gmail_is_spam = %(gmail_is_spam)s,
                gmail_category = %(gmail_category)s,
                gmail_history_id = %(gmail_history_id)s,
                gmail_last_synced = %(now)s,
                last_synced_at = %(now)s
            WHERE message_id = %(msg_id)s AND user_id = %(user_id)s AND scope_id = %(scope_id)s
            """,
            {
                "msg_id": msg_id,
                "user_id": user_id,
                "scope_id": existing_scope_id,
                "gmail_labels": label_ids,
                "gmail_is_unread": gmail_is_unread,
                "gmail_is_starred": gmail_is_starred,
                "gmail_is_important": gmail_is_important,
                "gmail_is_draft": gmail_is_draft,
                "gmail_is_sent": gmail_is_sent,
                "gmail_is_trash": gmail_is_trash,
                "gmail_is_spam": gmail_is_spam,
                "gmail_category": gmail_category,
                "gmail_history_id": gmail_history_id,
                "now": now,
            }
        )
        return False
    else:
        # Check for matching classification rule BEFORE inserting
        matching_rule = await _find_matching_rule(
            conn, user_id, from_email, subject, body_text, label_ids
        )
        
        # Determine classification based on rule match
        if matching_rule:
            scope_id = matching_rule["assign_scope_id"]
            sphere_id = matching_rule["assign_sphere_id"]
            classification_source = "rule"
            classified_by = matching_rule["rule_id"]
            logger.info(f"[Gmail Sync] Applying rule '{matching_rule['name']}' to new message {msg_id}")
        else:
            scope_id = "_unclassified"
            sphere_id = None
            classification_source = None
            classified_by = None
        
        # Insert new message with pre-determined classification
        import json
        await run_sql(
            conn,
            """
            INSERT INTO messages (
                message_id, user_id, scope_id, connected_account_id, thread_id,
                subject, snippet, body_text, body_html,
                from_email, from_name, to_emails, to_names, cc_emails, cc_names, bcc_emails, reply_to,
                gmail_internal_date, gmail_raw_headers, gmail_size_estimate, gmail_history_id,
                gmail_labels, gmail_is_unread, gmail_is_starred, gmail_is_important,
                gmail_is_draft, gmail_is_sent, gmail_is_trash, gmail_is_spam, gmail_category,
                gmail_last_synced,
                is_read, is_starred,
                sphere_id, classification_source, classified_at, classified_by,
                first_synced_at, last_synced_at, updated_at
            ) VALUES (
                %(msg_id)s, %(user_id)s, %(scope_id)s, %(account_id)s, %(thread_id)s,
                %(subject)s, %(snippet)s, %(body_text)s, %(body_html)s,
                %(from_email)s, %(from_name)s, %(to_emails)s, %(to_names)s, %(cc_emails)s, %(cc_names)s, %(bcc_emails)s, %(reply_to)s,
                %(gmail_internal_date)s, %(gmail_raw_headers)s, %(gmail_size_estimate)s, %(gmail_history_id)s,
                %(gmail_labels)s, %(gmail_is_unread)s, %(gmail_is_starred)s, %(gmail_is_important)s,
                %(gmail_is_draft)s, %(gmail_is_sent)s, %(gmail_is_trash)s, %(gmail_is_spam)s, %(gmail_category)s,
                %(now)s,
                %(is_read)s, %(is_starred)s,
                %(sphere_id)s, %(classification_source)s, %(classified_at)s, %(classified_by)s,
                %(now)s, %(now)s, %(now)s
            )
            """,
            {
                "msg_id": msg_id,
                "user_id": user_id,
                "scope_id": scope_id,
                "account_id": account_id,
                "thread_id": thread_id,
                "subject": subject[:500] if subject else None,
                "snippet": snippet[:500] if snippet else None,
                "body_text": body_text,
                "body_html": body_html,
                "from_email": from_email,
                "from_name": from_name,
                "to_emails": to_emails,
                "to_names": to_names,
                "cc_emails": cc_emails,
                "cc_names": cc_names,
                "bcc_emails": bcc_emails,
                "reply_to": reply_to,
                "gmail_internal_date": gmail_internal_date,
                "gmail_raw_headers": json.dumps(raw_headers) if raw_headers else None,
                "gmail_size_estimate": gmail_size_estimate,
                "gmail_history_id": gmail_history_id,
                "gmail_labels": label_ids,
                "gmail_is_unread": gmail_is_unread,
                "gmail_is_starred": gmail_is_starred,
                "gmail_is_important": gmail_is_important,
                "gmail_is_draft": gmail_is_draft,
                "gmail_is_sent": gmail_is_sent,
                "gmail_is_trash": gmail_is_trash,
                "gmail_is_spam": gmail_is_spam,
                "gmail_category": gmail_category,
                # Argus state mirrors Gmail state initially
                "is_read": not gmail_is_unread,
                "is_starred": gmail_is_starred,
                # Classification
                "sphere_id": sphere_id,
                "classification_source": classification_source,
                "classified_at": now if matching_rule else None,
                "classified_by": classified_by,
                "now": now,
            }
        )
        
        # Update rule stats and record history if a rule was applied
        if matching_rule:
            await run_sql(
                conn,
                """
                UPDATE classification_rules SET
                    times_applied = times_applied + 1,
                    last_applied_at = CURRENT_TIMESTAMP
                WHERE rule_id = %(rule_id)s
                """,
                {"rule_id": matching_rule["rule_id"]}
            )
            
            # Record classification in changelog
            from backend.services import changelog_service
            try:
                await changelog_service.log_change(
                    conn=conn,
                    user_id=user_id,
                    entity_type="message",
                    entity_id=msg_id,
                    change_source="rule",
                    changes=[
                        {"field": "scope_id", "from": "_unclassified", "to": scope_id},
                        {"field": "sphere_id", "from": None, "to": sphere_id},
                    ],
                    reasoning=f"Applied rule '{matching_rule['name']}' (rule_id: {matching_rule['rule_id']}) during Gmail sync",
                )
            except Exception as e:
                print(f"[gmail_sync] Warning: Failed to log classification: {e}")
        
        return True


async def _find_matching_rule(
    conn, user_id: int, from_email: str, subject: str, body_text: str, gmail_labels: list
) -> dict:
    """
    Find a matching classification rule for a message BEFORE insertion.
    Returns the matching rule or None.
    """
    import re
    
    # Get active rules ordered by priority
    rules = await run_sql(
        conn,
        """
        SELECT * FROM classification_rules 
        WHERE user_id = %(user_id)s AND is_active = true
        ORDER BY priority ASC, created_at ASC
        """,
        {"user_id": user_id}
    )
    
    if not rules:
        return None
    
    from_email_lower = (from_email or "").lower()
    subject_lower = (subject or "").lower()
    body_lower = (body_text or "").lower()
    
    for rule in rules:
        matches = True
        
        if rule["match_from_email"] and matches:
            matches = from_email_lower == rule["match_from_email"].lower()
        
        if rule["match_from_domain"] and matches:
            domain = rule["match_from_domain"].lower()
            matches = from_email_lower.endswith("@" + domain)
        
        if rule["match_subject_contains"] and matches:
            matches = rule["match_subject_contains"].lower() in subject_lower
        
        if rule["match_body_contains"] and matches:
            matches = rule["match_body_contains"].lower() in body_lower
        
        if rule["match_gmail_label"] and matches:
            matches = rule["match_gmail_label"] in (gmail_labels or [])
        
        if matches:
            return rule
    
    return None


def _parse_email_address(header: str) -> tuple:
    """Parse 'Name <email@example.com>' format."""
    if not header:
        return None, None
    
    if "<" in header and ">" in header:
        name = header.split("<")[0].strip().strip('"')
        email = header.split("<")[1].split(">")[0].strip()
        return name or None, email
    else:
        return None, header.strip()


def _parse_email_list(header: str) -> List[str]:
    """Parse comma-separated email list, returns just emails (for backwards compat)."""
    if not header:
        return []
    
    emails = []
    for part in header.split(","):
        _, email = _parse_email_address(part.strip())
        if email:
            emails.append(email)
    return emails


def _parse_email_list_with_names(header: str) -> tuple:
    """Parse comma-separated email list, returns (emails[], names[])."""
    if not header:
        return [], []
    
    emails = []
    names = []
    for part in header.split(","):
        name, email = _parse_email_address(part.strip())
        if email:
            emails.append(email)
            names.append(name)  # Can be None if no name provided
    return emails, names


def _extract_body(payload: Dict) -> tuple:
    """
    Extract text and HTML body from Gmail payload.
    Handles complex nested MIME structures.
    """
    body_text = None
    body_html = None
    all_text_parts = []
    all_html_parts = []
    
    def extract_parts(part, depth=0):
        mime_type = part.get("mimeType", "")
        body = part.get("body", {})
        data = body.get("data")
        
        # Handle direct body data
        if data:
            try:
                decoded = base64.urlsafe_b64decode(data).decode("utf-8", errors="replace")
                if mime_type == "text/plain":
                    all_text_parts.append(decoded)
                elif mime_type == "text/html":
                    all_html_parts.append(decoded)
            except Exception as e:
                logger.warning(f"Failed to decode body part: {e}")
        
        # Handle multipart messages
        if mime_type.startswith("multipart/"):
            for subpart in part.get("parts", []):
                extract_parts(subpart, depth + 1)
        elif "parts" in part:
            # Some messages have parts without multipart mime type
            for subpart in part.get("parts", []):
                extract_parts(subpart, depth + 1)
    
    extract_parts(payload)
    
    # Combine all parts (some emails have multiple text/html sections)
    body_text = "\n\n".join(all_text_parts) if all_text_parts else None
    body_html = "\n".join(all_html_parts) if all_html_parts else None
    
    return body_text, body_html


# =============================================================================
# GMAIL DRAFT CREATION
# =============================================================================

async def create_gmail_draft(
    access_token: str,
    refresh_token: str,
    to_email: str,
    subject: str,
    body: str,
    thread_id: str = None,
    in_reply_to_message_id: str = None,
) -> Dict[str, Any]:
    """
    Create a draft email in Gmail.
    
    Args:
        access_token: Gmail access token
        refresh_token: Gmail refresh token
        to_email: Recipient email address
        subject: Email subject
        body: Email body (plain text)
        thread_id: Gmail thread ID to reply to (optional)
        in_reply_to_message_id: Message-ID header to reply to (optional)
    
    Returns:
        Dict with draft info: {draft_id, message_id, thread_id}
    """
    import email.mime.text
    import email.mime.multipart
    
    logger.info(f"[Gmail] Creating draft to {to_email}, subject: {subject[:50]}...")
    
    # Build Gmail service
    gmail = build_gmail_service(access_token=access_token, refresh_token=refresh_token)
    
    # Create the email message
    message = email.mime.text.MIMEText(body, 'plain')
    message['to'] = to_email
    message['subject'] = subject
    
    # If replying to a thread, add headers
    if in_reply_to_message_id:
        message['In-Reply-To'] = in_reply_to_message_id
        message['References'] = in_reply_to_message_id
    
    # Encode the message
    raw_message = base64.urlsafe_b64encode(message.as_bytes()).decode('utf-8')
    
    # Build the draft body
    draft_body = {
        'message': {
            'raw': raw_message
        }
    }
    
    # If part of a thread, include thread ID
    if thread_id:
        draft_body['message']['threadId'] = thread_id
    
    try:
        # Create the draft
        draft = gmail.users().drafts().create(
            userId='me',
            body=draft_body
        ).execute()
        
        draft_id = draft.get('id')
        message_info = draft.get('message', {})
        
        logger.info(f"[Gmail] Created draft {draft_id} in thread {message_info.get('threadId')}")
        
        return {
            'draft_id': draft_id,
            'message_id': message_info.get('id'),
            'thread_id': message_info.get('threadId'),
            'gmail_url': f"https://mail.google.com/mail/u/0/#drafts?compose={draft_id}",
        }
        
    except Exception as e:
        logger.error(f"[Gmail] Failed to create draft: {e}")
        raise

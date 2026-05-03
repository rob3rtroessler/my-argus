"""
Linked Documents Routes

Manage Google Docs/Drive files linked to Argus:
- GET /api/documents - List linked documents
- GET /api/documents/drive - Browse Google Drive files
- POST /api/documents/link - Link a document to Argus
- DELETE /api/documents/:id - Unlink a document
- PATCH /api/documents/:id - Update document classification
"""

import logging
from datetime import datetime
from typing import List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from backend.services import google_auth
from backend.dependencies import get_db_connection, get_current_user, User
from backend.queries.exec import run_sql

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/documents", tags=["documents"])


# =============================================================================
# MODELS
# =============================================================================

class LinkedDocument(BaseModel):
    document_id: str
    title: str
    mime_type: Optional[str] = None
    description: Optional[str] = None
    web_view_link: Optional[str] = None
    scope_id: Optional[str] = None
    sphere_id: Optional[str] = None
    notes: Optional[str] = None
    include_in_context: bool = True
    first_linked_at: Optional[str] = None
    modified_time: Optional[str] = None


class DriveFile(BaseModel):
    id: str
    name: str
    mimeType: str
    description: Optional[str] = None
    iconLink: Optional[str] = None
    thumbnailLink: Optional[str] = None
    webViewLink: Optional[str] = None
    createdTime: Optional[str] = None
    modifiedTime: Optional[str] = None
    isLinked: bool = False


class LinkDocumentRequest(BaseModel):
    document_id: str
    title: str
    mime_type: Optional[str] = None
    description: Optional[str] = None
    icon_link: Optional[str] = None
    thumbnail_link: Optional[str] = None
    web_view_link: Optional[str] = None
    created_time: Optional[str] = None
    modified_time: Optional[str] = None
    scope_id: Optional[str] = None
    sphere_id: Optional[str] = None
    notes: Optional[str] = None
    account_id: Optional[int] = None


class UpdateDocumentRequest(BaseModel):
    scope_id: Optional[str] = None
    sphere_id: Optional[str] = None
    notes: Optional[str] = None
    include_in_context: Optional[bool] = None


# =============================================================================
# ROUTES
# =============================================================================

@router.get("")
async def list_linked_documents(
    scope_id: Optional[str] = None,
    sphere_id: Optional[str] = None,
    include_archived: bool = False,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
) -> List[LinkedDocument]:
    """List all linked documents for the user."""
    
    conditions = ["user_id = %(user_id)s"]
    params = {"user_id": user.user_id}
    
    if scope_id:
        conditions.append("scope_id = %(scope_id)s")
        params["scope_id"] = scope_id
    
    if sphere_id:
        conditions.append("sphere_id = %(sphere_id)s")
        params["sphere_id"] = sphere_id
    
    if not include_archived:
        conditions.append("archived_at IS NULL")
    
    where_clause = " AND ".join(conditions)
    
    docs = await run_sql(
        conn,
        f"""
        SELECT document_id, title, mime_type, description, web_view_link,
               scope_id, sphere_id, notes, include_in_context,
               first_linked_at, modified_time
        FROM linked_documents
        WHERE {where_clause}
        ORDER BY modified_time DESC NULLS LAST, first_linked_at DESC
        """,
        params
    )
    
    return docs


@router.get("/drive")
async def browse_drive_files(
    account_id: Optional[int] = None,
    query: Optional[str] = None,
    page_token: Optional[str] = None,
    mime_type: Optional[str] = None,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Browse Google Drive files.
    
    Args:
        account_id: Specific account to use (optional, uses first account if not specified)
        query: Search query (searches file names and content)
        page_token: For pagination
        mime_type: Filter by MIME type (e.g., 'application/vnd.google-apps.document')
    """
    # Get account with tokens
    if account_id:
        accounts = await run_sql(
            conn,
            """
            SELECT account_id, access_token, refresh_token, email
            FROM connected_accounts 
            WHERE account_id = %(account_id)s AND user_id = %(user_id)s
            """,
            {"account_id": account_id, "user_id": user.user_id}
        )
    else:
        accounts = await run_sql(
            conn,
            """
            SELECT account_id, access_token, refresh_token, email
            FROM connected_accounts 
            WHERE user_id = %(user_id)s
            ORDER BY created_at DESC
            LIMIT 1
            """,
            {"user_id": user.user_id}
        )
    
    if not accounts:
        raise HTTPException(status_code=404, detail="No connected account found")
    
    account = accounts[0]
    
    if not account.get("refresh_token"):
        raise HTTPException(status_code=400, detail="Account missing refresh token - please reconnect")
    
    # Build Drive service
    drive = google_auth.build_drive_service(
        access_token=account.get("access_token"),
        refresh_token=account["refresh_token"]
    )
    
    # Build query
    q_parts = []
    if query:
        q_parts.append(f"name contains '{query}' or fullText contains '{query}'")
    if mime_type:
        q_parts.append(f"mimeType = '{mime_type}'")
    
    # Only show non-trashed files
    q_parts.append("trashed = false")
    
    q = " and ".join(q_parts) if q_parts else None
    
    # List files
    try:
        list_params = {
            "pageSize": 50,
            "fields": "nextPageToken, files(id, name, mimeType, description, iconLink, thumbnailLink, webViewLink, createdTime, modifiedTime)",
            "orderBy": "modifiedTime desc",
        }
        if q:
            list_params["q"] = q
        if page_token:
            list_params["pageToken"] = page_token
        
        results = drive.files().list(**list_params).execute()
        files = results.get("files", [])
        next_page_token = results.get("nextPageToken")
        
        # Check which files are already linked (excluding archived)
        if files:
            file_ids = [f["id"] for f in files]
            linked = await run_sql(
                conn,
                "SELECT document_id FROM linked_documents WHERE user_id = %(user_id)s AND document_id = ANY(%(ids)s) AND archived_at IS NULL",
                {"user_id": user.user_id, "ids": file_ids}
            )
            linked_ids = {d["document_id"] for d in linked}
            
            for f in files:
                f["isLinked"] = f["id"] in linked_ids
        
        return {
            "files": files,
            "nextPageToken": next_page_token,
            "account_email": account["email"],
        }
        
    except Exception as e:
        logger.error(f"[Documents] Drive API error: {e}")
        raise HTTPException(status_code=500, detail=f"Drive API error: {str(e)}")


@router.post("/link")
async def link_document(
    request: LinkDocumentRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """Link a Google Drive document to Argus."""
    
    # Check if already linked (including archived)
    existing = await run_sql(
        conn,
        "SELECT document_id, archived_at FROM linked_documents WHERE document_id = %(doc_id)s AND user_id = %(user_id)s",
        {"doc_id": request.document_id, "user_id": user.user_id}
    )
    
    if existing:
        # If it was archived (unlinked), re-activate it
        if existing[0].get("archived_at"):
            await run_sql(
                conn,
                """
                UPDATE linked_documents 
                SET archived_at = NULL, 
                    scope_id = %(scope_id)s, 
                    sphere_id = %(sphere_id)s,
                    notes = %(notes)s,
                    last_synced_at = CURRENT_TIMESTAMP
                WHERE document_id = %(doc_id)s AND user_id = %(user_id)s
                """,
                {
                    "doc_id": request.document_id,
                    "user_id": user.user_id,
                    "scope_id": request.scope_id,
                    "sphere_id": request.sphere_id,
                    "notes": request.notes,
                }
            )
            logger.info(f"[Documents] Re-linked document {request.document_id} for user {user.user_id}")
            return {"success": True, "document_id": request.document_id, "relinked": True}
        else:
            raise HTTPException(status_code=400, detail="Document already linked")
    
    # Insert linked document
    await run_sql(
        conn,
        """
        INSERT INTO linked_documents (
            document_id, user_id, connected_account_id,
            title, mime_type, description, icon_link, thumbnail_link, web_view_link,
            created_time, modified_time,
            scope_id, sphere_id, notes,
            first_linked_at, last_synced_at
        ) VALUES (
            %(document_id)s, %(user_id)s, %(account_id)s,
            %(title)s, %(mime_type)s, %(description)s, %(icon_link)s, %(thumbnail_link)s, %(web_view_link)s,
            %(created_time)s, %(modified_time)s,
            %(scope_id)s, %(sphere_id)s, %(notes)s,
            CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
        )
        """,
        {
            "document_id": request.document_id,
            "user_id": user.user_id,
            "account_id": request.account_id,
            "title": request.title,
            "mime_type": request.mime_type,
            "description": request.description,
            "icon_link": request.icon_link,
            "thumbnail_link": request.thumbnail_link,
            "web_view_link": request.web_view_link,
            "created_time": request.created_time,
            "modified_time": request.modified_time,
            "scope_id": request.scope_id,
            "sphere_id": request.sphere_id,
            "notes": request.notes,
        }
    )
    
    logger.info(f"[Documents] Linked document {request.document_id} for user {user.user_id}")
    
    return {"success": True, "document_id": request.document_id}


@router.delete("/{document_id}")
async def unlink_document(
    document_id: str,
    hard_delete: bool = Query(False),
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """Unlink (or archive) a document from Argus."""
    
    if hard_delete:
        result = await run_sql(
            conn,
            "DELETE FROM linked_documents WHERE document_id = %(doc_id)s AND user_id = %(user_id)s RETURNING document_id",
            {"doc_id": document_id, "user_id": user.user_id}
        )
    else:
        result = await run_sql(
            conn,
            "UPDATE linked_documents SET archived_at = CURRENT_TIMESTAMP WHERE document_id = %(doc_id)s AND user_id = %(user_id)s RETURNING document_id",
            {"doc_id": document_id, "user_id": user.user_id}
        )
    
    if not result:
        raise HTTPException(status_code=404, detail="Document not found")
    
    return {"success": True, "document_id": document_id}


@router.patch("/{document_id}")
async def update_document(
    document_id: str,
    request: UpdateDocumentRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """Update document classification and notes."""
    
    updates = []
    params = {"doc_id": document_id, "user_id": user.user_id}
    
    if request.scope_id is not None:
        updates.append("scope_id = %(scope_id)s")
        params["scope_id"] = request.scope_id if request.scope_id else None
    
    if request.sphere_id is not None:
        updates.append("sphere_id = %(sphere_id)s")
        params["sphere_id"] = request.sphere_id if request.sphere_id else None
    
    if request.notes is not None:
        updates.append("notes = %(notes)s")
        params["notes"] = request.notes
    
    if request.include_in_context is not None:
        updates.append("include_in_context = %(include_in_context)s")
        params["include_in_context"] = request.include_in_context
    
    if not updates:
        raise HTTPException(status_code=400, detail="No updates provided")
    
    result = await run_sql(
        conn,
        f"""
        UPDATE linked_documents 
        SET {", ".join(updates)}
        WHERE document_id = %(doc_id)s AND user_id = %(user_id)s
        RETURNING document_id
        """,
        params
    )
    
    if not result:
        raise HTTPException(status_code=404, detail="Document not found")
    
    return {"success": True, "document_id": document_id}


@router.get("/context")
async def get_documents_for_context(
    scope_ids: Optional[str] = Query(None, description="Comma-separated scope IDs to filter by"),
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get all linked documents with their content for AI context.
    Only includes documents with include_in_context=true.
    
    Returns document metadata and content (text for docs, CSV for sheets).
    """
    conditions = [
        "ld.user_id = %(user_id)s",
        "ld.archived_at IS NULL",
        "ld.include_in_context = true",
    ]
    params = {"user_id": user.user_id}
    
    if scope_ids:
        scope_id_list = [s.strip() for s in scope_ids.split(",") if s.strip()]
        if scope_id_list:
            conditions.append("ld.scope_id = ANY(%(scope_ids)s)")
            params["scope_ids"] = scope_id_list
    
    where_clause = " AND ".join(conditions)
    
    docs = await run_sql(
        conn,
        f"""
        SELECT ld.document_id, ld.title, ld.mime_type, ld.scope_id, ld.sphere_id, ld.notes,
               ca.access_token, ca.refresh_token
        FROM linked_documents ld
        LEFT JOIN connected_accounts ca ON ld.connected_account_id = ca.account_id
        WHERE {where_clause}
        ORDER BY ld.modified_time DESC NULLS LAST
        """,
        params
    )
    
    if not docs:
        return {"documents": []}
    
    # Try to get a valid refresh token from any connected account if individual doc doesn't have one
    fallback_account = await run_sql(
        conn,
        """
        SELECT access_token, refresh_token FROM connected_accounts
        WHERE user_id = %(user_id)s AND refresh_token IS NOT NULL
        ORDER BY created_at DESC LIMIT 1
        """,
        {"user_id": user.user_id}
    )
    fallback_token = fallback_account[0] if fallback_account else None
    
    results = []
    for doc in docs:
        refresh_token = doc.get("refresh_token") or (fallback_token.get("refresh_token") if fallback_token else None)
        
        if not refresh_token:
            results.append({
                "document_id": doc["document_id"],
                "title": doc["title"],
                "scope_id": doc["scope_id"],
                "error": "No refresh token available",
            })
            continue
        
        try:
            drive = google_auth.build_drive_service(
                access_token=doc.get("access_token") or (fallback_token.get("access_token") if fallback_token else None),
                refresh_token=refresh_token
            )
            
            mime_type = doc.get("mime_type", "")
            
            if "spreadsheet" in mime_type:
                export_mime = "text/csv"
            elif "presentation" in mime_type:
                export_mime = "text/plain"
            else:
                export_mime = "text/plain"
            
            content = drive.files().export(
                fileId=doc["document_id"],
                mimeType=export_mime
            ).execute()
            
            content_str = content.decode("utf-8") if isinstance(content, bytes) else content
            
            results.append({
                "document_id": doc["document_id"],
                "title": doc["title"],
                "mime_type": mime_type,
                "scope_id": doc["scope_id"],
                "sphere_id": doc["sphere_id"],
                "notes": doc["notes"],
                "content": content_str[:10000],  # Limit content size for context
                "truncated": len(content_str) > 10000,
            })
            
        except Exception as e:
            logger.error(f"[Documents] Failed to fetch content for {doc['document_id']}: {e}")
            results.append({
                "document_id": doc["document_id"],
                "title": doc["title"],
                "scope_id": doc["scope_id"],
                "error": str(e),
            })
    
    return {"documents": results}


@router.get("/{document_id}/content")
async def get_document_content(
    document_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get the text content of a linked Google Doc or Sheet.
    Useful for including in AI context.
    
    Supports:
    - Google Docs -> exported as plain text
    - Google Sheets -> exported as CSV
    """
    # Get the linked document with account info
    docs = await run_sql(
        conn,
        """
        SELECT ld.*, ca.access_token, ca.refresh_token
        FROM linked_documents ld
        LEFT JOIN connected_accounts ca ON ld.connected_account_id = ca.account_id
        WHERE ld.document_id = %(doc_id)s AND ld.user_id = %(user_id)s
        """,
        {"doc_id": document_id, "user_id": user.user_id}
    )
    
    if not docs:
        raise HTTPException(status_code=404, detail="Document not found")
    
    doc = docs[0]
    
    if not doc.get("refresh_token"):
        raise HTTPException(status_code=400, detail="Account missing refresh token")
    
    mime_type = doc.get("mime_type", "")
    
    # Determine export format based on document type
    if mime_type == "application/vnd.google-apps.document":
        export_mime = "text/plain"
        format_name = "text"
    elif mime_type == "application/vnd.google-apps.spreadsheet":
        export_mime = "text/csv"
        format_name = "csv"
    elif mime_type == "application/vnd.google-apps.presentation":
        export_mime = "text/plain"
        format_name = "text"
    else:
        raise HTTPException(
            status_code=400, 
            detail=f"Unsupported document type: {mime_type}. Only Google Docs, Sheets, and Slides are supported."
        )
    
    # Build Drive service
    drive = google_auth.build_drive_service(
        access_token=doc.get("access_token"),
        refresh_token=doc["refresh_token"]
    )
    
    try:
        # Export document
        content = drive.files().export(
            fileId=document_id,
            mimeType=export_mime
        ).execute()
        
        content_str = content.decode("utf-8") if isinstance(content, bytes) else content
        
        return {
            "document_id": document_id,
            "title": doc.get("title"),
            "mime_type": mime_type,
            "format": format_name,
            "content": content_str,
        }
        
    except Exception as e:
        logger.error(f"[Documents] Failed to export document {document_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to export document: {str(e)}")

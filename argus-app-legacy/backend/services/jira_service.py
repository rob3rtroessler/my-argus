"""
JIRA Service

Handles all JIRA API interactions for the Curator module.
- Fetch tickets (issues) from JIRA
- Create/update tickets
- Search with JQL

Environment Variables (local) / Databricks Secrets (production):
- JIRA_BASE_URL: e.g., https://codametrix.atlassian.net/
- JIRA_EMAIL: Your JIRA account email
- JIRA_API_TOKEN: API token from Atlassian
"""

import os
import logging
from typing import Optional, Dict, List, Any
from dataclasses import dataclass
import httpx

logger = logging.getLogger(__name__)


@dataclass
class JiraConfig:
    """JIRA configuration loaded from environment or Databricks secrets."""
    base_url: str
    email: str
    api_token: str
    
    @property
    def auth(self) -> tuple:
        """Basic auth tuple for JIRA API."""
        return (self.email, self.api_token)
    
    @property
    def api_url(self) -> str:
        """Base API URL for JIRA REST API v3."""
        return f"{self.base_url.rstrip('/')}/rest/api/3"
    
    @property
    def agile_api_url(self) -> str:
        """Base API URL for JIRA Agile API (for boards)."""
        return f"{self.base_url.rstrip('/')}/rest/agile/1.0"


def get_jira_config() -> Optional[JiraConfig]:
    """
    Load JIRA configuration from environment variables.
    In Databricks Apps, these would be loaded from secrets.
    
    Returns None if configuration is incomplete.
    """
    base_url = os.environ.get("JIRA_BASE_URL")
    email = os.environ.get("JIRA_EMAIL")
    api_token = os.environ.get("JIRA_API_TOKEN")
    
    if not all([base_url, email, api_token]):
        logger.warning("JIRA configuration incomplete. Missing environment variables.")
        return None
    
    return JiraConfig(
        base_url=base_url,
        email=email,
        api_token=api_token,
    )


class JiraService:
    """
    Service for interacting with JIRA API.
    
    Usage:
        service = JiraService()
        if service.is_configured:
            tickets = await service.search_tickets("project = CQA")
    """
    
    def __init__(self):
        self.config = get_jira_config()
        self._client: Optional[httpx.AsyncClient] = None
    
    @property
    def is_configured(self) -> bool:
        """Check if JIRA is properly configured."""
        return self.config is not None
    
    async def _get_client(self) -> httpx.AsyncClient:
        """Get or create async HTTP client."""
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(
                auth=self.config.auth,
                headers={
                    "Accept": "application/json",
                    "Content-Type": "application/json",
                },
                timeout=30.0,
            )
        return self._client
    
    async def close(self):
        """Close the HTTP client."""
        if self._client and not self._client.is_closed:
            await self._client.aclose()
    
    async def search_tickets(
        self,
        jql: str,
        fields: List[str] = None,
        max_results: int = 50,
        start_at: int = 0,
    ) -> Dict[str, Any]:
        """
        Search JIRA tickets using JQL.
        
        Args:
            jql: JIRA Query Language string (e.g., "project = CQA AND status = Open")
            fields: List of fields to return (default: key, summary, status, assignee, created)
            max_results: Maximum number of results to return
            start_at: Pagination offset
            
        Returns:
            Dict with 'issues', 'total', 'startAt', 'maxResults'
        """
        if not self.is_configured:
            raise RuntimeError("JIRA is not configured. Check environment variables.")
        
        client = await self._get_client()
        
        default_fields = ["key", "summary", "status", "assignee", "created", "updated", "priority"]
        
        payload = {
            "jql": jql,
            "fields": fields or default_fields,
            "maxResults": max_results,
            "startAt": start_at,
        }
        
        try:
            response = await client.post(
                f"{self.config.api_url}/search",
                json=payload,
            )
            response.raise_for_status()
            return response.json()
            
        except httpx.HTTPStatusError as e:
            logger.error(f"JIRA API error: {e.response.status_code} - {e.response.text}")
            raise
        except Exception as e:
            logger.error(f"JIRA request failed: {e}")
            raise
    
    async def get_ticket(self, ticket_key: str, fields: List[str] = None, expand: List[str] = None) -> Dict[str, Any]:
        """
        Get a single JIRA ticket by key.
        
        Args:
            ticket_key: JIRA issue key (e.g., "CQA-123")
            fields: List of fields to return (use ["*all"] for everything)
            expand: List of expansions (e.g., ["renderedFields", "names"])
            
        Returns:
            Dict with ticket data
        """
        if not self.is_configured:
            raise RuntimeError("JIRA is not configured. Check environment variables.")
        
        client = await self._get_client()
        
        params = {}
        if fields:
            params["fields"] = ",".join(fields)
        if expand:
            params["expand"] = ",".join(expand)
        
        try:
            response = await client.get(
                f"{self.config.api_url}/issue/{ticket_key}",
                params=params,
            )
            response.raise_for_status()
            return response.json()
            
        except httpx.HTTPStatusError as e:
            logger.error(f"JIRA API error: {e.response.status_code} - {e.response.text}")
            raise
        except Exception as e:
            logger.error(f"JIRA request failed: {e}")
            raise
    
    async def get_ticket_full(self, ticket_key: str) -> Dict[str, Any]:
        """
        Get a JIRA ticket with ALL fields and rendered content.
        
        Args:
            ticket_key: JIRA issue key (e.g., "CQA-123")
            
        Returns:
            Dict with complete ticket data including:
            - fields: All field values
            - renderedFields: HTML-rendered versions of rich text fields
            - names: Human-readable field names
        """
        return await self.get_ticket(
            ticket_key,
            fields=["*all"],
            expand=["renderedFields", "names"],
        )
    
    async def get_field_definitions(self) -> List[Dict[str, Any]]:
        """
        Get all field definitions from JIRA.
        This tells you what fields exist and their IDs.
        
        Returns:
            List of field definitions with id, name, custom, schema, etc.
        """
        if not self.is_configured:
            raise RuntimeError("JIRA is not configured. Check environment variables.")
        
        client = await self._get_client()
        
        try:
            response = await client.get(f"{self.config.api_url}/field")
            response.raise_for_status()
            return response.json()
            
        except httpx.HTTPStatusError as e:
            logger.error(f"JIRA API error: {e.response.status_code} - {e.response.text}")
            raise
        except Exception as e:
            logger.error(f"JIRA request failed: {e}")
            raise
    
    async def get_projects(self) -> List[Dict[str, Any]]:
        """Get list of JIRA projects accessible to the user."""
        if not self.is_configured:
            raise RuntimeError("JIRA is not configured. Check environment variables.")
        
        client = await self._get_client()
        
        try:
            response = await client.get(f"{self.config.api_url}/project")
            response.raise_for_status()
            return response.json()
            
        except httpx.HTTPStatusError as e:
            logger.error(f"JIRA API error: {e.response.status_code} - {e.response.text}")
            raise
        except Exception as e:
            logger.error(f"JIRA request failed: {e}")
            raise
    
    async def get_board_issues(
        self,
        board_id: int,
        jql: str = None,
        max_results: int = 50,
        start_at: int = 0,
    ) -> Dict[str, Any]:
        """
        Get issues from a specific JIRA board (Agile API).
        
        Args:
            board_id: The board ID (e.g., 1176 from the URL)
            jql: Optional additional JQL filter
            max_results: Maximum number of results to return
            start_at: Pagination offset
            
        Returns:
            Dict with 'issues', 'total', 'startAt', 'maxResults'
        """
        if not self.is_configured:
            raise RuntimeError("JIRA is not configured. Check environment variables.")
        
        client = await self._get_client()
        
        params = {
            "maxResults": max_results,
            "startAt": start_at,
        }
        
        if jql:
            params["jql"] = jql
        
        try:
            response = await client.get(
                f"{self.config.agile_api_url}/board/{board_id}/issue",
                params=params,
            )
            response.raise_for_status()
            return response.json()
            
        except httpx.HTTPStatusError as e:
            logger.error(f"JIRA Agile API error: {e.response.status_code} - {e.response.text}")
            raise
        except Exception as e:
            logger.error(f"JIRA request failed: {e}")
            raise
    
    async def get_board_info(self, board_id: int) -> Dict[str, Any]:
        """
        Get information about a specific board.
        
        Args:
            board_id: The board ID
            
        Returns:
            Dict with board info (name, type, filter, etc.)
        """
        if not self.is_configured:
            raise RuntimeError("JIRA is not configured. Check environment variables.")
        
        client = await self._get_client()
        
        try:
            response = await client.get(
                f"{self.config.agile_api_url}/board/{board_id}",
            )
            response.raise_for_status()
            return response.json()
            
        except httpx.HTTPStatusError as e:
            logger.error(f"JIRA Agile API error: {e.response.status_code} - {e.response.text}")
            raise
        except Exception as e:
            logger.error(f"JIRA request failed: {e}")
            raise
    
    def format_ticket_for_curator(self, issue: Dict[str, Any]) -> Dict[str, Any]:
        """
        Format a JIRA issue into the structure needed by Curator.
        
        Args:
            issue: Raw JIRA issue from API
            
        Returns:
            Dict with formatted ticket data
        """
        fields = issue.get("fields", {})
        
        return {
            "ticket_id": issue.get("key"),
            "summary": fields.get("summary"),
            "status": fields.get("status", {}).get("name"),
            "status_category": fields.get("status", {}).get("statusCategory", {}).get("name"),
            "assignee": fields.get("assignee", {}).get("displayName") if fields.get("assignee") else None,
            "assignee_email": fields.get("assignee", {}).get("emailAddress") if fields.get("assignee") else None,
            "priority": fields.get("priority", {}).get("name") if fields.get("priority") else None,
            "created": fields.get("created"),
            "updated": fields.get("updated"),
            "url": f"{self.config.base_url.rstrip('/')}/browse/{issue.get('key')}",
        }
    
    async def get_next_ticket_number(self, project_key: str = "DSRC") -> int:
        """
        Get the next ticket number for a project.
        
        Fetches all tickets from the project, extracts their numbers,
        and returns max + 1.
        
        Args:
            project_key: JIRA project key (default: "DSRC")
            
        Returns:
            Next ticket number (integer)
        """
        if not self.is_configured:
            raise RuntimeError("JIRA is not configured. Check environment variables.")
        
        client = await self._get_client()
        
        # Get the highest ticket number by ordering descending and taking 1
        jql = f"project = {project_key} ORDER BY key DESC"
        
        try:
            response = await client.post(
                f"{self.config.api_url}/search",
                json={
                    "jql": jql,
                    "fields": ["key"],
                    "maxResults": 1,
                },
            )
            response.raise_for_status()
            result = response.json()
            
            issues = result.get("issues", [])
            if not issues:
                # No tickets exist yet
                return 1
            
            # Extract the number from the key (e.g., "DSRC-7" -> 7)
            last_key = issues[0].get("key", "")
            if "-" in last_key:
                last_number = int(last_key.split("-")[1])
                return last_number + 1
            
            return 1
            
        except httpx.HTTPStatusError as e:
            logger.error(f"JIRA API error: {e.response.status_code} - {e.response.text}")
            raise
        except Exception as e:
            logger.error(f"JIRA request failed: {e}")
            raise
    
    async def create_ticket(
        self,
        project_key: str,
        summary: str,
        description: str = None,
        issue_type: str = "Task",
        custom_fields: Dict[str, Any] = None,
    ) -> Dict[str, Any]:
        """
        Create a new JIRA ticket.
        
        Args:
            project_key: JIRA project key (e.g., "DSRC")
            summary: Ticket title/summary
            description: Ticket description (plain text or ADF)
            issue_type: Issue type name (default: "Task")
            custom_fields: Dict of custom field values (e.g., {"customfield_11431": {...}})
            
        Returns:
            Dict with created ticket info including key and id
        """
        if not self.is_configured:
            raise RuntimeError("JIRA is not configured. Check environment variables.")
        
        client = await self._get_client()
        
        # Build the issue payload
        # Sanitize summary - remove newlines (JIRA doesn't allow them in titles)
        clean_summary = summary.replace('\n', ' ').replace('\r', '').strip() if summary else "Data Sourcing Request"
        
        payload = {
            "fields": {
                "project": {"key": project_key},
                "summary": clean_summary,
                "issuetype": {"name": issue_type},
            }
        }
        
        # Add description if provided
        if description:
            # Check if description is already in ADF format (dict)
            if isinstance(description, dict):
                payload["fields"]["description"] = description
            else:
                # Convert plain text to ADF (Atlassian Document Format)
                payload["fields"]["description"] = {
                    "type": "doc",
                    "version": 1,
                    "content": [
                        {
                            "type": "paragraph",
                            "content": [
                                {
                                    "type": "text",
                                    "text": description,
                                }
                            ]
                        }
                    ]
                }
        
        # Add custom fields
        if custom_fields:
            for field_id, value in custom_fields.items():
                # For textarea fields with JSON, convert to string if needed
                if isinstance(value, dict) and field_id == "customfield_11431":
                    # Data Set Filters - store as ADF with code block
                    import json
                    json_str = json.dumps(value, indent=2)
                    payload["fields"][field_id] = {
                        "type": "doc",
                        "version": 1,
                        "content": [
                            {
                                "type": "codeBlock",
                                "attrs": {"language": "json"},
                                "content": [
                                    {
                                        "type": "text",
                                        "text": json_str,
                                    }
                                ]
                            }
                        ]
                    }
                else:
                    payload["fields"][field_id] = value
        
        try:
            logger.info(f"Creating JIRA ticket: {payload}")
            response = await client.post(
                f"{self.config.api_url}/issue",
                json=payload,
            )
            response.raise_for_status()
            result = response.json()
            
            logger.info(f"Created JIRA ticket: {result.get('key')}")
            return result
            
        except httpx.HTTPStatusError as e:
            logger.error(f"JIRA API error creating ticket: {e.response.status_code} - {e.response.text}")
            raise
        except Exception as e:
            logger.error(f"JIRA request failed: {e}")
            raise
    
    async def update_ticket(
        self,
        ticket_key: str,
        fields: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Update an existing JIRA ticket.
        
        Args:
            ticket_key: JIRA issue key (e.g., "DSRC-7")
            fields: Dict of field values to update
            
        Returns:
            Empty dict on success (JIRA returns 204 No Content)
        """
        if not self.is_configured:
            raise RuntimeError("JIRA is not configured. Check environment variables.")
        
        client = await self._get_client()
        
        # Process fields similar to create
        processed_fields = {}
        for field_id, value in fields.items():
            # Sanitize summary - remove newlines (JIRA doesn't allow them)
            if field_id == "summary" and isinstance(value, str):
                processed_fields[field_id] = value.replace('\n', ' ').replace('\r', '').strip()
                continue
            
            if isinstance(value, dict) and field_id == "customfield_11431":
                # Data Set Filters - store as ADF with code block
                import json
                json_str = json.dumps(value, indent=2)
                processed_fields[field_id] = {
                    "type": "doc",
                    "version": 1,
                    "content": [
                        {
                            "type": "codeBlock",
                            "attrs": {"language": "json"},
                            "content": [
                                {
                                    "type": "text",
                                    "text": json_str,
                                }
                            ]
                        }
                    ]
                }
            elif field_id == "description" and isinstance(value, str):
                # Convert plain text description to ADF
                processed_fields[field_id] = {
                    "type": "doc",
                    "version": 1,
                    "content": [
                        {
                            "type": "paragraph",
                            "content": [
                                {
                                    "type": "text",
                                    "text": value,
                                }
                            ]
                        }
                    ]
                }
            else:
                processed_fields[field_id] = value
        
        payload = {"fields": processed_fields}
        
        try:
            logger.info(f"Updating JIRA ticket {ticket_key}: {list(fields.keys())}")
            response = await client.put(
                f"{self.config.api_url}/issue/{ticket_key}",
                json=payload,
            )
            response.raise_for_status()
            
            logger.info(f"Updated JIRA ticket: {ticket_key}")
            return {"success": True, "key": ticket_key}
            
        except httpx.HTTPStatusError as e:
            logger.error(f"JIRA API error updating ticket: {e.response.status_code} - {e.response.text}")
            raise
        except Exception as e:
            logger.error(f"JIRA request failed: {e}")
            raise
    
    async def get_transitions(self, ticket_key: str) -> List[Dict[str, Any]]:
        """
        Get available transitions for a ticket.
        
        Args:
            ticket_key: JIRA issue key (e.g., "DSRC-7")
            
        Returns:
            List of available transitions with id, name, and target status
        """
        if not self.is_configured:
            raise RuntimeError("JIRA is not configured. Check environment variables.")
        
        client = await self._get_client()
        
        try:
            response = await client.get(
                f"{self.config.api_url}/issue/{ticket_key}/transitions",
            )
            response.raise_for_status()
            data = response.json()
            
            transitions = []
            for t in data.get("transitions", []):
                transitions.append({
                    "id": t.get("id"),
                    "name": t.get("name"),
                    "to_status": t.get("to", {}).get("name"),
                    "to_status_category": t.get("to", {}).get("statusCategory", {}).get("name"),
                })
            
            logger.info(f"Available transitions for {ticket_key}: {[t['name'] for t in transitions]}")
            return transitions
            
        except httpx.HTTPStatusError as e:
            logger.error(f"JIRA API error getting transitions: {e.response.status_code} - {e.response.text}")
            raise
        except Exception as e:
            logger.error(f"JIRA request failed: {e}")
            raise
    
    async def transition_ticket(
        self,
        ticket_key: str,
        target_status: str,
    ) -> Dict[str, Any]:
        """
        Transition a ticket to a new status.
        
        Matching priority:
          1. Exact status name match (e.g., "Staging")
          2. Exact transition name match (e.g., "Move to Staging")
          3. Status name contains target (e.g., "Staging" in "Data Staging")
          4. Transition name contains target
        
        Args:
            ticket_key: JIRA issue key (e.g., "DSRC-7")
            target_status: Target status name (e.g., "Triage", "Staging")
            
        Returns:
            Dict with success status and transition details
        """
        if not self.is_configured:
            raise RuntimeError("JIRA is not configured. Check environment variables.")
        
        client = await self._get_client()
        
        # First, get available transitions
        transitions = await self.get_transitions(ticket_key)
        
        # Log all available transitions for debugging
        logger.info(f"Available transitions for {ticket_key}: {transitions}")
        
        # Find the transition that leads to the target status
        # Priority: exact status match > exact transition name > partial match
        target_transition = None
        target_lower = target_status.lower()
        
        # 1. Exact status name match
        for t in transitions:
            if t["to_status"].lower() == target_lower:
                target_transition = t
                logger.info(f"Found exact status match: {t}")
                break
        
        # 2. Exact transition name match
        if not target_transition:
            for t in transitions:
                if t["name"].lower() == target_lower:
                    target_transition = t
                    logger.info(f"Found exact transition name match: {t}")
                    break
        
        # 3. Status name contains target
        if not target_transition:
            for t in transitions:
                if target_lower in t["to_status"].lower():
                    target_transition = t
                    logger.info(f"Found partial status match: {t}")
                    break
        
        # 4. Transition name contains target
        if not target_transition:
            for t in transitions:
                if target_lower in t["name"].lower():
                    target_transition = t
                    logger.info(f"Found partial transition name match: {t}")
                    break
        
        if not target_transition:
            available = [f"{t['name']} → {t['to_status']}" for t in transitions]
            logger.warning(f"No transition found to '{target_status}' for {ticket_key}. Available: {available}")
            return {
                "success": False,
                "error": f"No transition available to '{target_status}'",
                "available_transitions": available,
            }
        
        try:
            logger.info(f"Transitioning {ticket_key} to '{target_status}' via transition '{target_transition['name']}' (id: {target_transition['id']})")
            
            response = await client.post(
                f"{self.config.api_url}/issue/{ticket_key}/transitions",
                json={"transition": {"id": target_transition["id"]}},
            )
            response.raise_for_status()
            
            logger.info(f"Successfully transitioned {ticket_key} to {target_status}")
            return {
                "success": True,
                "key": ticket_key,
                "from_status": None,  # JIRA doesn't return this in transition response
                "to_status": target_transition["to_status"],
                "transition_name": target_transition["name"],
            }
            
        except httpx.HTTPStatusError as e:
            logger.error(f"JIRA API error transitioning ticket: {e.response.status_code} - {e.response.text}")
            raise
        except Exception as e:
            logger.error(f"JIRA request failed: {e}")
            raise


# Singleton instance
_jira_service: Optional[JiraService] = None


def get_jira_service() -> JiraService:
    """Get the singleton JIRA service instance."""
    global _jira_service
    if _jira_service is None:
        _jira_service = JiraService()
    return _jira_service


---
name: "Taskade"
description: "Sync workspaces, folders, projects and tasks from the Taskade REST API"
category: "SaaS & APIs"
---

# Taskade Connector Example

## Connector overview
This connector syncs data from [Taskade](https://www.taskade.com), an AI-native workspace for projects, tasks, AI agents and automations, into your destination using the Fivetran Connector SDK. It reads the public [Taskade REST API v1](https://www.taskade.com/api/documentation/v1) and delivers four tables: workspaces, folders, projects and tasks, with the parent ids that link them.

Typical use cases are reporting on project and task progress in the warehouse, joining Taskade tasks with data from other tools, and keeping a history of task lists outside Taskade.

## Accreditation
This example was contributed by [Taskade](https://www.taskade.com), the vendor of the source application.

## Requirements
- [Supported Python versions](https://github.com/fivetran/community_connectors/blob/main/README.md#requirements)   
- Operating system:
  - Windows: 10 or later (64-bit only)
  - macOS: 13 (Ventura) or later (Apple Silicon [arm64] or Intel [x86_64])
  - Linux: Distributions such as Ubuntu 20.04 or later, Debian 10 or later, or Amazon Linux 2 or later (arm64 or x86_64)

## Getting started
Refer to the [Connector SDK Setup Guide](https://fivetran.com/docs/connector-sdk/getting-started) to get started.

To initialize a new Connector SDK project using this connector as a starting point, run:

```
fivetran init --template taskade
```

`fivetran init` initializes a new Connector SDK project by setting up the project structure, configuration files, and a connector you can run immediately with `fivetran debug`. For more information on `fivetran init`, refer to the [Connector SDK `init` documentation](https://fivetran.com/docs/connector-sdk/getting-started/connector-sdk-commands#fivetraninit).

> Note: Ensure you have updated the `configuration.json` file with the necessary parameters before running `fivetran debug`. See the [Configuration file](#configuration-file) section for details on the required configuration parameters.

## Features
- Syncs every workspace, folder, project and task that the token owner can read.
- Follows the task cursor (`nextCursor` while `hasMore` is true) with 1000 tasks per request.
- Re-imports all rows on every sync, because the Taskade list endpoints have no filter for changed records. A deferred truncate soft-deletes the rows that a successful sync no longer sees, such as a deleted task or project.
- Skips a folder or project that answers HTTP 403 or 404, logs a warning, and continues the sync.
- Retries rate limits (HTTP 429), server errors, timeouts and connection errors, and waits for the time in the `RateLimit-Reset` or `Retry-After` header.
- Reads the workspace, folder and project lists one item at a time from the response stream, and keeps only their ids in memory.
- Checkpoints after each page of tasks, so memory use stays flat for large projects.

## Configuration file
The connector requires the following configuration parameter:

```json
{
  "access_token": "<YOUR_TASKADE_PERSONAL_ACCESS_TOKEN>"
}
```

- `access_token` (required) - A Taskade personal access token. See [Authentication](#authentication).

> Note: When submitting connector code as a community connector in the open-source [Community Connector repository](https://github.com/fivetran/community_connectors/tree/main), ensure the `configuration.json` file has placeholder values. When adding the connector to your production repository, ensure that the `configuration.json` file is not checked into version control to protect sensitive information.

## Requirements file
The `pyproject.toml` file lists the one library that the connector needs besides `requests`: `ijson`, which reads the items of a list from the response one at a time.

```toml
dependencies = [
    "ijson==3.6.0",
]
```

> Note: [Some packages](https://fivetran.com/docs/connector-sdk/technical-reference#preinstalledpackages) are pre-installed in the Connector SDK runtime environment. To avoid dependency conflicts, do not declare them in your `pyproject.toml`.

## Authentication
The connector sends a Taskade personal access token as a bearer token on every request (`Authorization: Bearer <access_token>`). Refer to `build_session()`.

To get a token, do the following:

1. Log in to [Taskade](https://www.taskade.com).
2. Go to **Settings > API**.
3. Create a personal access token.
4. Copy the token into the `access_token` value of `configuration.json`.

The connector reads only what the token owner can read.

## Pagination
The workspace, folder and project lists come in a single response. The connector parses that response as it arrives and upserts each item. Refer to `sync_list()` and `stream_items()`. The task list uses cursor pagination. The connector requests up to 1000 tasks with the `limit` parameter. While the response has `hasMore` set to true, it sends `nextCursor` as the `after` parameter to get the next page. Refer to `sync_tasks()`.

## Data handling
The connector walks the hierarchy from the top. Refer to `update()`, `sync_folders()`, `sync_projects()` and `sync_tasks()`.

- Workspaces come from `GET /workspaces`.
- Folders come from `GET /workspaces/{workspace_id}/folders`. The list includes the home folder of the workspace, which has the workspace id.
- Projects come from `GET /folders/{folder_id}/projects`.
- Tasks come from `GET /projects/{project_id}/tasks`, in outline order. The API field `parentId` is delivered as `parent_id`.

Each record is upserted as it arrives. At the start of each sync, the connector calls `op.truncate(table, deferred=True)` for all four tables. The SDK applies the truncate only after `update()` returns successfully. It soft-deletes (`_fivetran_deleted = true`) only the rows that were not upserted again in this sync. If a sync fails, no rows are deleted.

## Error handling
Refer to `send_request()`, `sync_list()`, `wait_before_retry()` and `raise_permanent_error()`.

- Rate limits - HTTP 429 is retried after the number of seconds in the `RateLimit-Reset` or `Retry-After` header. A server error that sends `Retry-After` waits for that time too.
- Transient errors - HTTP 5xx responses, timeouts and connection errors are retried with exponential backoff (2, 4, 8 and 16 seconds), up to 5 attempts.
- Interrupted lists - a workspace, folder or project list that stops part way is read again from its first item, up to 5 attempts.
- Authentication errors - HTTP 401 fails the sync at once with a message that points to the `access_token` value.
- Missing access - HTTP 403 or 404 on a folder or project skips that folder or project and logs a warning.
- Other client errors fail the sync with the message from the API.

## Tables created
The connector creates four tables (refer to `schema()`):

| Table | Primary key | Columns |
| --- | --- | --- |
| `workspace` | `id` | `id` (STRING), `name` (STRING) |
| `folder` | `id` | `id` (STRING), `workspace_id` (STRING), `name` (STRING) |
| `project` | `id` | `id` (STRING), `folder_id` (STRING), `workspace_id` (STRING), `name` (STRING), `icon` (JSON), `completed` (BOOLEAN) |
| `task` | `project_id`, `id` | `project_id` (STRING), `id` (STRING), `parent_id` (STRING), `text` (STRING), `completed` (BOOLEAN) |

Relationships: `folder.workspace_id` references `workspace.id`. `project.folder_id` references `folder.id`. `task.project_id` references `project.id`. `task.parent_id` references the `id` of another task in the same project, and is null for a top-level task. `project.completed` is true when the project itself is marked complete. It does not track task progress.

## Additional considerations
The Taskade API allows 40 requests per 60 seconds for each IP address. The connector makes at least one request for each project, so the first sync of a large workspace can take several minutes.

The examples provided are intended to help you effectively use Fivetran's Connector SDK. While we've tested the code, Fivetran cannot be held responsible for any unexpected or negative consequences that may arise from using these examples. For inquiries, please reach out to our Support team.

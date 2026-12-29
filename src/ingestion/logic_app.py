"""Consumption Logic App definition: Databricks native webhook -> Entra members -> email."""

from urllib.parse import quote

GRAPH_AUDIENCE = "https://graph.microsoft.com"
DATABRICKS_AUDIENCE = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"
TASK_STAGES = {
    "prepare": "preflight/readiness",
    "ready": "orchestration",
    "process": "pipeline execution",
    "finalize": "control/finalization",
    "validate": "output_validation",
    "report_rejections": "data_quality/rejection",
    "views": "views",
    "health": "health_monitoring",
}


def sydney_time(field):
    """Render a Databricks epoch-millisecond timestamp using Sydney's DST rules."""
    value = f"coalesce(body('Run_details')?['{field}'], 0)"
    return (
        f"@if(greater({value}, 0), convertTimeZone("
        f"addSeconds('1970-01-01T00:00:00Z', int(div({value}, 1000))), "
        "'UTC', 'AUS Eastern Standard Time', 'yyyy-MM-dd HH:mm:ss'), 'Unavailable')"
    )


def http(uri, *, method="GET", body=None, audience=GRAPH_AUDIENCE, after=None):
    inputs = {
        "method": method,
        "uri": uri,
        "authentication": {"type": "ManagedServiceIdentity", "audience": audience},
    }
    if body is not None:
        inputs["body"] = body
    return {
        "type": "Http",
        "inputs": inputs,
        "runAfter": after or {},
        "runtimeConfiguration": {"secureData": {"properties": ["inputs", "outputs"]}},
    }


def failure(message):
    return {
        "type": "Terminate",
        "inputs": {
            "runStatus": "Failed",
            "runError": {"code": "NotificationFailed", "message": message},
        },
        "runAfter": {},
    }


def workflow_definition():
    # Each native job event is authoritative even when no job-side reporting task can start.
    init = [
        {"name": "failures", "type": "Array", "value": []},
        {"name": "recipients", "type": "Array", "value": []},
        {"name": "next_page", "type": "String", "value": ""},
        {"name": "missing_mail", "type": "Boolean", "value": False},
        {"name": "diagnostic_warnings", "type": "Array", "value": []},
        {"name": "received_utc", "type": "String", "value": "@utcNow()"},
    ]
    append_unknown = {
        "type": "AppendToArrayVariable",
        "inputs": {
            "name": "failures",
            "value": {
                "task": "@items('Failed_tasks')?['task_key']",
                "stage": "pipeline/unknown",
                "diagnostics": "Dataset diagnostics unavailable; inspect the run link.",
            },
        },
        "runAfter": {},
    }
    task_detail = {
        "type": "AppendToArrayVariable",
        "inputs": {
            "name": "failures",
            "value": {
                "task": "@items('Failed_tasks')?['task_key']",
                "stage": "@coalesce(parameters('task_stages')?[items('Failed_tasks')?['task_key']], 'orchestration/unknown')",
                "result": "@items('Failed_tasks')?['state']?['result_state']",
                "error_message": "@take(coalesce(items('Failed_tasks')?['state']?['state_message'], 'Error message unavailable; inspect the run link.'), 4000)",
                "pipeline_id": "@items('Failed_tasks')?['pipeline_task']?['pipeline_id']",
            },
        },
        "runAfter": {},
    }
    # Query the failed pipeline task's own time window, not the latest unrelated update.
    event_uri = "@concat(outputs('Route')?['host'], '/api/2.0/pipelines/', items('Failed_tasks')?['pipeline_task']?['pipeline_id'], '/events?max_results=100&order_by=', uriComponent('timestamp desc'), '&filter=', uriComponent(concat('level = ', decodeUriComponent('%27'), 'ERROR', decodeUriComponent('%27'), ' AND timestamp >= ', decodeUriComponent('%27'), addSeconds('1970-01-01T00:00:00Z', int(div(items('Failed_tasks')?['start_time'],1000))), decodeUriComponent('%27'), ' AND timestamp <= ', decodeUriComponent('%27'), addSeconds('1970-01-01T00:00:00Z', add(int(div(items('Failed_tasks')?['end_time'],1000)),1)), decodeUriComponent('%27'))))"
    events = http(event_uri, audience=DATABRICKS_AUDIENCE, after={"Pipeline_task": ["Succeeded"]})
    event_details = {
        "type": "Foreach",
        "foreach": "@coalesce(body('Pipeline_events')?['events'], json('[]'))",
        "runtimeConfiguration": {"concurrency": {"repetitions": 1}},
        "actions": {
            "Append_dataset": {
                "type": "AppendToArrayVariable",
                "inputs": {
                    "name": "failures",
                    "value": {
                        "task": "process",
                        "stage": "@coalesce(outputs('Route')?['stage_map']?[coalesce(item()?['origin']?['dataset_name'], item()?['origin']?['flow_name'], '')], 'pipeline/unknown')",
                        "dataset_or_flow": "@coalesce(item()?['origin']?['dataset_name'], item()?['origin']?['flow_name'], 'unavailable')",
                        "update_id": "@item()?['origin']?['update_id']",
                        "pipeline_id": "@items('Failed_tasks')?['pipeline_task']?['pipeline_id']",
                        "sources": "@coalesce(outputs('Route')?['source_map']?[coalesce(item()?['origin']?['dataset_name'], item()?['origin']?['flow_name'], '')], json('[]'))",
                        "error_message": "@take(coalesce(item()?['message'], 'Pipeline error message unavailable; inspect the run link.'), 4000)",
                        "error_details": "@take(string(coalesce(item()?['error'], json('{}'))), 4000)",
                        "correlation": "pipeline ID and failed task time window; bounded to 100 error events",
                    },
                },
                "runAfter": {},
            }
        },
        "runAfter": {"Pipeline_events": ["Succeeded"]},
    }
    process_branch = {
        "type": "If",
        "expression": "@and(equals(items('Failed_tasks')?['task_key'], 'process'), not(empty(items('Failed_tasks')?['pipeline_task']?['pipeline_id'])))",
        "actions": {
            "Pipeline_task": task_detail,
            "Pipeline_events": events,
            "Dataset_details": event_details,
            "Diagnostics_fallback": {
                **append_unknown,
                "runAfter": {"Pipeline_events": ["Failed", "TimedOut"]},
            },
            "Warn_pipeline_diagnostics": {
                "type": "AppendToArrayVariable",
                "inputs": {
                    "name": "diagnostic_warnings",
                    "value": "Pipeline event lookup failed; dataset/source attribution is unavailable.",
                },
                "runAfter": {"Diagnostics_fallback": ["Succeeded"]},
            },
        },
        "else": {"actions": {"Task_detail": task_detail}},
        "runAfter": {},
    }
    inspect = {
        "Run_details": http(
            "@concat(outputs('Route')?['host'], '/api/2.2/jobs/runs/get?run_id=', string(triggerBody()?['run']?['run_id']))",
            audience=DATABRICKS_AUDIENCE,
        ),
        "Task_summary": {
            "type": "Select",
            "inputs": {
                "from": "@coalesce(body('Run_details')?['tasks'], json('[]'))",
                "select": "@concat('Task: ', item()?['task_key'], ' | Stage: ', coalesce(parameters('task_stages')?[item()?['task_key']], 'orchestration/unknown'), ' | Result: ', coalesce(item()?['state']?['result_state'], item()?['state']?['life_cycle_state'], 'unknown'), ' | Pipeline ID: ', coalesce(item()?['pipeline_task']?['pipeline_id'], 'Not applicable'))",
            },
            "runAfter": {"Run_details": ["Succeeded"]},
        },
        "Failure_filter": {
            "type": "Query",
            "inputs": {
                "from": "@coalesce(body('Run_details')?['tasks'], json('[]'))",
                "where": "@or(contains(createArray('FAILED','TIMEDOUT','CANCELED','INTERNAL_ERROR','UPSTREAM_FAILED','MAXIMUM_CONCURRENT_RUNS_REACHED'), item()?['state']?['result_state']), equals(item()?['state']?['life_cycle_state'], 'INTERNAL_ERROR'))",
            },
            "runAfter": {"Run_details": ["Succeeded"]},
        },
        "Failed_tasks": {
            "type": "Foreach",
            "foreach": "@body('Failure_filter')",
            "actions": {
                "Classify_task": process_branch,
                "Notebook_error": {
                    "type": "If",
                    "expression": "@and(not(empty(items('Failed_tasks')?['notebook_task'])), not(empty(string(items('Failed_tasks')?['run_id']))))",
                    "actions": {
                        "Task_output": http(
                            "@concat(outputs('Route')?['host'], '/api/2.2/jobs/runs/get-output?run_id=', string(items('Failed_tasks')?['run_id']))",
                            audience=DATABRICKS_AUDIENCE,
                        ),
                        "Append_notebook_error": {
                            "type": "AppendToArrayVariable",
                            "inputs": {
                                "name": "failures",
                                "value": {
                                    "task": "@items('Failed_tasks')?['task_key']",
                                    "stage": "@coalesce(parameters('task_stages')?[items('Failed_tasks')?['task_key']], 'orchestration/unknown')",
                                    "error_message": "@take(coalesce(body('Task_output')?['error'], items('Failed_tasks')?['state']?['state_message'], 'Error message unavailable; inspect the run link.'), 4000)",
                                },
                            },
                            "runAfter": {"Task_output": ["Succeeded"]},
                        },
                        "Warn_notebook_output": {
                            "type": "AppendToArrayVariable",
                            "inputs": {
                                "name": "diagnostic_warnings",
                                "value": "Notebook error lookup failed; task state message is included where available.",
                            },
                            "runAfter": {"Task_output": ["Failed", "TimedOut"]},
                        },
                    },
                    "else": {"actions": {}},
                    "runAfter": {"Classify_task": ["Succeeded"]},
                },
            },
            "runtimeConfiguration": {"concurrency": {"repetitions": 1}},
            "runAfter": {"Failure_filter": ["Succeeded"]},
        },
    }
    # Paginate Graph membership and fail rather than silently sending only a subset.
    get_members = http("@variables('next_page')")
    get_members["inputs"]["headers"] = {"ConsistencyLevel": "eventual"}
    page_actions = {
        "Get_members": get_members,
        "Users_with_mail": {
            "type": "Query",
            "inputs": {
                "from": "@body('Get_members')?['value']",
                "where": "@not(empty(item()?['mail']))",
            },
            "runAfter": {"Get_members": ["Succeeded"]},
        },
        "Missing_mail_check": {
            "type": "If",
            "expression": "@not(equals(length(body('Users_with_mail')), length(body('Get_members')?['value'])))",
            "actions": {
                "Flag_missing_mail": {
                    "type": "SetVariable",
                    "inputs": {"name": "missing_mail", "value": True},
                    "runAfter": {},
                }
            },
            "else": {"actions": {}},
            "runAfter": {"Users_with_mail": ["Succeeded"]},
        },
        "Recipient_objects": {
            "type": "Select",
            "inputs": {
                "from": "@body('Users_with_mail')",
                "select": {"emailAddress": {"address": "@toLower(item()?['mail'])"}},
            },
            "runAfter": {"Missing_mail_check": ["Succeeded"]},
        },
        "Merge_recipients": {
            "type": "Compose",
            "inputs": "@union(variables('recipients'), body('Recipient_objects'))",
            "runAfter": {"Recipient_objects": ["Succeeded"]},
        },
        "Store_recipients": {
            "type": "SetVariable",
            "inputs": {"name": "recipients", "value": "@outputs('Merge_recipients')"},
            "runAfter": {"Merge_recipients": ["Succeeded"]},
        },
        "Store_next_page": {
            "type": "SetVariable",
            "inputs": {
                "name": "next_page",
                "value": "@coalesce(body('Get_members')?['@odata.nextLink'], '')",
            },
            "runAfter": {"Store_recipients": ["Succeeded"]},
        },
    }
    send = http(
        "@concat('https://graph.microsoft.com/v1.0/users/', uriComponent(parameters('sender_mailbox')), '/sendMail')",
        method="POST",
        body={
            "message": {
                "subject": "@concat('[', outputs('Route')?['environment'], '] ', outputs('Outcome'), ' - ', triggerBody()?['job']?['name'])",
                "body": {
                    "contentType": "Text",
                    "content": "@concat('Environment: ', outputs('Route')?['environment'], '\nJob: ', triggerBody()?['job']?['name'], '\nJob ID: ', string(triggerBody()?['job']?['job_id']), '\nOutcome: ', outputs('Outcome'), '\nEvent: ', triggerBody()?['event_type'], '\nRun ID: ', string(triggerBody()?['run']?['run_id']), '\nPipeline: ', outputs('Job_context')?['pipeline'], '\nConfigured sources: ', join(outputs('Job_context')?['sources'], ', '), '\nConfigured layers (not proof of execution): ', join(outputs('Job_context')?['layers'], ', '), '\nStarted (Sydney): ', outputs('Sydney_started'), '\nFinished (Sydney): ', outputs('Sydney_finished'), '\nNotification received (Sydney): ', convertTimeZone(variables('received_utc'), 'UTC', 'AUS Eastern Standard Time', 'yyyy-MM-dd HH:mm:ss'), '\nTime zone: Australia/Sydney (AEST/AEDT; daylight saving applied)', '\n\nTask stages and results:\n', join(coalesce(body('Task_summary'), json('[]')), '\n'), '\n\nRun message: ', if(equals(outputs('Outcome'), 'FAILED'), coalesce(body('Run_details')?['state']?['state_message'], 'Error details unavailable; inspect the run link.'), 'No job failure reported. A successful job may have skipped processing because no complete batch was ready.'), '\n\nFailed task/dataset diagnostics:\n', if(empty(body('Failure_lines')), 'None available; inspect the run link for a failed run.', join(body('Failure_lines'), '\n\n')), '\n\nDiagnostic lookup status: ', actions('Inspect_run')?['status'], '\nDiagnostic warnings: ', string(variables('diagnostic_warnings')), '\nRun details: ', outputs('Route')?['host'], '/jobs/', string(triggerBody()?['job']?['job_id']), '/runs/', string(triggerBody()?['run']?['run_id']), '\nAn unrecognized failed dataset/source is unknown. Configured sources identify the job scope; they do not identify the root-cause source. Multiple failed layers may be reported.')",
                },
                "toRecipients": [{"emailAddress": {"address": "@parameters('sender_mailbox')"}}],
                "bccRecipients": "@variables('recipients')",
            },
            "saveToSentItems": True,
        },
    )
    group_actions = {
        "Start_members": {
            "type": "SetVariable",
            "inputs": {
                "name": "next_page",
                "value": "@concat('https://graph.microsoft.com/v1.0/groups/', first(body('Resolve_group')?['value'])?['id'], '/transitiveMembers/microsoft.graph.user?$select=id,mail&$count=true&$top=999')",
            },
            "runAfter": {},
        },
        "Member_pages": {
            "type": "Until",
            "expression": "@or(empty(variables('next_page')), greater(length(variables('recipients')), parameters('max_recipients')))",
            "limit": {"count": 20, "timeout": "PT5M"},
            "actions": page_actions,
            "runAfter": {"Start_members": ["Succeeded"]},
        },
        "Validate_recipients": {
            "type": "If",
            "expression": "@and(empty(variables('next_page')), not(variables('missing_mail')), greater(length(variables('recipients')), 0), lessOrEquals(length(variables('recipients')), parameters('max_recipients')))",
            "actions": {"Send_email": send},
            "else": {
                "actions": {
                    "Bad_recipients": failure(
                        "Group is empty, exceeds the configured cap, has inaccessible/missing email addresses, or membership pagination did not complete."
                    )
                }
            },
            "runAfter": {"Member_pages": ["Succeeded"]},
        },
    }
    deliver = {
        "Resolve_group": http("@parameters('group_lookup_uri')"),
        "Unique_security_group": {
            "type": "If",
            "expression": "@and(equals(length(body('Resolve_group')?['value']), 1), empty(body('Resolve_group')?['@odata.nextLink']))",
            "actions": group_actions,
            "else": {
                "actions": {
                    "Bad_group": failure(
                        "Security-group display name must resolve to exactly one group."
                    )
                }
            },
            "runAfter": {"Resolve_group": ["Succeeded"]},
        },
    }
    accepted = {
        "Route": {
            "type": "Compose",
            "inputs": "@parameters('routes')[string(triggerBody()?['workspace_id'])]",
            "runAfter": {},
        },
        "Job_context": {
            "type": "Compose",
            "inputs": "@coalesce(outputs('Route')?['jobs']?[triggerBody()?['job']?['name']], json('{\"pipeline\":\"Unknown (job name not mapped)\",\"sources\":[],\"layers\":[]}'))",
            "runAfter": {"Route": ["Succeeded"]},
        },
        "Acknowledge": {
            "type": "Response",
            "kind": "Http",
            "inputs": {"statusCode": 202, "body": {"accepted": True}},
            "runAfter": {"Job_context": ["Succeeded"]},
        },
        "Inspect_run": {
            "type": "Scope",
            "actions": inspect,
            "runAfter": {"Acknowledge": ["Succeeded"]},
        },
        "Outcome": {
            "type": "Compose",
            "inputs": "@if(equals(triggerBody()?['event_type'], 'jobs.on_failure'), 'FAILED', 'SUCCEEDED')",
            "runAfter": {
                "Failure_lines": ["Succeeded"],
                "Sydney_started": ["Succeeded"],
                "Sydney_finished": ["Succeeded"],
            },
        },
        "Sydney_started": {
            "type": "Compose",
            "inputs": sydney_time("start_time"),
            "runAfter": {"Inspect_run": ["Succeeded", "Failed", "TimedOut"]},
        },
        "Sydney_finished": {
            "type": "Compose",
            "inputs": sydney_time("end_time"),
            "runAfter": {"Inspect_run": ["Succeeded", "Failed", "TimedOut"]},
        },
        "Failure_lines": {
            "type": "Select",
            "inputs": {
                "from": "@variables('failures')",
                "select": "@concat('Task: ', coalesce(item()?['task'], 'unknown'), ' | Stage: ', coalesce(item()?['stage'], 'unknown'), ' | Result: ', coalesce(item()?['result'], 'See task results'), '\nPipeline ID: ', coalesce(item()?['pipeline_id'], 'See task results'), ' | Update ID: ', coalesce(item()?['update_id'], 'Unavailable'), '\nDataset/flow: ', coalesce(item()?['dataset_or_flow'], 'Unavailable'), '\nAttributed sources: ', if(empty(item()?['sources']), 'Unknown; see configured sources for job scope', join(item()?['sources'], ', ')), '\nError: ', coalesce(item()?['error_message'], item()?['diagnostics'], 'Unavailable; inspect the run link.'), '\nError details: ', coalesce(item()?['error_details'], 'See error above'))",
            },
            "runAfter": {"Inspect_run": ["Succeeded", "Failed", "TimedOut"]},
        },
        "Deliver": {"type": "Scope", "actions": deliver, "runAfter": {"Outcome": ["Succeeded"]}},
        "Check_diagnostics": {
            "type": "If",
            "expression": "@or(not(equals(actions('Inspect_run')?['status'], 'Succeeded')), greater(length(variables('diagnostic_warnings')), 0))",
            "actions": {
                "Degraded_diagnostics": failure(
                    "Notification submitted with incomplete diagnostics; check managed identity access and Databricks APIs."
                )
            },
            "else": {"actions": {}},
            "runAfter": {"Deliver": ["Succeeded"]},
        },
    }
    return {
        "$schema": "https://schema.management.azure.com/providers/Microsoft.Logic/schemas/2016-06-01/workflowdefinition.json#",
        "contentVersion": "1.0.0.0",
        "parameters": {
            "routes": {"type": "Object"},
            "sender_mailbox": {"type": "String"},
            "group_lookup_uri": {"type": "String"},
            "max_recipients": {"type": "Int"},
            "task_stages": {"type": "Object"},
        },
        "triggers": {
            "receive": {
                "type": "Request",
                "kind": "Http",
                "inputs": {
                    "method": "POST",
                    "schema": {
                        "type": "object",
                        "required": ["event_type", "workspace_id", "job", "run"],
                        "properties": {
                            "event_type": {"enum": ["jobs.on_success", "jobs.on_failure"]},
                            "workspace_id": {"type": ["string", "integer"]},
                            "job": {
                                "type": "object",
                                "required": ["job_id", "name"],
                                "properties": {
                                    "job_id": {"type": ["string", "integer"]},
                                    "name": {"type": "string"},
                                },
                            },
                            "run": {
                                "type": "object",
                                "required": ["run_id"],
                                "properties": {"run_id": {"type": ["string", "integer"]}},
                            },
                        },
                    },
                },
                "runtimeConfiguration": {"secureData": {"properties": ["inputs", "outputs"]}},
            }
        },
        "actions": {
            **{
                f"Initialize_{index}": {
                    "type": "InitializeVariable",
                    "inputs": {"variables": [variable]},
                    "runAfter": {f"Initialize_{index - 1}": ["Succeeded"]} if index else {},
                }
                for index, variable in enumerate(init)
            },
            "Allowed_workspace": {
                "type": "If",
                "expression": "@contains(parameters('routes'), string(triggerBody()?['workspace_id']))",
                "actions": accepted,
                "else": {
                    "actions": {
                        "Reject": {
                            "type": "Response",
                            "kind": "Http",
                            "inputs": {"statusCode": 403},
                            "runAfter": {},
                        }
                    }
                },
                "runAfter": {f"Initialize_{len(init) - 1}": ["Succeeded"]},
            },
        },
        "outputs": {},
    }


def workflow_resource(app, routes):
    name = app["entra_security_group_name"].replace("'", "''")
    lookup = (
        "https://graph.microsoft.com/v1.0/groups?$filter="
        + quote(f"displayName eq '{name}' and securityEnabled eq true", safe="")
        + "&$select=id,displayName&$top=2"
    )
    values = {
        "routes": routes,
        "sender_mailbox": app["sender_mailbox"],
        "group_lookup_uri": lookup,
        "max_recipients": app["max_recipients"],
        "task_stages": TASK_STAGES,
    }
    return {
        "location": app["location"],
        "identity": {"type": "SystemAssigned"},
        "properties": {
            "state": "Enabled",
            "definition": workflow_definition(),
            "parameters": {key: {"value": value} for key, value in values.items()},
        },
    }

"""Each tool's title: what a host shows a person in place of its name ("Run a shell command", not run_shell). MCP's
display order is `title`, then `annotations.title`, then the name; `server._register_tools` sets both, with the tool's
hints. What must know the tools' names without the server (`issue_report`'s scrubber) reads them here."""
from __future__ import annotations

TOOL_TITLES = {
    "list_facilities": "List facilities",
    "connect_facility": "Connect to a facility",
    "authenticate": "Sign in to Globus",
    "complete_login": "Finish the Globus sign-in",
    "complete_preauth": "Open the SSH login with a one-time code",
    "ensure_endpoint_up": "Bring up the endpoint",
    "run_shell": "Run a shell command",
    "poll_task": "Check on a running command",
    "reset_session": "Reset the shell session",
    "stop_endpoint": "Stop the block (stop spending)",
    "teardown_endpoint": "Tear down the endpoint",
    "login_shell": "Run a command on the login node over SSH",
    "transfer_file": "Copy a small file to or from a facility",
    "status": "Check a batch, job or campaign",
    "cancel": "Cancel a batch, job or campaign",
    "wait_for": "Wait for jobs, batches and commands",
    "node_telemetry": "Show how the nodes are used",
    "run_batch": "Run a batch of tasks",
    "submit_job": "Submit a scheduler job",
    "open_campaign": "Open a campaign",
    "open_swarm": "Open an agent swarm",
    "assign_node": "Assign a swarm node",
    "report_issue": "Draft a bug report for hpc-bridge",
}

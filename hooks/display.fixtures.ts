// Real hpc-bridge tool answers, as a client receives them: written by scripts/display_mod_fixtures.py (each
// call through the server's headline hook and FastMCP's conversion, its tool body a stand-in). Do not edit:
// re-run the script.

export const ANSWERS = {
  "connectNeedsAccount": {
    "tool": "mcp__plugin_hpc-bridge_endpoint__connect_facility",
    "input": {
      "facility": "polaris"
    },
    "result": {
      "content": [
        {
          "type": "text",
          "text": "{\n  \"summary\": \"polaris · connected, endpoint reused · next block: 1 node on debug for 00:10:00 · account needed · at most 0.17 NH\",\n  \"phase\": \"needs_account\",\n  \"facility\": \"polaris\",\n  \"reused\": true,\n  \"allocations\": [],\n  \"preauth_command\": null,\n  \"preauth_code_ok\": false,\n  \"login_url\": null,\n  \"login_mode\": null,\n  \"proposed_details\": null,\n  \"block\": {\n    \"facility\": \"polaris\",\n    \"queue\": \"debug\",\n    \"queue_source\": \"registry\",\n    \"account\": null,\n    \"account_source\": \"this_call\",\n    \"account_required\": true,\n    \"account_hint\": null,\n    \"nodes\": 1,\n    \"walltime\": \"00:10:00\",\n    \"walltime_source\": null,\n    \"max_node_hours\": 0.17,\n    \"min_charge_h\": null,\n    \"compute_only\": false,\n    \"whole_node\": null,\n    \"cores_per_node\": null,\n    \"memory_gb\": null,\n    \"memory_default\": false,\n    \"gpus_per_node\": null,\n    \"gpus_at_most\": false,\n    \"usable_cpus\": null,\n    \"cores_asked\": null,\n    \"memory_share_mb\": null,\n    \"memory_share_known\": false,\n    \"size_source\": null,\n    \"size_why\": null,\n    \"max_charge\": null,\n    \"charge_basis\": null,\n    \"derived_from\": null,\n    \"charge_unit\": null,\n    \"env\": null,\n    \"quick_partition\": null\n  },\n  \"routes\": [],\n  \"notice\": \"Connected to polaris; an account is needed.\"\n}"
        }
      ],
      "structuredContent": {
        "summary": "polaris · connected, endpoint reused · next block: 1 node on debug for 00:10:00 · account needed · at most 0.17 NH",
        "phase": "needs_account",
        "facility": "polaris",
        "reused": true,
        "allocations": [],
        "preauth_command": null,
        "preauth_code_ok": false,
        "login_url": null,
        "login_mode": null,
        "proposed_details": null,
        "block": {
          "facility": "polaris",
          "queue": "debug",
          "queue_source": "registry",
          "account": null,
          "account_source": "this_call",
          "account_required": true,
          "account_hint": null,
          "nodes": 1,
          "walltime": "00:10:00",
          "walltime_source": null,
          "max_node_hours": 0.17,
          "min_charge_h": null,
          "compute_only": false,
          "whole_node": null,
          "cores_per_node": null,
          "memory_gb": null,
          "memory_default": false,
          "gpus_per_node": null,
          "gpus_at_most": false,
          "usable_cpus": null,
          "cores_asked": null,
          "memory_share_mb": null,
          "memory_share_known": false,
          "size_source": null,
          "size_why": null,
          "max_charge": null,
          "charge_basis": null,
          "derived_from": null,
          "charge_unit": null,
          "env": null,
          "quick_partition": null
        },
        "routes": [],
        "notice": "Connected to polaris; an account is needed."
      },
      "isError": false
    }
  },
  "ensureProvisioning": {
    "tool": "mcp__plugin_hpc-bridge_endpoint__ensure_endpoint_up",
    "input": {
      "confirm_spend": true,
      "account": "proj"
    },
    "result": {
      "content": [
        {
          "type": "text",
          "text": "{\n  \"summary\": \"polaris · compute block provisioning — allocating on debug · at most 0.17 NH\",\n  \"status\": \"provisioning\",\n  \"block_state\": \"provisioning\",\n  \"session_spend\": 0.0,\n  \"session_spend_unit\": \"node-hours\",\n  \"endpoint_id\": null,\n  \"partition\": \"debug\",\n  \"account\": null,\n  \"block_job_id\": null,\n  \"spend_stopped\": null,\n  \"block\": {\n    \"facility\": \"polaris\",\n    \"queue\": \"debug\",\n    \"queue_source\": \"registry\",\n    \"account\": \"proj\",\n    \"account_source\": \"this_call\",\n    \"account_required\": false,\n    \"account_hint\": null,\n    \"nodes\": 1,\n    \"walltime\": \"00:10:00\",\n    \"walltime_source\": null,\n    \"max_node_hours\": 0.17,\n    \"min_charge_h\": null,\n    \"compute_only\": false,\n    \"whole_node\": null,\n    \"cores_per_node\": null,\n    \"memory_gb\": null,\n    \"memory_default\": false,\n    \"gpus_per_node\": null,\n    \"gpus_at_most\": false,\n    \"usable_cpus\": null,\n    \"cores_asked\": null,\n    \"memory_share_mb\": null,\n    \"memory_share_known\": false,\n    \"size_source\": null,\n    \"size_why\": null,\n    \"max_charge\": null,\n    \"charge_basis\": null,\n    \"derived_from\": null,\n    \"charge_unit\": null,\n    \"env\": null,\n    \"quick_partition\": null\n  },\n  \"notice\": \"Provisioning a compute block on debug.\",\n  \"preauth_command\": null,\n  \"jobs\": [],\n  \"jobs_elsewhere\": [],\n  \"swarms\": [],\n  \"measured\": null,\n  \"env\": null,\n  \"env_failed\": null\n}"
        }
      ],
      "structuredContent": {
        "summary": "polaris · compute block provisioning — allocating on debug · at most 0.17 NH",
        "status": "provisioning",
        "block_state": "provisioning",
        "session_spend": 0.0,
        "session_spend_unit": "node-hours",
        "endpoint_id": null,
        "partition": "debug",
        "account": null,
        "block_job_id": null,
        "spend_stopped": null,
        "block": {
          "facility": "polaris",
          "queue": "debug",
          "queue_source": "registry",
          "account": "proj",
          "account_source": "this_call",
          "account_required": false,
          "account_hint": null,
          "nodes": 1,
          "walltime": "00:10:00",
          "walltime_source": null,
          "max_node_hours": 0.17,
          "min_charge_h": null,
          "compute_only": false,
          "whole_node": null,
          "cores_per_node": null,
          "memory_gb": null,
          "memory_default": false,
          "gpus_per_node": null,
          "gpus_at_most": false,
          "usable_cpus": null,
          "cores_asked": null,
          "memory_share_mb": null,
          "memory_share_known": false,
          "size_source": null,
          "size_why": null,
          "max_charge": null,
          "charge_basis": null,
          "derived_from": null,
          "charge_unit": null,
          "env": null,
          "quick_partition": null
        },
        "notice": "Provisioning a compute block on debug.",
        "preauth_command": null,
        "jobs": [],
        "jobs_elsewhere": [],
        "swarms": [],
        "measured": null,
        "env": null,
        "env_failed": null
      },
      "isError": false
    }
  },
  "ensureUp": {
    "tool": "mcp__plugin_hpc-bridge_endpoint__ensure_endpoint_up",
    "input": {},
    "result": {
      "content": [
        {
          "type": "text",
          "text": "{\n  \"summary\": \"polaris · compute block up on debug · job 1.pbsserver · session 0.42 NH\",\n  \"status\": \"up\",\n  \"block_state\": \"warm\",\n  \"session_spend\": 0.42,\n  \"session_spend_unit\": \"node-hours\",\n  \"endpoint_id\": null,\n  \"partition\": \"debug\",\n  \"account\": null,\n  \"block_job_id\": \"1.pbsserver\",\n  \"spend_stopped\": null,\n  \"block\": null,\n  \"notice\": \"The block is warm.\",\n  \"preauth_command\": null,\n  \"jobs\": [],\n  \"jobs_elsewhere\": [],\n  \"swarms\": [],\n  \"measured\": null,\n  \"env\": null,\n  \"env_failed\": null\n}"
        }
      ],
      "structuredContent": {
        "summary": "polaris · compute block up on debug · job 1.pbsserver · session 0.42 NH",
        "status": "up",
        "block_state": "warm",
        "session_spend": 0.42,
        "session_spend_unit": "node-hours",
        "endpoint_id": null,
        "partition": "debug",
        "account": null,
        "block_job_id": "1.pbsserver",
        "spend_stopped": null,
        "block": null,
        "notice": "The block is warm.",
        "preauth_command": null,
        "jobs": [],
        "jobs_elsewhere": [],
        "swarms": [],
        "measured": null,
        "env": null,
        "env_failed": null
      },
      "isError": false
    }
  },
  "runShellExit0": {
    "tool": "mcp__plugin_hpc-bridge_endpoint__run_shell",
    "input": {
      "command": "hostname"
    },
    "result": {
      "content": [
        {
          "type": "text",
          "text": "{\n  \"summary\": \"polaris · run_shell exit 0 in 2.1 s · session 0.42 NH\",\n  \"phase\": \"complete\",\n  \"exit_code\": 0,\n  \"stdout\": \"x3006c0s13b0n0\\n\",\n  \"stderr_snippet\": \"\",\n  \"block_state\": \"warm\",\n  \"session_spend\": 0.42,\n  \"session_spend_unit\": \"node-hours\",\n  \"est_wait_s\": null,\n  \"task_id\": null,\n  \"globus_task_id\": null,\n  \"block\": null,\n  \"notice\": null,\n  \"envelope\": null,\n  \"jobs\": [],\n  \"env_failed\": null\n}"
        }
      ],
      "structuredContent": {
        "summary": "polaris · run_shell exit 0 in 2.1 s · session 0.42 NH",
        "phase": "complete",
        "exit_code": 0,
        "stdout": "x3006c0s13b0n0\n",
        "stderr_snippet": "",
        "block_state": "warm",
        "session_spend": 0.42,
        "session_spend_unit": "node-hours",
        "est_wait_s": null,
        "task_id": null,
        "globus_task_id": null,
        "block": null,
        "notice": null,
        "envelope": null,
        "jobs": [],
        "env_failed": null
      },
      "isError": false
    }
  },
  "pollRunning": {
    "tool": "mcp__plugin_hpc-bridge_endpoint__poll_task",
    "input": {
      "task_id": "compute-3"
    },
    "result": {
      "content": [
        {
          "type": "text",
          "text": "{\n  \"summary\": \"polaris · command still running · poll_task compute-3 · session 0.42 NH\",\n  \"phase\": \"running\",\n  \"exit_code\": null,\n  \"stdout\": \"\",\n  \"stderr_snippet\": \"\",\n  \"block_state\": \"warm\",\n  \"session_spend\": 0.42,\n  \"session_spend_unit\": \"node-hours\",\n  \"est_wait_s\": null,\n  \"task_id\": \"compute-3\",\n  \"globus_task_id\": null,\n  \"block\": null,\n  \"notice\": \"still running past the sync wait.\",\n  \"envelope\": null,\n  \"jobs\": [],\n  \"env_failed\": null\n}"
        }
      ],
      "structuredContent": {
        "summary": "polaris · command still running · poll_task compute-3 · session 0.42 NH",
        "phase": "running",
        "exit_code": null,
        "stdout": "",
        "stderr_snippet": "",
        "block_state": "warm",
        "session_spend": 0.42,
        "session_spend_unit": "node-hours",
        "est_wait_s": null,
        "task_id": "compute-3",
        "globus_task_id": null,
        "block": null,
        "notice": "still running past the sync wait.",
        "envelope": null,
        "jobs": [],
        "env_failed": null
      },
      "isError": false
    }
  },
  "stopDown": {
    "tool": "mcp__plugin_hpc-bridge_endpoint__stop_endpoint",
    "input": {},
    "result": {
      "content": [
        {
          "type": "text",
          "text": "{\n  \"summary\": \"polaris · stopped — spend stopped · session 0.42 NH\",\n  \"status\": \"down\",\n  \"block_state\": \"cold\",\n  \"session_spend\": 0.42,\n  \"session_spend_unit\": \"node-hours\",\n  \"endpoint_id\": null,\n  \"partition\": null,\n  \"account\": null,\n  \"block_job_id\": null,\n  \"spend_stopped\": true,\n  \"block\": null,\n  \"notice\": \"Stopped; spend stopped.\",\n  \"preauth_command\": null,\n  \"jobs\": [],\n  \"jobs_elsewhere\": [],\n  \"swarms\": [],\n  \"measured\": null,\n  \"env\": null,\n  \"env_failed\": null\n}"
        }
      ],
      "structuredContent": {
        "summary": "polaris · stopped — spend stopped · session 0.42 NH",
        "status": "down",
        "block_state": "cold",
        "session_spend": 0.42,
        "session_spend_unit": "node-hours",
        "endpoint_id": null,
        "partition": null,
        "account": null,
        "block_job_id": null,
        "spend_stopped": true,
        "block": null,
        "notice": "Stopped; spend stopped.",
        "preauth_command": null,
        "jobs": [],
        "jobs_elsewhere": [],
        "swarms": [],
        "measured": null,
        "env": null,
        "env_failed": null
      },
      "isError": false
    }
  },
  "resetSessionCold": {
    "tool": "mcp__plugin_hpc-bridge_endpoint__reset_session",
    "input": {},
    "result": {
      "content": [
        {
          "type": "text",
          "text": "{\n  \"summary\": \"polaris · session reset · session 0.42 NH\",\n  \"phase\": \"complete\",\n  \"exit_code\": null,\n  \"stdout\": \"\",\n  \"stderr_snippet\": \"\",\n  \"block_state\": \"cold\",\n  \"session_spend\": 0.42,\n  \"session_spend_unit\": \"node-hours\",\n  \"est_wait_s\": null,\n  \"task_id\": null,\n  \"globus_task_id\": null,\n  \"block\": null,\n  \"notice\": null,\n  \"envelope\": null,\n  \"jobs\": [],\n  \"env_failed\": null\n}"
        }
      ],
      "structuredContent": {
        "summary": "polaris · session reset · session 0.42 NH",
        "phase": "complete",
        "exit_code": null,
        "stdout": "",
        "stderr_snippet": "",
        "block_state": "cold",
        "session_spend": 0.42,
        "session_spend_unit": "node-hours",
        "est_wait_s": null,
        "task_id": null,
        "globus_task_id": null,
        "block": null,
        "notice": null,
        "envelope": null,
        "jobs": [],
        "env_failed": null
      },
      "isError": false
    }
  },
  "connectAnvil": {
    "tool": "mcp__plugin_hpc-bridge_endpoint__connect_facility",
    "input": {
      "facility": "anvil"
    },
    "result": {
      "content": [
        {
          "type": "text",
          "text": "{\n  \"summary\": \"anvil · bringing up the login node\",\n  \"phase\": \"provisioning\",\n  \"facility\": \"anvil\",\n  \"reused\": false,\n  \"allocations\": [],\n  \"preauth_command\": null,\n  \"preauth_code_ok\": false,\n  \"login_url\": null,\n  \"login_mode\": null,\n  \"proposed_details\": null,\n  \"block\": null,\n  \"routes\": [],\n  \"notice\": \"Bringing up the login node on anvil.\"\n}"
        }
      ],
      "structuredContent": {
        "summary": "anvil · bringing up the login node",
        "phase": "provisioning",
        "facility": "anvil",
        "reused": false,
        "allocations": [],
        "preauth_command": null,
        "preauth_code_ok": false,
        "login_url": null,
        "login_mode": null,
        "proposed_details": null,
        "block": null,
        "routes": [],
        "notice": "Bringing up the login node on anvil."
      },
      "isError": false
    }
  },
  "authenticateNeedsLogin": {
    "tool": "mcp__plugin_hpc-bridge_endpoint__authenticate",
    "input": {},
    "result": {
      "content": [
        {
          "type": "text",
          "text": "{\n  \"summary\": \"Globus login needed — open the link it gives\",\n  \"phase\": \"needs_login\",\n  \"login_url\": \"https://auth.globus.org/v2/oauth2/authorize\",\n  \"login_mode\": \"browser\",\n  \"notice\": \"Open the link to log in.\"\n}"
        }
      ],
      "structuredContent": {
        "summary": "Globus login needed — open the link it gives",
        "phase": "needs_login",
        "login_url": "https://auth.globus.org/v2/oauth2/authorize",
        "login_mode": "browser",
        "notice": "Open the link to log in."
      },
      "isError": false
    }
  },
  "listFacilities": {
    "tool": "mcp__plugin_hpc-bridge_endpoint__list_facilities",
    "input": {},
    "result": {
      "content": [
        {
          "type": "text",
          "text": "2 facilities: anvil, polaris"
        },
        {
          "type": "text",
          "text": "{\n  \"subject\": \"x:anvil\",\n  \"id\": \"anvil\",\n  \"facility\": \"F\",\n  \"description\": \"d\",\n  \"display_name\": \"D\",\n  \"provenance\": \"curated\",\n  \"routes\": [\n    {\n      \"route\": \"facility\",\n      \"can\": \"compute\",\n      \"needs\": \"an account\",\n      \"proven\": \"2026-12-01\",\n      \"quick_start\": null\n    }\n  ],\n  \"scheduler\": \"pbs\"\n}"
        },
        {
          "type": "text",
          "text": "{\n  \"subject\": \"x:polaris\",\n  \"id\": \"polaris\",\n  \"facility\": \"F\",\n  \"description\": \"d\",\n  \"display_name\": \"D\",\n  \"provenance\": \"curated\",\n  \"routes\": [\n    {\n      \"route\": \"facility\",\n      \"can\": \"compute\",\n      \"needs\": \"an account\",\n      \"proven\": \"2026-12-01\",\n      \"quick_start\": null\n    }\n  ],\n  \"scheduler\": \"pbs\"\n}"
        }
      ],
      "structuredContent": {
        "result": [
          {
            "subject": "x:anvil",
            "id": "anvil",
            "facility": "F",
            "description": "d",
            "display_name": "D",
            "provenance": "curated",
            "routes": [
              {
                "route": "facility",
                "can": "compute",
                "needs": "an account",
                "proven": "2026-12-01",
                "quick_start": null
              }
            ],
            "scheduler": "pbs"
          },
          {
            "subject": "x:polaris",
            "id": "polaris",
            "facility": "F",
            "description": "d",
            "display_name": "D",
            "provenance": "curated",
            "routes": [
              {
                "route": "facility",
                "can": "compute",
                "needs": "an account",
                "proven": "2026-12-01",
                "quick_start": null
              }
            ],
            "scheduler": "pbs"
          }
        ]
      },
      "isError": false
    }
  },
  "submitRefused": {
    "tool": "mcp__plugin_hpc-bridge_endpoint__submit_job",
    "input": {
      "command": "sleep 60",
      "walltime": "00:10:00"
    },
    "result": {
      "content": [
        {
          "type": "text",
          "text": "Refused. Nothing ran: submit_job starts batch, job, campaign or swarm work, which this hpc-bridge server was started without. The user turns it on with HPC_BRIDGE_REACH=1 where hpc-bridge starts, then restarts it. Without it, run_shell(command) runs on the session's own block, and status() and cancel(id) still see and end such work."
        }
      ],
      "isError": true
    }
  }
} as const

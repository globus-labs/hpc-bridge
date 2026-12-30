-- The ledger of hpc-bridge 0.2.0 (commit 3f67cc75), written by that commit's own ledger.py: all of its tables, and
-- four swarms: open with a node in each state, closing, closed, and open with no job yet. Every value is made up.
-- Read by tests/test_swarm_jobs.py (the split of `swarm_node` into nodes and slices).
BEGIN TRANSACTION;
CREATE TABLE batch (
  id text primary key,
  created_at real not null,
  facility text,
  endpoint_id text,
  session_id text,
  shape text default 'compute',
  uec_hash text,
  command text not null,
  script_hash text,
  task_walltime_s real not null,
  results_dir text,
  idempotent integer default 0,
  chunk integer default 1,
  capacity integer default 1,
  state text not null,
  pause_reason text,
  task_group_id text,
  blocks_seen text default '[]',
  owner_host text,
  owner_pid integer,
  owner_start text,
  heartbeat real,
  cancel_requested text,
  want_at real
, cores integer, memory_mb integer, gpus integer, concurrency integer, pin integer default 1, pilot integer default 0, sized integer default 0, sizing_defaulted text, proposal text, pilot_saved text, size_owed integer default 0, needs_yes text, env text, campaign_id text, backend text);
CREATE TABLE block (
  endpoint_id text not null,
  request text not null,
  facility text,
  entry text,
  mep integer default 0,
  scheduler text,
  uec_hash text,
  partition text,
  account text,
  walltime_s real,
  confirmed_at real not null,
  job text,
  up_at real,
  session text,
  owner_host text,
  owner_pid integer,
  owner_start text,
  ended_at real,
  ended_how text, owner_ns text, owner_machine text, held text, nodes integer, row text,
  primary key (endpoint_id, request)
);
CREATE TABLE block_measure (
  endpoint_id text,
  uec_hash text not null,
  block_job text not null default '',
  measure text not null,
  at real,
  primary key (endpoint_id, uec_hash, block_job)
);
CREATE TABLE block_workers (
  endpoint_id text,
  uec_hash text not null,
  block_job text not null default '',
  workers integer not null,
  at real,
  primary key (endpoint_id, uec_hash, block_job)
);
CREATE TABLE campaign (
  id text primary key,
  created_at real not null,
  facility text,
  endpoint_id text,
  scheduler text,
  session text,
  envelope_id text,
  job_id text,
  token integer not null,
  uec text not null,
  uec_hash text not null,
  pool text,
  terms text,
  task_walltime_s real not null,
  walltime_s real not null,
  max_blocks integer not null,
  nodes integer default 1,
  workers_per_node integer,
  workers_seen integer,
  drain_period_s real,
  max_idletime_s real,
  deadline real not null,
  at_deadline text default 'drain',
  state text not null,
  pause_reason text,
  uep_id text,
  blocks_seen text default '[]',
  walls text default '[]',
  owner_host text,
  owner_pid integer,
  owner_start text,
  heartbeat real,
  closed_at real,
  close_reason text
, abort_at real, last_send_at real, backend text, untied integer, blocks_before integer);
CREATE TABLE envelope (
  id text primary key,
  created_at real not null,
  facility text,
  endpoint_id text,
  account text,
  unit text,
  cap real not null,
  max_jobs integer,
  max_nodes_per_block integer,
  accounts text default '[]',
  partitions text default '[]',
  deadline real not null,
  at_deadline text default 'drain',
  site_backstop text,
  approved_by text,
  approved_at real,
  owner_host text,
  owner_pid integer,
  owner_start text,
  state text not null,
  closed_at real,
  close_reason text,
  spent real default 0,
  committed real default 0,
  unledgered text default '[]',
  unledgered_hold real default 0,
  excluded text default '[]',
  metered_at real
, max_concurrent_blocks integer, agents text, opened_for text);
INSERT INTO "envelope" VALUES('env-000000000001',1789993160.0,'alpha',NULL,'proj','node-hours',20.0,NULL,NULL,'[]','[]',1790003600.0,'drain',NULL,'swm-000000000001',1789993160.0,'login-a',999999,'Mon Sep 21 00:00:00 2026','open',NULL,NULL,0.0,0.0,'[]',0.0,'[]',NULL,NULL,NULL,NULL);
INSERT INTO "envelope" VALUES('env-000000000002',1789993160.0,'alpha',NULL,'proj','node-hours',20.0,NULL,NULL,'[]','[]',1790003600.0,'drain',NULL,'swm-000000000002',1789993160.0,'login-a',999999,'Mon Sep 21 00:00:00 2026','open',NULL,NULL,0.0,0.0,'[]',0.0,'[]',NULL,NULL,NULL,NULL);
INSERT INTO "envelope" VALUES('env-000000000003',1789993160.0,'alpha',NULL,'proj','node-hours',20.0,NULL,NULL,'[]','[]',1790003600.0,'drain',NULL,'swm-000000000003',1789993160.0,'login-a',999999,'Mon Sep 21 00:00:00 2026','closed',1789999500.0,'its swarm closed',0.0,0.0,'[]',0.0,'[]',NULL,NULL,NULL,NULL);
INSERT INTO "envelope" VALUES('env-000000000004',1789993160.0,'alpha',NULL,'proj','node-hours',20.0,NULL,NULL,'[]','[]',1790003600.0,'drain',NULL,'swm-000000000004',1789993160.0,'login-a',999999,'Mon Sep 21 00:00:00 2026','open',NULL,NULL,0.0,0.0,'[]',0.0,'[]',NULL,NULL,NULL,NULL);
CREATE TABLE event (
  seq integer primary key autoincrement,
  at real not null,
  batch_id text,
  kind text not null,
  data text
);
INSERT INTO "event" VALUES(1,1789992800.0,'swm-000000000001','swarm.request','{"coordinator": "coord-1", "digest": "d1"}');
INSERT INTO "event" VALUES(2,1789993160.0,'swm-000000000001','swarm.confirm','{"digest": "d1"}');
INSERT INTO "event" VALUES(3,1789993160.0,'swm-000000000001','swarm.open','{}');
INSERT INTO "event" VALUES(4,1789993160.0,'env-000000000001','envelope.open','{"cap": 20.0, "by": "swm-000000000001"}');
INSERT INTO "event" VALUES(5,1789993160.0,'env-000000000001','job.reserve','{"job": "job-000000000001", "worst_case": 10.0, "held_before": 0.0}');
INSERT INTO "event" VALUES(6,1789996400.0,'swm-000000000001','swarm.assign','{"handle": "hnd-000000000000", "node": 0, "worker": "w1"}');
INSERT INTO "event" VALUES(7,1789996401.0,'swm-000000000001','swarm.assign','{"handle": "hnd-000000000001", "node": 1, "worker": "w1"}');
INSERT INTO "event" VALUES(8,1789996402.0,'swm-000000000001','swarm.assign','{"handle": "hnd-000000000002", "node": 2, "worker": "w2"}');
INSERT INTO "event" VALUES(9,1789996403.0,'swm-000000000001','swarm.assign','{"handle": "hnd-000000000003", "node": 3, "worker": "w3"}');
INSERT INTO "event" VALUES(10,1789999800.0,'swm-000000000001','swarm.release','{"handle": "hnd-000000000003", "node": 3, "worker": "w3", "why": "given back by its worker"}');
INSERT INTO "event" VALUES(11,1789992800.0,'swm-000000000002','swarm.request','{"coordinator": "coord-1", "digest": "d2"}');
INSERT INTO "event" VALUES(12,1789993160.0,'swm-000000000002','swarm.confirm','{"digest": "d2"}');
INSERT INTO "event" VALUES(13,1789993160.0,'swm-000000000002','swarm.open','{}');
INSERT INTO "event" VALUES(14,1789993160.0,'env-000000000002','envelope.open','{"cap": 20.0, "by": "swm-000000000002"}');
INSERT INTO "event" VALUES(15,1789993160.0,'env-000000000002','job.reserve','{"job": "job-000000000002", "worst_case": 10.0, "held_before": 0.0}');
INSERT INTO "event" VALUES(16,1789999900.0,'swm-000000000002','swarm.close','{"reason": "the user stopped it"}');
INSERT INTO "event" VALUES(17,1789992800.0,'swm-000000000003','swarm.request','{"coordinator": "coord-1", "digest": "d3"}');
INSERT INTO "event" VALUES(18,1789993160.0,'swm-000000000003','swarm.confirm','{"digest": "d3"}');
INSERT INTO "event" VALUES(19,1789993160.0,'swm-000000000003','swarm.open','{}');
INSERT INTO "event" VALUES(20,1789993160.0,'env-000000000003','envelope.open','{"cap": 20.0, "by": "swm-000000000003"}');
INSERT INTO "event" VALUES(21,1789993160.0,'env-000000000003','job.reserve','{"job": "job-000000000003", "worst_case": 10.0, "held_before": 0.0}');
INSERT INTO "event" VALUES(22,1789996400.0,'swm-000000000003','swarm.assign','{"handle": "hnd-000000000030", "node": 0, "worker": "w1"}');
INSERT INTO "event" VALUES(23,1789999500.0,'swm-000000000003','swarm.release','{"handle": "hnd-000000000030", "node": 0, "worker": "w1", "why": "ended with the swarm''s job"}');
INSERT INTO "event" VALUES(24,1789999500.0,'swm-000000000003','swarm.close','{"reason": "its job ended"}');
INSERT INTO "event" VALUES(25,1789992800.0,'swm-000000000004','swarm.request','{"coordinator": "coord-1", "digest": "d4"}');
INSERT INTO "event" VALUES(26,1789993160.0,'swm-000000000004','swarm.confirm','{"digest": "d4"}');
INSERT INTO "event" VALUES(27,1789993160.0,'swm-000000000004','swarm.open','{}');
INSERT INTO "event" VALUES(28,1789993160.0,'env-000000000004','envelope.open','{"cap": 20.0, "by": "swm-000000000004"}');
CREATE TABLE hand (
  token text primary key,
  envelope_id text not null,
  facility text,
  session text,
  mark_path text,
  shim_dir text,
  before text default '[]',
  handle text,
  created_at real not null,
  state text not null,
  note text
);
CREATE TABLE itask (
  task_id text primary key,
  endpoint_id text,
  shape text,
  session_id text,
  result_key text,
  state_dir text,
  handle text,
  sent_at real
, block_row text, ticket text);
CREATE TABLE job (
  id text primary key,
  envelope_id text not null,
  created_at real not null,
  source text not null,
  native_id text,
  scheduler text,
  session_id text,
  approved_by text,
  partition text,
  account text,
  nodes integer,
  cores integer,
  memory_gb real,
  gpus integer,
  walltime_s real,
  tasks integer default 1,
  array_spec text,
  throttle integer,
  depends_on text default '[]',
  rate real,
  min_charge_h real,
  worst_case real not null,
  script_path text,
  script_hash text,
  deadline real,
  state text not null,
  sched_state text,
  exit_code integer,
  reason text,
  charged real default 0,
  committed real default 0,
  meter_source text default 'none',
  array_counts text default '{}',
  metered_at real,
  ended_at real,
  cancel_requested integer default 0,
  unheld integer default 0,
  hand text
, env text, blocks integer, live_seen_at real, limit_s real, no_requeue integer default 0, revived_at real, listed_at real, whole_node integer default 0, node_gpus integer, node_samplers integer default 0, run_started_at real, run_counted_s real, released_at real, clock_h real, clock_at real, endpoint_id text, own_unit text, own_rate real, cap_added real, campaign_job text, blocks_held real, mailbox text, lead_agent text, lead_started_at real, box_read_at real, heard_at real, offered_at real, took_at real, came_to_nothing text);
INSERT INTO "job" VALUES('job-000000000001','env-000000000001',1789993160.0,'swarm','1001.pbs','pbs',NULL,'swm-000000000001','capacity','proj',6,NULL,NULL,NULL,7200.0,1,NULL,NULL,'[]',6.0,NULL,10.0,NULL,NULL,NULL,'running','RUNNING',NULL,NULL,4.5,5.5,'qstat','{}',1789999940.0,NULL,0,0,NULL,NULL,NULL,NULL,NULL,0,NULL,NULL,1,NULL,0,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL);
INSERT INTO "job" VALUES('job-000000000002','env-000000000002',1789993160.0,'swarm','1002.pbs','pbs',NULL,'swm-000000000002','capacity','proj',2,NULL,NULL,NULL,7200.0,1,NULL,NULL,'[]',2.0,NULL,10.0,NULL,NULL,NULL,'running','RUNNING',NULL,NULL,4.5,5.5,'qstat','{}',1789999940.0,NULL,0,0,NULL,NULL,NULL,NULL,NULL,0,NULL,NULL,1,NULL,0,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL);
INSERT INTO "job" VALUES('job-000000000003','env-000000000003',1789993160.0,'swarm','1003.pbs','pbs',NULL,'swm-000000000003','capacity','proj',2,NULL,NULL,NULL,7200.0,1,NULL,NULL,'[]',2.0,NULL,10.0,NULL,NULL,NULL,'done','RUNNING',NULL,NULL,6.0,0.0,'qstat','{}',1789999940.0,1789999500.0,0,0,NULL,NULL,NULL,NULL,NULL,0,NULL,NULL,1,NULL,0,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL);
CREATE TABLE meta (key text primary key, value text);
INSERT INTO "meta" VALUES('schema_version','1');
CREATE TABLE meter_reading (
  seq integer primary key autoincrement,
  at real not null,
  envelope_id text not null,
  source text,
  spent real,
  committed real,
  unledgered text default '[]',
  detail text
);
CREATE TABLE node_sample (
  agent text not null,
  seq integer not null,
  kind text not null,
  ref text not null,
  host text,
  t real,
  at real not null,
  body text not null,
  primary key (agent, seq)
);
CREATE TABLE node_service (
  agent text primary key,
  kind text not null,
  ref text not null,
  seq integer not null,
  host text,
  fabric_host text,
  t real,
  at real not null,
  body text not null
);
CREATE TABLE retired (
  endpoint_id text not null,
  uec_hash text not null,
  why text,
  at real,
  primary key (endpoint_id, uec_hash)
);
CREATE TABLE slot_token (
  endpoint_id text not null default '',
  uec_hash text not null,
  token text not null,
  at real,
  primary key (endpoint_id, uec_hash)
);
CREATE TABLE steward (
  agent text primary key,
  kind text not null,
  ref text not null,
  native text,
  host text,
  end_time real,
  started_at real,
  t_started real,
  last_seq integer not null default 0,
  last_heard real,
  state text not null,
  rc integer,
  reason text,
  ended_at real,
  t_ended real,
  t_last real
);
CREATE TABLE steward_box (
  kind text not null,
  ref text not null,
  mailbox text,
  why_none text,
  exchange text,
  created_at real not null,
  read_at real,
  read_error text,
  closed_at real,
  primary key (kind, ref)
);
CREATE TABLE swarm (
  id text primary key,
  created_at real not null,
  facility text,
  endpoint_id text,
  root_id text,
  coordinator text not null,
  identity text not null,
  terms text not null,
  digest text not null,
  state text not null,
  requested_at real not null,
  opened_at real,
  closed_at real,
  close_reason text,
  owner_host text,
  owner_pid integer,
  owner_start text
, job_id text, envelope_id text, mailbox text, heartbeat real, coordinator_call real, started_at real, stop text default 'none', stop_at real, stop_step_at real, submit_task text, sweep integer default 0, session_root text, read_at real);
INSERT INTO "swarm" VALUES('swm-000000000001',1789992800.0,'alpha','ep-1','root-1','coord-1','user-1','{"account": "proj", "agents": 6, "cap": 20.0, "coordinator": "coord-1", "deadline_hours": 4.0, "facility": "alpha", "hours_per_agent": 2.0, "jobs": 1, "nodes_per_job": 6, "queue": "capacity", "rate": 1.0, "request": "-l select=N", "scheduler": "pbs", "unit": "node-hours", "walltime": "02:00:00", "worst_case": 10.0}','d1','open',1789992800.0,1789993160.0,NULL,NULL,'login-a',999999,'Mon Sep 21 00:00:00 2026','job-000000000001','env-000000000001','box-1',1789999970.0,1789999960.0,1789994600.0,'none',NULL,NULL,NULL,0,NULL,1789999980.0);
INSERT INTO "swarm" VALUES('swm-000000000002',1789992800.0,'alpha','ep-1','root-1','coord-1','user-1','{"account": "proj", "agents": 2, "cap": 20.0, "coordinator": "coord-1", "deadline_hours": 4.0, "facility": "alpha", "hours_per_agent": 2.0, "jobs": 1, "nodes_per_job": 2, "queue": "capacity", "rate": 1.0, "request": "-l select=N", "scheduler": "pbs", "unit": "node-hours", "walltime": "02:00:00", "worst_case": 10.0}','d2','closing',1789992800.0,1789993160.0,NULL,'the user stopped it','login-a',999999,'Mon Sep 21 00:00:00 2026','job-000000000002','env-000000000002','box-2',1789999970.0,1789999960.0,1789994600.0,'qdel_sent',1789999910.0,1789999920.0,NULL,0,NULL,1789999980.0);
INSERT INTO "swarm" VALUES('swm-000000000003',1789992800.0,'alpha','ep-1','root-1','coord-1','user-1','{"account": "proj", "agents": 2, "cap": 20.0, "coordinator": "coord-1", "deadline_hours": 4.0, "facility": "alpha", "hours_per_agent": 2.0, "jobs": 1, "nodes_per_job": 2, "queue": "capacity", "rate": 1.0, "request": "-l select=N", "scheduler": "pbs", "unit": "node-hours", "walltime": "02:00:00", "worst_case": 10.0}','d3','closed',1789992800.0,1789993160.0,1789999500.0,'its job ended','login-a',999999,'Mon Sep 21 00:00:00 2026','job-000000000003','env-000000000003','box-3',1789999970.0,1789999960.0,1789994600.0,'none',NULL,NULL,NULL,0,NULL,1789999980.0);
INSERT INTO "swarm" VALUES('swm-000000000004',1789992800.0,'alpha','ep-1','root-1','coord-1','user-1','{"account": "proj", "agents": 3, "cap": 20.0, "coordinator": "coord-1", "deadline_hours": 4.0, "facility": "alpha", "hours_per_agent": 2.0, "jobs": 1, "nodes_per_job": 3, "queue": "capacity", "rate": 1.0, "request": "-l select=N", "scheduler": "pbs", "unit": "node-hours", "walltime": "02:00:00", "worst_case": 10.0}','d4','open',1789992800.0,1789993160.0,NULL,NULL,'login-a',999999,'Mon Sep 21 00:00:00 2026',NULL,'env-000000000004',NULL,NULL,NULL,NULL,'none',NULL,NULL,NULL,0,NULL,NULL);
CREATE TABLE swarm_confirm (
  seq integer primary key autoincrement,
  swarm_id text not null,
  digest text not null,
  identity text not null,
  nonce text,
  iat real,
  exp real,
  id_token text,
  confirmed_at real not null
, exchange_token text, exchange_expires real);
INSERT INTO "swarm_confirm" VALUES(1,'swm-000000000001','d1','user-1',NULL,1789993160.0,1790000000.0,'signed',1789993160.0,NULL,NULL);
INSERT INTO "swarm_confirm" VALUES(2,'swm-000000000002','d2','user-1',NULL,1789993160.0,1790000000.0,NULL,1789993160.0,NULL,NULL);
INSERT INTO "swarm_confirm" VALUES(3,'swm-000000000003','d3','user-1',NULL,1789993160.0,1790000000.0,NULL,1789993160.0,NULL,NULL);
INSERT INTO "swarm_confirm" VALUES(4,'swm-000000000004','d4','user-1',NULL,1789993160.0,1790000000.0,'signed',1789993160.0,NULL,NULL);
CREATE TABLE swarm_handle (
  handle text primary key,
  swarm_id text not null,
  idx integer not null,
  worker text not null,
  agent_id text,
  assigned_at real not null,
  released_at real,
  released_why text,
  last_call real,
  busy_s real default 0,
  held_s real default 0
);
INSERT INTO "swarm_handle" VALUES('hnd-000000000000','swm-000000000001',0,'w1','agent-w1',1789996400.0,NULL,NULL,1789999950.0,1000.5,200.25);
INSERT INTO "swarm_handle" VALUES('hnd-000000000001','swm-000000000001',1,'w1','agent-w1',1789996401.0,NULL,NULL,1789999950.0,0.0,1200.0);
INSERT INTO "swarm_handle" VALUES('hnd-000000000002','swm-000000000001',2,'w2','agent-w2',1789996402.0,NULL,NULL,NULL,0.0,0.0);
INSERT INTO "swarm_handle" VALUES('hnd-000000000003','swm-000000000001',3,'w3','agent-w3',1789996403.0,1789999800.0,'given back by its worker',1789999950.0,12.5,7.5);
INSERT INTO "swarm_handle" VALUES('hnd-000000000030','swm-000000000003',0,'w1',NULL,1789996400.0,1789999500.0,'ended with the swarm''s job',NULL,0.0,0.0);
CREATE TABLE swarm_node (
  swarm_id text not null,
  idx integer not null,
  job_id text,
  host text,
  counterpart text,
  state text not null,
  handle text,
  worker text,
  running integer default 0,
  last_seen real,
  acct_at real,
  busy_s real default 0,
  held_s real default 0,
  free_s real default 0,
  starting_s real default 0,
  lost_s real default 0, said text, refused text,
  primary key (swarm_id, idx)
);
INSERT INTO "swarm_node" VALUES('swm-000000000001',0,'job-000000000001','n0','00000000-aaaa-4aaa-8aaa-aaaaaaaaaaaa','assigned','hnd-000000000000','w1',2,1789999975.0,1789999970.0,1000.5,200.25,30.0,100.0,0.0,NULL,NULL);
INSERT INTO "swarm_node" VALUES('swm-000000000001',1,'job-000000000001','n1','00000001-aaaa-4aaa-8aaa-aaaaaaaaaaaa','assigned','hnd-000000000001','w1',0,1789999974.0,1789999969.0,0.0,1200.0,0.0,101.0,0.0,NULL,NULL);
INSERT INTO "swarm_node" VALUES('swm-000000000001',2,'job-000000000001','n2','00000002-aaaa-4aaa-8aaa-aaaaaaaaaaaa','lost','hnd-000000000002','w2',1,1789999973.0,1789999968.0,50.0,0.0,0.0,102.0,640.0,NULL,NULL);
INSERT INTO "swarm_node" VALUES('swm-000000000001',3,'job-000000000001','n3','00000003-aaaa-4aaa-8aaa-aaaaaaaaaaaa','draining',NULL,NULL,1,1789999972.0,1789999967.0,0.0,0.0,0.0,103.0,0.0,NULL,NULL);
INSERT INTO "swarm_node" VALUES('swm-000000000001',4,'job-000000000001','n4','00000004-aaaa-4aaa-8aaa-aaaaaaaaaaaa','free',NULL,NULL,0,1789999971.0,1789999966.0,0.0,0.0,0.0,104.0,0.0,NULL,NULL);
INSERT INTO "swarm_node" VALUES('swm-000000000001',5,'job-000000000001',NULL,NULL,'starting',NULL,NULL,0,NULL,1789999965.0,0.0,0.0,0.0,105.0,0.0,'[{"counterpart": "00000005-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "host": "n5", "began": 1789999900.0, "read_at": 1789999910.0}]',NULL);
INSERT INTO "swarm_node" VALUES('swm-000000000002',0,'job-000000000002',NULL,NULL,'starting',NULL,NULL,0,NULL,NULL,0.0,0.0,0.0,0.0,0.0,NULL,NULL);
INSERT INTO "swarm_node" VALUES('swm-000000000002',1,'job-000000000002',NULL,NULL,'starting',NULL,NULL,0,NULL,NULL,0.0,0.0,0.0,0.0,0.0,NULL,NULL);
INSERT INTO "swarm_node" VALUES('swm-000000000003',0,'job-000000000003','n30','00000030-aaaa-4aaa-8aaa-aaaaaaaaaaaa','ended','hnd-000000000030','w1',0,NULL,NULL,77.0,0.0,0.0,0.0,0.0,NULL,NULL);
INSERT INTO "swarm_node" VALUES('swm-000000000003',1,'job-000000000003',NULL,NULL,'ended',NULL,NULL,0,NULL,NULL,0.0,0.0,0.0,0.0,0.0,NULL,'no python3 there');
CREATE TABLE swarm_request (
  request text primary key,
  handle text not null,
  session text not null,
  command text not null,
  ticket text,
  sent_at real,
  returned integer default 0
, ended_at real);
INSERT INTO "swarm_request" VALUES('req-1','hnd-000000000000','default','./run.sh','t-000000000001',1789999700.0,0,NULL);
CREATE TABLE task (
  batch_id text not null,
  idx integer not null,
  row_json text not null,
  attempt integer default 0,
  state text not null,
  task_id text,
  admitted_at real,
  started_at real,
  settled_at real,
  rc integer,
  tail text,
  stderr_tail text,
  stdout_path text,
  stdout_bytes integer,
  truncated integer default 0,
  job_id text,
  host text,
  workers integer,
  remaining_s real,
  settled_by text,
  evidence text,
  sent_job text,
  sent_uec text,
  unknown_since real,
  unheld text, req_cores integer, req_memory_mb integer, req_gpus integer, peak_rss_kb integer, cpu_s real, wall_s real, nproc integer, cpus text, gpu_ids text, why text, threads integer, oom_kills integer, not_before real, req_mem_default integer, pinned integer, r_samples integer, r_over integer, srun integer, sent_host text, sent_pid integer, sent_start text, chunk text, lost_tries integer default 0, last_try integer default 0,
  primary key (batch_id, idx)
);
CREATE TABLE tgroup (
  batch_id text not null,
  group_id text not null,
  at real,
  primary key (batch_id, group_id)
);
CREATE INDEX task_by_tid on task (task_id);
CREATE INDEX job_by_native on job (native_id);
CREATE INDEX job_by_approver on job (approved_by);
CREATE INDEX job_by_state on job (state);
CREATE INDEX swarm_handle_by_agent on swarm_handle (swarm_id, agent_id);
CREATE INDEX steward_by_ref on steward (kind, ref);
CREATE INDEX node_sample_by_ref on node_sample (kind, ref, at);
CREATE INDEX node_sample_by_at on node_sample (at);
CREATE INDEX node_service_by_ref on node_service (kind, ref);
CREATE INDEX task_holding_by_uec on task (sent_uec, state) where state in ('in_flight', 'submit_unknown', 'presumed_lost');
DELETE FROM "sqlite_sequence";
INSERT INTO "sqlite_sequence" VALUES('event',28);
INSERT INTO "sqlite_sequence" VALUES('swarm_confirm',4);
COMMIT;

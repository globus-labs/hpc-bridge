-- hpc-bridge's ledger schema as plugin 0.1.27 creates it (sqlite_master, sqlite_sequence left out): the
-- campaign migration test opens a ledger made from it (batch phase 3a, stage A).
CREATE TABLE meta (key text primary key, value text);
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
, cores integer, memory_mb integer, gpus integer, concurrency integer, pin integer default 1, pilot integer default 0, sized integer default 0, sizing_defaulted text, proposal text, pilot_saved text, size_owed integer default 0, needs_yes text, env text);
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
  unheld text, req_cores integer, req_memory_mb integer, req_gpus integer, peak_rss_kb integer, cpu_s real, wall_s real, nproc integer, cpus text, gpu_ids text, why text, threads integer, oom_kills integer, not_before real, req_mem_default integer, pinned integer, r_samples integer, r_over integer, srun integer, sent_host text, sent_pid integer, sent_start text,
  primary key (batch_id, idx)
);
CREATE INDEX task_by_tid on task (task_id);
CREATE TABLE block_workers (
  endpoint_id text,
  uec_hash text not null,
  block_job text not null default '',
  workers integer not null,
  at real,
  primary key (endpoint_id, uec_hash, block_job)
);
CREATE TABLE block_measure (
  endpoint_id text,
  uec_hash text not null,
  block_job text not null default '',
  measure text not null,
  at real,
  primary key (endpoint_id, uec_hash, block_job)
);
CREATE TABLE slot_token (
  endpoint_id text not null default '',
  uec_hash text not null,
  token text not null,
  at real,
  primary key (endpoint_id, uec_hash)
);
CREATE TABLE tgroup (
  batch_id text not null,
  group_id text not null,
  at real,
  primary key (batch_id, group_id)
);
CREATE TABLE retired (
  endpoint_id text not null,
  uec_hash text not null,
  why text,
  at real,
  primary key (endpoint_id, uec_hash)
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
);
CREATE TABLE event (
  seq integer primary key autoincrement,
  at real not null,
  batch_id text,
  kind text not null,
  data text
);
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
);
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
, env text);
CREATE INDEX job_by_native on job (native_id);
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
  ended_how text, owner_ns text, owner_machine text,
  primary key (endpoint_id, request)
);
CREATE INDEX task_holding_by_uec on task (sent_uec, state) where state in ('in_flight', 'submit_unknown', 'presumed_lost');

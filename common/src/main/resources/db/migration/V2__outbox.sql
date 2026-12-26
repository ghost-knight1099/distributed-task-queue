create table outbox (
 event_id uuid primary key, task_id uuid not null references tasks,
 topic text not null, payload jsonb not null, created_at timestamptz default now(),
 due timestamptz not null, published_at timestamptz
);
create index due_events on outbox(due) where published_at is null;

create table tasks (
 id uuid primary key, type text not null, payload jsonb not null,
 status text not null default 'PENDING', attempts int not null default 0,
 created_at timestamptz not null default now(), updated_at timestamptz not null default now(),
 result jsonb, error text, idem text unique
);
create index task_page on tasks(created_at desc,id desc);
create index task_state on tasks(status,created_at desc,id desc);

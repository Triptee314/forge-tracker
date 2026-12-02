CREATE TABLE projects (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    key               VARCHAR(10) NOT NULL UNIQUE CHECK (key ~ '^[A-Z]{2,10}$'),
    name              VARCHAR(150) NOT NULL,
    description       TEXT,
    github_repo       VARCHAR(255),
    lead_member_id    UUID NOT NULL,
    status            VARCHAR(20) NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'ARCHIVED')),
    next_task_number  INTEGER NOT NULL DEFAULT 1 CHECK (next_task_number >= 1),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE project_members (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id  UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    member_id   UUID NOT NULL,
    role        VARCHAR(20) NOT NULL CHECK (role IN ('MENTOR', 'DEVELOPER')),
    joined_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (project_id, member_id, role)
);
CREATE INDEX project_members_member ON project_members (member_id);

CREATE TABLE milestones (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id  UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name        VARCHAR(150) NOT NULL,
    due_date    DATE NOT NULL,
    UNIQUE (project_id, name)
);

CREATE TABLE labels (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id  UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name        VARCHAR(50) NOT NULL,
    color       VARCHAR(20),
    UNIQUE (project_id, name)
);

CREATE TABLE tasks (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id           UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    milestone_id         UUID REFERENCES milestones(id) ON DELETE SET NULL,
    number               INTEGER NOT NULL,
    title                VARCHAR(255) NOT NULL,
    description          TEXT,
    acceptance_criteria  TEXT,
    state                VARCHAR(20) NOT NULL DEFAULT 'BACKLOG'
        CHECK (state IN ('BACKLOG','TODO','IN_PROGRESS','IN_REVIEW','BLOCKED','DONE','CANCELLED')),
    priority             VARCHAR(20) NOT NULL DEFAULT 'MEDIUM'
        CHECK (priority IN ('URGENT','HIGH','MEDIUM','LOW')),
    type                 VARCHAR(20) NOT NULL CHECK (type IN ('FEATURE','BUG','CHORE','DOCS')),
    assignee_id          UUID,
    reviewer_id          UUID,
    created_by           UUID NOT NULL,
    due_date             DATE,
    estimate             INTEGER CHECK (estimate >= 0),
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (project_id, number)
);
CREATE INDEX tasks_project_state ON tasks (project_id, state);
CREATE INDEX tasks_assignee ON tasks (assignee_id);

CREATE TABLE task_labels (
    task_id   UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    label_id  UUID NOT NULL REFERENCES labels(id) ON DELETE CASCADE,
    PRIMARY KEY (task_id, label_id)
);

CREATE TABLE task_dependencies (
    blocker_task_id  UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    blocked_task_id  UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    PRIMARY KEY (blocker_task_id, blocked_task_id),
    CHECK (blocker_task_id <> blocked_task_id)
);

CREATE TABLE subtasks (
    id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id   UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    title     VARCHAR(255) NOT NULL,
    is_done   BOOLEAN NOT NULL DEFAULT FALSE,
    position  INTEGER NOT NULL
);

CREATE TABLE handoffs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id         UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    from_member_id  UUID NOT NULL,
    to_member_id    UUID NOT NULL,
    note            TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (from_member_id <> to_member_id)
);

CREATE TABLE comments (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id     UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    author_id   UUID NOT NULL,
    body_md     TEXT NOT NULL,
    visibility  VARCHAR(20) NOT NULL DEFAULT 'PUBLIC' CHECK (visibility IN ('PUBLIC','INTERNAL')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE pull_requests (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id    UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    repo       VARCHAR(255) NOT NULL,
    pr_number  INTEGER NOT NULL,
    url        VARCHAR(500) NOT NULL,
    ci_status  VARCHAR(20) NOT NULL DEFAULT 'PENDING'
        CHECK (ci_status IN ('PENDING','RUNNING','PASSED','FAILED','CANCELLED')),
    UNIQUE (repo, pr_number)
);

CREATE TABLE timeline_events (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id     UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    actor_id    UUID,
    kind        VARCHAR(50) NOT NULL,
    payload     JSONB NOT NULL DEFAULT '{}',
    link_url    VARCHAR(500),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX timeline_task_time ON timeline_events (task_id, created_at);

CREATE TABLE member_cache (
    member_id   UUID PRIMARY KEY,
    full_name   VARCHAR(150) NOT NULL,
    avatar_url  VARCHAR(500),
    is_active   BOOLEAN NOT NULL,
    version     INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE outbox_events (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_type    VARCHAR(100) NOT NULL,
    payload       JSONB NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at  TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL;

CREATE TABLE processed_events (
    event_id      UUID PRIMARY KEY,
    event_type    VARCHAR(100) NOT NULL,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
# Django Backend Architecture, Celery Beat Scheduling & Redis Workers

Django Backend Architecture, Celery Beat Scheduling & Redis Workers — curated by Angle Flisu Cceed (@Angleflisucceed) covering django, celery-beat, python.

- **Repository**: `Angleflisucceed/django-celery-async-ops`
- **Skills**: 3 domain-native Agent Skills
- **Stacks**: Django 5.1 / QuerySet N+1 Prevention, select_for_update, transaction.on_commit & Migrations (1), Python / Celery 5.4 Beat, Single-Scheduler Locks, UTC Crontab & Idempotent Tasks (1), Python 3.12+ / Strict Typing, asyncio.TaskGroup, Protocols & Cancellation Safety (1)
- **Diagnostic Runtime**: Node.js ESM built-ins only (`node:fs`, `node:path`) — zero external dependencies, zero network calls, zero subprocesses
- **License**: [MIT](./LICENSE)

## Quick Install

Install the full skill pack with the Agent Skills CLI:

```bash
npx skills add Angleflisucceed/django-celery-async-ops
```

List available skills or install specific skills selectively:

```bash
npx skills add Angleflisucceed/django-celery-async-ops --list
npx skills add Angleflisucceed/django-celery-async-ops --skill django
npx skills add Angleflisucceed/django-celery-async-ops --skill django --skill celery-beat
```

## Skills Catalog

| # | Skill | Title | Category | Stack Profile | Diagnostic Script | Install Command |
| ---: | :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | [`django`](./skills/django/SKILL.md) | Django | Python Web Frameworks | Django 5.1 / QuerySet N+1 Prevention, select_for_update, transaction.on_commit & Migrations | [`check-django.mjs`](./skills/django/scripts/check-django.mjs) | `npx skills add Angleflisucceed/django-celery-async-ops --skill django` |
| 2 | [`celery-beat`](./skills/celery-beat/SKILL.md) | Celery Beat | Distributed Background Job Scheduling | Python / Celery 5.4 Beat, Single-Scheduler Locks, UTC Crontab & Idempotent Tasks | [`check-celery-beat.mjs`](./skills/celery-beat/scripts/check-celery-beat.mjs) | `npx skills add Angleflisucceed/django-celery-async-ops --skill celery-beat` |
| 3 | [`python`](./skills/python/SKILL.md) | Python | Python Backend Engineering | Python 3.12+ / Strict Typing, asyncio.TaskGroup, Protocols & Cancellation Safety | [`check-python.mjs`](./skills/python/scripts/check-python.mjs) | `npx skills add Angleflisucceed/django-celery-async-ops --skill python` |

## Skill Summaries & References

| Skill | Summary | References |
| :--- | :--- | :--- |
| [`django`](./skills/django/SKILL.md) | Production Django 5.1 backend architecture covering N+1-free QuerySets, row-level `select_for_update` locking, `transaction.on_commit` side-effect safety, and zero-downtime migrations. | [Architecture](./skills/django/references/architecture-rules.md) · [Checklist](./skills/django/references/verification-checklist.md) |
| [`celery-beat`](./skills/celery-beat/SKILL.md) | Production Celery Beat distributed scheduling covering UTC crontab hygiene, single-scheduler deployment invariants, dispatch `expires` caps, `acks_late` reliability, and idempotent overlap locks. | [Architecture](./skills/celery-beat/references/architecture-rules.md) · [Checklist](./skills/celery-beat/references/verification-checklist.md) |
| [`python`](./skills/python/SKILL.md) | Production Python 3.12+ backend architecture covering structured `asyncio.TaskGroup` concurrency, `asyncio.timeout` deadlines, structural `Protocol` contracts, and exception-group resilience. | [Architecture](./skills/python/references/architecture-rules.md) · [Checklist](./skills/python/references/verification-checklist.md) |

## Repository Layout

Every skill lives under `skills/<slug>/` with five self-contained files:

```text
django-celery-async-ops/
├── README.md
├── LICENSE
├── .gitignore
└── skills/
    └── django/
        ├── SKILL.md
        ├── package.json
        ├── scripts/check-django.mjs
        └── references/
            ├── architecture-rules.md
            └── verification-checklist.md
```

## Local Verification

Every diagnostic script runs directly with Node.js (zero `npm install` required) and supports `--json`, `--strict`, `--schema`, and `--cwd <dir>`:

```bash
node --check skills/django/scripts/check-django.mjs
node skills/django/scripts/check-django.mjs --json --cwd .
node skills/django/scripts/check-django.mjs --schema --cwd .
```

## License

MIT — Copyright (c) Angle Flisu Cceed. See [LICENSE](./LICENSE).

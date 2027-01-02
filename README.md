# Django Celery Async Ops

[![Skills Registry](https://img.shields.io/badge/Skills_Registry-Angleflisucceed%2Fdjango-celery-async-ops-0A66C2?logo=github)](https://skills.sh/Angleflisucceed/django-celery-async-ops)
[![Agent Skills Spec](https://img.shields.io/badge/Agent_Skills-v1.12-blue)](https://skills.sh/Angleflisucceed/django-celery-async-ops)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](./LICENSE)
[![Agents](https://img.shields.io/badge/Agents-Claude_Code_%7C_Cursor_%7C_Codex_%7C_Windsurf-6E56CF)](https://skills.sh/Angleflisucceed/django-celery-async-ops)

Production-ready AI coding agent skills for **Django Celery Async Ops** (`django`, `celery-beat`, `python`), featuring deterministic workspace baseline diagnostics, architecture boundary rules, and pre-release verification checklists.

## Quick Install

Install any individual skill with the [`skills`](https://www.npmjs.com/package/skills) CLI:

```bash
npx skills add Angleflisucceed/django-celery-async-ops@django
```

Or install the complete repository pack:

```bash
npx skills add Angleflisucceed/django-celery-async-ops
npx skills add Angleflisucceed/django-celery-async-ops --skill django --skill celery-beat
```

## Included Skills (3)

| # | Skill | Domain | Diagnostic Script | Install Command | Summary |
| ---: | :--- | :--- | :--- | :--- | :--- |
| 1 | **[`django`](./skills/django/SKILL.md)** | Python Web Frameworks | [`check-django.mjs`](./skills/django/scripts/check-django.mjs) | `npx skills add Angleflisucceed/django-celery-async-ops@django` | Production Django 5.1 backend architecture covering N+1-free QuerySets, row-level `select_for_update` locking, `tra... |
| 2 | **[`celery-beat`](./skills/celery-beat/SKILL.md)** | Distributed Background Job Scheduling | [`check-celery-beat.mjs`](./skills/celery-beat/scripts/check-celery-beat.mjs) | `npx skills add Angleflisucceed/django-celery-async-ops@celery-beat` | Production Celery Beat distributed scheduling covering UTC crontab hygiene, single-scheduler deployment invariants,... |
| 3 | **[`python`](./skills/python/SKILL.md)** | Python Backend Engineering | [`check-python.mjs`](./skills/python/scripts/check-python.mjs) | `npx skills add Angleflisucceed/django-celery-async-ops@python` | Production Python 3.12+ backend architecture covering structured `asyncio.TaskGroup` concurrency, `asyncio.timeout`... |

## Workspace Diagnostics

Each skill includes a read-only Node.js ESM workspace inspector under `skills/<slug>/scripts/check-<slug>.mjs` supporting `--json`, `--strict`, `--schema`, and `--cwd <dir>`:

```bash
node skills/django/scripts/check-django.mjs --json
node skills/django/scripts/check-django.mjs --schema
```

## License

MIT License — see [LICENSE](./LICENSE) for details.

# Crypto Market Data Lakehouse — Zero-to-Hero Interview Guide

A complete beginner-friendly guide to mastering the architecture, codebase, UI, data pipeline, design tradeoffs, and interview questions for **Crypto Market Data Lakehouse**.

## Repository & Environment Snapshot

- **Project Name:** Crypto Market Data Lakehouse (`README.md:1`)
- **Repository Root:** `e:\Projects\Crypto Lakehouse`
- **Local Runbook:** `README.md:63-109`, `docs/USER_GUIDE.md:1-120`
- **Commit History:** 13 commits on `main`, authored by `Vinaya S Rao <vinayassrao@gmail.com>` (`git log` at Stage 0 recon)

## Table of Contents

| Stage | Status | File | Contents |
|---|---|---|---|
| **Stage 0** | Done | [`stage-00-recon-and-plan.md`](stage-00-recon-and-plan.md) | Repo inventory, live app/screens check, core 14 files, planned diagram pack, gaps/questions |
| **Stage 1** | Done | [`stage-01-foundations.md`](stage-01-foundations.md) | Zero-knowledge technology & protocol primer mapped to exact `file:line` references + 4 concept diagrams |
| **Stage 1.5** | Done (Approved) | [`stage-01.5-architecture-sync.md`](stage-01.5-architecture-sync.md) | Code-truth architecture audit vs old README diagram + approved numbered diagram (`1`–`15`, `A`–`T`) |
| **Stage 2** | Done | [`stage-02-big-picture.md`](stage-02-big-picture.md) | Non-engineer summary, 60-second interview pitch, end-to-end `1W` click trace + sequence diagram (`04b`) |
| **Stage 3** | Done | [`stage-03-diagrams.md`](stage-03-diagrams.md) | 15 Mermaid diagrams (`3a`–`3k`, reusing `02` in `3b`) + PNGs + file maps + whiteboard sketches |
| **Stage 4** | Done | [`stage-04-ui-to-code-map.md`](stage-04-ui-to-code-map.md) | 7 real live screenshots (`assets/screens/`) + clickable element-to-code lookup tables |
| **Stage 5** | Done | [`stage-05-code-walkthrough.md`](stage-05-code-walkthrough.md) | Line-by-line walkthrough of the 14 core files + 4 self-test checkpoints |
| **Stage 6** | Done | [`stage-06-design-decisions.md`](stage-06-design-decisions.md) | 10 core architecture decisions (`[From commits/docs]` vs `[Inferred]`), alternatives & trade-offs |
| **Stage 7** | Done | [`stage-07-tools-and-tech.md`](stage-07-tools-and-tech.md) | Deep dive on Python, Kafka, Postgres, dbt, Airflow, Django, Gunicorn, WhiteNoise, Chart.js, Docker, Ruff |
| **Stage 8** | Done | [`stage-08-interview-qa.md`](stage-08-interview-qa.md) | 118 complete Q&As across 10 categories (`Q001`–`Q118`, including 10 Stage 11 diagram Q&As) |
| **Stage 9** | Done | [`stage-09-honest-weaknesses.md`](stage-09-honest-weaknesses.md) | 16 honest weaknesses across security, streaming, SQL precision, UX, and CI + remediation roadmap |
| **Stage 10** | Done | [`stage-10-rapid-revision.md`](stage-10-rapid-revision.md) | 20-fact cheat sheet, top-3 whiteboard sheets, 92-term glossary, 16 author questions |
| **Stage 11** | Done | [`11-architecture-diagram-explained.md`](11-architecture-diagram-explained.md) | Box-by-box (`1`–`15`) & arrow-by-arrow (`A`–`T`) code reference, evolution timeline, consistency audit & proposed `README.md` update |

## Assets Index

- **Guide Chapters:** `14` Markdown chapters (`README.md` + `stage-00` through `11-architecture-diagram-explained.md`)
- **Screenshots:** `interview-guide/assets/screens/` *(7 verified live screenshots captured across Overview, Live Stream, Analytics Daily/Hourly, Pipeline & QA, Prometheus `/metrics/`, and Django `/admin/`)*
- **Diagrams:** `interview-guide/assets/diagrams/` *(20 Mermaid `.mmd` sources & 23 rendered `.png` diagrams verified across Stages 1, 1.5, 2, 3, 10 & 11)*
- **Compiled PDF:** [`Crypto-Lakehouse-Interview-Guide.pdf`](Crypto-Lakehouse-Interview-Guide.pdf) *(full Stage 0–11 guide compiled & verified after final consistency audit)*

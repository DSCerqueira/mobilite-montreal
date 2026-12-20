# Use of an AI assistant in this project

## Summary

GitHub Copilot was used as a software-development and documentation assistant for
Sprint 2 of the Mobilité Montréal project. It helped analyze the existing
repository, propose changes, troubleshoot failures, test implementations, and
draft technical documents.

The project owner remained responsible for the work: setting goals, reviewing
recommendations, making decisions, running commands and experiments, inspecting
cloud resources, applying database changes, and validating the final results.
The repository and execution evidence determine what is claimed to have been
implemented or tested.

## Planning and implementation

The AI assistant supported:

- Reviewing the course brief and existing project structure.
- Creating an incremental implementation roadmap.
- Identifying useful components for Bronze, Silver, Gold, drift analysis and
  deployment.
- Suggesting Python, SQL, Docker and GCP configuration changes.
- Adding or modifying source adapters, cleaning rules, quality checks, tests,
  operational records and documentation.
- Diagnosing errors by inspecting source code, test failures and command output.

Examples of project-specific troubleshooting included:

- Investigating URL-year mapping for BIXI downloads.
- Handling missing start-station keys in Silver cleaning.
- Diagnosing SQL typing for all-NULL PostgreSQL columns.
- Debugging schema registry and operational-table mismatches.
- Resolving container and FUSE staging issues.
- Preparing VM cron and Cloud Run/Cloud Scheduler configurations.

Suggestions were not accepted automatically. The project owner reviewed the
repository diff and behavior, chose which changes to apply, and ran or reviewed
the relevant tests and pipeline executions.

## Testing and evidence

The AI assistant helped prepare focused pytest cases and interpret test and run
output. It did not treat a passing explanation or successful code edit as proof
of a successful real-data pipeline run.

Final claims distinguish between:

- synthetic fixtures;
- local SQLite and JSONL fallbacks;
- PostgreSQL and MongoDB execution;
- count-level idempotency checks;
- successful deployed runs;
- isolated failure demonstrations;
- scheduled or recurring behavior that was not observed.

Recorded evidence shows that the project owner ran tests, applied or reviewed a
database migration, retried pipeline loads, checked Gold counts, queried remote
data and examined the VM and Cloud Run executions. Where evidence was incomplete,
the documentation records it as pending or not verified rather than presenting
it as a successful result.

## Notebook and documentation

The AI assistant helped draft and refine:

- the pipeline walkthrough structure;
- architecture and deployment explanations;
- limitations and data requests;
- the executive briefing;
- the project decision and evidence log;
- README setup and run instructions;
- interview-question answers.

The student-owned notebook was treated as an evidence lab log. It contains
explicitly labeled synthetic fixtures and distinguishes them from real data.
Notebook cells, commands and outputs were reviewed in the context of the recorded
project scope.

## Human judgment and validation

The AI assistant could draft options and identify likely causes, but it could not
independently verify:

- cloud account ownership or permissions;
- secret values or private credentials;
- real source availability;
- database contents;
- live service configuration;
- schedule behavior over time;
- the correctness of every external system result.

The project owner therefore performed or directly reviewed the relevant actions,
including repository changes, test runs, SQL schema changes, cloud deployment
steps and evidence collection. Final technical decisions, operational decisions
and interpretations remain the responsibility of the project owner.

## Responsible use

AI assistance was used to improve productivity and produce reviewable drafts,
not to fabricate execution evidence or hide uncertainty. Private credentials
were not reproduced in source files or documentation. Data-quality flags, PSI
scores and deployment observations are described with their limitations.

No claim is made that AI-generated text or code is free from error. Instructors,
reviewers and future maintainers should verify source code, tests, cloud
configuration and live evidence before relying on the pipeline.

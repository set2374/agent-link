# Agent guidance for Agent Link

This repository is seeded from the owner's project template. Keep this file at the root so contributors and coding assistants can find the same project rules.

## Continuous integration

Use synthetic fixtures and disposable peer identities. Never use live agent state or personal credentials in tests. Keep credentials, machine details and local paths out of commits and public logs.

- Linux and Windows CI must run on owner-approved infrastructure. Do not use hosted Linux or Windows runners, even as a fallback. Never register a runner or add a self-hosted workflow without explicit repository-owner approval.
- Admit only approved code and public or synthetic data to owned runners. Review inherited code and workflows before executing them. Preserve isolation, resource limits and required checks. Never route unreviewed fork code to privileged infrastructure.
- The manual macOS acceptance workflow must target an exact reviewed commit. Do not run PR tests on the owner's Mac. Use local syntax checks only there.
- Report skipped checks and untested platforms explicitly. A missing approved runner blocks the corresponding check.

## Engineering rules

- **Native code first**: search existing repo/platform/library capabilities
  before writing anything non-trivial; prefer configure/call/wrap/extend at the
  narrowest boundary; record a reuse review for new components.
  - The reuse review's **Search must cite a concrete artifact you inspected** —
    a repo path, optionally `:line`. Prose describing a search is not evidence
    of one, and the gate rejects it.
  - When the decision **adds or grows a component** (write-new / extend / wrap),
    Search or Native option must also show you checked **installed capability**:
    dependencies, site-packages, `pyproject`/`package.json`, an SDK or upstream
    library. Grepping the repo and skipping the dependency tree is how a
    parallel implementation of an already-installed library gets shipped.
  - **Before proposing to build something, name what you checked and found
    absent.** The gate runs at commit time and cannot see a proposal, so that
    half is behavioural.
- **Fix from first principles**: trace defects to the source; never patch the
  symptom site; regression tests cover the failure class, not the one example.

## Project specifics

- Purpose: General-purpose local peer messaging over A2A and MCP.
- Build/test: See README.md and the manual release acceptance workflow.
- Constraints: Synthetic fixtures only. No live agent state. Follow set2374/.github controls. No hosted Linux or Windows CI. No local PR tests.

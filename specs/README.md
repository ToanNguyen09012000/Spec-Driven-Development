# Spec-Driven Development (SDD)

This repo is developed **spec-first**. The spec is the source of truth; code is an implementation of the spec.

```
spec/  ──►  review  ──►  agent implements  ──►  agent tests  ──►  human review  ──►  merge
```

The spec file is committed alongside the code it describes, so any change to behaviour is visible as a diff to the spec before it is visible as a diff to the code.

---

## Why

On a 35-service platform, the expensive failure is not a bad line of code — it is a service that implements a slightly different understanding of the same rule. When intent lives only in a diff, it is invisible to review and impossible to compare across services.

Writing the spec first changes what review looks like:

| | Code-first | Spec-first |
|---|---|---|
| Reviewer sees | a diff | the diff *and* the spec it claims to implement |
| Ambiguity | resolved silently by the implementer | surfaced before implementation, in the spec |
| Intent across services | undocumented, drifts | comparable, because specs share a structure |
| "Is this what we wanted?" | hard to answer | a diff on the spec file |

---

## Spec structure

Every spec lives in `specs/<domain>/<feature>.md` and follows the same shape, so specs are comparable across services.

```markdown
# Feature: Reserve inventory for an order

## Intent
Why this exists, in one paragraph.

## Actors
Who triggers it, who consumes the result.

## Preconditions
What must be true before this runs.

## Behaviour
Numbered rules. Each rule is testable on its own.

## Invariants
Things that must remain true regardless of implementation.

## Events
Messages published, with their exact payload shape.

## Acceptance criteria
Given / When / Then — one per rule.

## Non-goals
What this deliberately does not do.
```

---

## Workflow

**1. Write the spec.** Hand-written or drafted with an agent, but a human owns it. The spec is reviewed as its own change — before any code exists.

**2. Implement with a coding agent.** The agent receives the spec, not a ticket. It reads `specs/` first, then the existing code, then implements to the acceptance criteria.

```bash
# example prompt to the agent
Implement specs/ordering/reserve-inventory.md.
Read the spec, then the existing Ordering service. Follow the Clean Architecture
layering already in the repo. Add tests for every acceptance criterion.
Do not change the spec.
```

**3. Verify against the spec.** The acceptance criteria become the test cases, one test per criterion. A change that cannot be traced to a rule is scope creep and gets reverted.

**4. Review together.** The reviewer reads the spec diff and the code diff side by side. If the code and the spec disagree, the spec wins and the code is wrong — that rule removes the most common source of drift.

**5. Merge both.** The spec change and the code change go in the same commit. A spec describing behaviour that does not exist is a broken promise in the repository.

---

## Rules that make it work

- **The spec is not documentation.** It is the contract. It is written before the code, and it is changed only deliberately.
- **Acceptance criteria are executable.** "Given / When / Then" that cannot become a test is not finished.
- **Invariants are stated explicitly.** A rule like "stock never goes negative" belongs in the spec, not only in the code.
- **Events are contracts.** If the spec says `OrderCreated` carries `Lines`, the payload shape is fixed in the spec and any consumer depending on it is protected.
- **Agents do not change specs.** An agent that finds a spec wrong stops and raises it. Silently "fixing" the spec during implementation destroys the property the whole approach depends on.
- **No code without a spec.** New endpoints, new events, new rules — all start with a spec file.

---

## Why this matters for the platform

Beyond the immediate review benefit, spec-first gives three things that a 35-service platform needs:

1. **A searchable statement of intent.** When someone asks "does anything else reserve stock?", the answer is a search across `specs/`, not a search across 35 codebases.
2. **Safer change.** A rule change is visible as a spec diff before it is visible as a code diff, so the blast radius is understood before it is caused.
3. **Faster onboarding.** A new engineer reads the specs to learn what the system is supposed to do, which is faster and less misleading than inferring behaviour from code.

The measurable effect on our own team: **35% higher throughput** and **40% faster feature delivery**, with code review and early defect detection as the main beneficiaries.

# ADR-010: The LLM words the answer; Python computes and decides

**Problem.** An investigation agent that does arithmetic or picks root causes in free text can be confidently wrong.

**Alternatives.** An LLM with tools that computes; a pure template.

**Decision.** Deterministic bootstrap regression tests and explicit ranking rules. The LLM is optional and may only rephrase. Every number in its text must match evidence, or the deterministic text is used. Telemetry strings are sanitized data, never instructions.

**Evidence.** 72-scenario suite: 0 answers with unsupported numbers, 36/36 hallucinated drafts rejected, 6/6 injections flagged. Accuracy is 100%, but on generator-labeled synthetic scenarios with large effects, so I read it as a regression test for the rules, not as an accuracy claim.

**Disadvantages.** The rules only know the failure modes I wrote down. Subtle or new causes come back as 'unexplained regression'.

**When I'd change it.** With real labeled incidents I could learn rule thresholds from data.

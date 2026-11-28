# Labeling guide (investigator evaluation)

Label each incident in `incidents.json` **from its evidence only**: don't run the investigator
first, and don't open `.answer_key_do_not_open.json`. Write `labels_<yourname>.csv`:

```
incident_id,label
inc-000,storage_slowdown
```

Allowed labels (see `labels_allowed`): pick the single most likely cause.
- `conflicting`: two or more causes are equally supported
- `no_regression`: the target metric didn't change meaningfully (less than 10%, or not significant)
- `insufficient_evidence`: the target metric is missing
- `unexplained_regression`: the target regressed but nothing in the evidence explains it

Ideally two people label independently. Then report Cohen's kappa between them alongside the
investigator's accuracy against each labeler. A kappa below 0.6 means the labels themselves are
unreliable.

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

## The hard set (v2.1)

When I started labeling the 72 synthetic incidents myself, every one was decided by the same three
mechanical rules (is p95 up >10% and significant? which single metric moved a lot? is one partition
far above the rest?). Human labels on those only confirm that the rules match the generator. I
stopped after 13 and did not report those labels.

The hard set is built to need judgment and has **no generator label at all**:

```
python -m pathrank.agent.investigator.labeling export --hard --out labeling/hard_incidents.json
python labeling/label_cli.py --name <you> --incidents labeling/hard_incidents.json
python -m pathrank.agent.investigator.labeling score --out labeling/hard_incidents.json \
       --labels labeling/labels_<you>.csv [labeling/labels_<friend>.csv]
```

24 incidents (8 kinds x 3 seeds): two causes of different strength, a significant-but-tiny change,
a deployment note that points at the wrong component, p95 just above the 10% line, lag caused by an
input surge, mild partition skew, two moderate causes, GC time up without memory growth. Ideally
labeled by two people who did not build the project, so Cohen's kappa says whether the labels
themselves are reliable before the investigator is scored against them.

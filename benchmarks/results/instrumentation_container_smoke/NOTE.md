Harness smoke run, NOT a performance result: 2-core Linux dev container, 300K synthetic events,
file source (no Kafka), n=3 per arm. Batch write time CV ~21%; the on-vs-off difference is not
significant (95% CI of the relative change spans roughly -38% to +46%). It shows the harness runs
end to end and that n=3 on a noisy machine can't detect a few-percent overhead. Re-run on the M3
with --reps 10 for a real number.

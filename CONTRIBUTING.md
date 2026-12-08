# Contributing

## Adding a check
1. Write a function `check_<name>(spec)` in `scripts/check_pipeline_spec.py` that returns `(status, message)` with status `OK`, `WARN` or `FAIL`.
2. Add it to the list in `run()`. The score is computed over that list, so the count changes for everyone.
3. Document the field in `references/spec-fields.md`.
4. Confirm `scripts/examples/pipeline.sample.json` still scores 100 and `scripts/examples/pipeline.bad.json` fails the new check.

## Changing an enum
Source types, ingestion modes and idempotency strategies are constants at the top of the checker. Change the constant, the field guide, and the table in `references/ingestion-modes.md` together.

## Testing the checker
```sh
python -I scripts/check_pipeline_spec.py scripts/examples/pipeline.sample.json
python -I scripts/check_pipeline_spec.py scripts/examples/pipeline.bad.json
```
The sample must score 100 and the bad one must score under 30.

## Limits
The checker reads the spec only. It does not connect to a source, does not run a probe, and does not check that a named table exists. The evidence notes in the skill cover the probe step.

## Style
Plain words, no em or en dashes, no company or product names in examples. Source names are invented.

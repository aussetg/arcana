# Corpus notes

This is the first seeded benchmark corpus for Arcana search.

It is intentionally split across the user's two real use cases:

1. **Known-item retrieval** — find a book or paper you already know you want.
2. **Subject discovery** — find the best resources about a subject.

## Current status

- `bench/search_queries.json` is a **v0 seed corpus**.
- Most cases currently have `expected_any_document_ids: []`.
- That means the runner can already time the queries, but quality scoring still needs curation.

## Buckets

### Known-item cases

These are the best place to start because they are easiest to judge.

Planned curation flow:

1. run each query against the current good index
2. inspect the top results
3. record acceptable `document_id` values in `expected_any_document_ids`
4. keep only stable, meaningful cases

This bucket should eventually include:

- exact title cases
- title + author cases
- compressed / partial-title variants
- later, exact ISBN / DOI / MD5 lookups where identifiers are confirmed

### Subject cases

These are intentionally harder and more subjective.

For now they mostly encode:

- the query text
- a short statement of what "good results" should look like

Planned curation flow:

1. run the query on a baseline index
2. inspect top-k results
3. decide whether the query is useful as a benchmark case
4. later add either:
   - curated `expected_any_document_ids` lists, or
   - a separate LLM-assisted judging workflow

## How we should iterate

### Phase 1 — known-item stabilization

Start by filling `expected_any_document_ids` for the known-item bucket.

This gives a reliable relevance floor before we touch FTS content.

### Phase 2 — subject-case review

Review each subject query manually and decide:

- keep
- reword
- split into narrower queries
- drop

### Phase 3 — LLM-assisted judging

Once the subject cases are stable enough, use an LLM-as-a-judge workflow to compare result sets across index variants.

Suggested judging prompt shape later:

- given query
- given top-k result metadata from baseline and candidate index variants
- decide which ranking better matches the stated intent in `notes`
- explain why

The LLM should help with iteration, but not replace human review on important cases.
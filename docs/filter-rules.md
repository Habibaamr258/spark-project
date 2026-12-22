# Filter rules and change kinds

## Kinds seen in the live data

Two live responses (100 records each) from
`https://openlibrary.org/recentchanges.json?limit=100` on 22 December 2026:

| Kind | 13:53 UTC | 14:26 UTC | What it means | Decision |
|---|---:|---:|---|---|
| `add-book` | 72 | 54 | A new book was added | Keep |
| `edit-book` | 2 | 9 | An existing book was changed | Keep |
| `new-account` | 20 | 20 | A person signed up | **Drop (our own rule)** |
| `add-cover` | 1 | 14 | A cover image was uploaded | Drop |
| `create-list` | 2 | 1 | A user made a reading list | Drop |
| `edit-list-seeds` | 2 | 0 | A user changed a reading list | Drop |
| `default-update` | 0 | 2 | A general update with no specific kind | Drop |
| `merge-works` | 1 | 0 | Two duplicate works were merged | Drop |

The mix changes from minute to minute, so other kinds can appear.

## Rules in RouteOnAttribute

| Route | Expression | Reason |
|---|---|---|
| `keep_add_book` | `${kind:equals('add-book')}` | Shows how fast the catalogue grows. |
| `keep_edit_book` | `${kind:equals('edit-book')}` | Shows how much existing data is being corrected. Together the two answer our question: is Open Library mostly growing or mostly being improved? |
| `drop_new_account` | `${kind:equals('new-account')}` | **Our own rule, for privacy.** A sign-up is about a person, not a book. It was 20% of both samples, so keeping it would also distort the percentages. It has its own route so the decision is visible on the canvas. |
| `unmatched` | everything else, or no `kind` | Covers and lists don't change the book record. A record without a kind can't be counted per kind. |

`merge-works` is dropped because it is rare (1 record in 200). To include
merges, add a route `keep_merge_works` with `${kind:equals('merge-works')}` and
connect it to `AttributesToJSON`. Nothing changes in Kafka or Spark.

## Two steps before the filter

- **EvaluateJsonPath** reads only `id`, `kind` and `timestamp`. The API also
  returns `author` and `ip`; we never extract them.
- **DetectDuplicate** drops ids seen in the last hour. Each poll returns the
  latest 100 changes, so one poll overlaps the one before it.

## Records kept and dropped

| Input | Records | Duplicates | Kept | Dropped |
|---|---:|---:|---:|---:|
| Fallback file `recentchanges_20.json` | 20 | 0 | 15 | 5 |
| `filter_test.json` | 4 | 0 | 2 | 2 |
| Three live polls | 300 | 126 | 125 | 49 |

Of the 174 different live records, 72% were kept and 28% dropped. The figures
come from the NiFi counters `kept`, `dropped` and `Duplicates Detected`.

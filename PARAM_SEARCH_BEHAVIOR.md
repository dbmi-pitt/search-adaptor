# Parameterized search: behavior notes for reviewers and documentation

Status key: **Agreed** (confirmed by Karl) · **Proposed** (recommended, awaiting confirmation) · **Architect** (needs the architect's answer).
This list is the source for the PR review checklist and for the HuBMAP and SenNet documentation, the tutorial notebook, and `search-api-spec.yaml` updates.

## A. Syntax

| # | Rule | Status |
|---|------|--------|
| A1 | AND: `attr1=v1&attr2=v2` (unchanged). | Agreed |
| A2 | OR: `attr1=v1\|attr2=v2`. `\|` replaces `&`. The percent-encoded form `%7C` is equivalent, because browsers and Python `requests` encode it. | Agreed |
| A3 | AND and OR cannot be mixed, nested or grouped. A mixed request returns 400. | Agreed |
| A4 | The same attribute may repeat in an OR list (`organ=RL\|organ=LK`). Repeating an attribute in an AND list returns 400. | Agreed |
| A5 | The entity type in the URL path always scopes the search. The AND/OR list only refines results within it. An OR list never widens the entity type. | Agreed |
| A6 | `produce-clt-manifest=true` is a **command, not a search**. It can be anywhere in the query string, with either operator or none beside it. It is taken out, together with the operator next to it (the one before it, or the one after it when it comes first), and what remains is read as the searches, an AND list or an OR list. Between a `\|` and a `&` it is ambiguous which of them should join the searches on either side, so the request returns 400. Several commands are all taken out, and the last one counts. Earlier this was "always joined with `&`, and 400 inside an OR list". That was my choice, made so that the manifest code in `app.py` could be left alone, and it is replaced by this rule; the manifest block now reads the command from the parsed request (see D6). | Agreed |
| A7 | Range: `attr=low..high`. Inclusive at both ends. `attr=low..` and `attr=..high` leave one end open. `..` alone returns 400. A low end above the high end returns 400. | Agreed |
| A8 | `=` is an exact match for every kind of attribute. `..` is the only range operator. | Agreed |
| A9 | Values for a `long` attribute: a whole number of any length (including `0`) is the stored value itself, which is epoch milliseconds for a timestamp and a byte count for a size. Dates and date-times in the ISO 8601 formats specified in B8 are converted to epoch milliseconds. Because a short number is taken literally, `created_timestamp=2024..2025` searches the values 2024 to 2025 and silently returns nothing. | Agreed |
| A10 | A date alone means its **whole UTC day**, wherever it appears. `ts=2024-01-15` matches that day. `ts=2024-01-01..2024-01-31` includes all of Jan 31. A date-time or epoch-ms value means that exact instant (to the millisecond). | Agreed |
| A11 | Numbers: integers or decimals. Booleans: `true` or `false`, any case. Invalid values return 400. | Agreed |
| A12 | A literal `\|` cannot appear in a value (it is always a separator). Literal `&` and `=` can, as `%26` and `%3D`. | Agreed |
| A13 | **Result cap.** A search that returns exactly as many hits as it asked for, the `PARAM_SEARCH_MAX_ES_DOC_HITS` setting (500 in HuBMAP), is refused with **422** and the message "Parameterized searching is capped at 500 matches. Narrow your search." (with the configured number). The hits are discarded. A search with exactly that many matches is refused too, because it cannot be told from one with more. Results always start at the first match, and there is no paging. The error is JSON, like the other errors. | Agreed |
| A14 | The cap also applies when `produce-clt-manifest=true` is given, so a capped manifest returns 422 instead of a silently incomplete one. | Proposed (it changes manifest behavior, see D6) |
| A15 | **The cap is checked on the hits OpenSearch returns, before any response is stored in S3.** A search that returns fewer hits than the cap is answered normally, and an answer too large for the gateway is returned as a 303 with a link to S3, as before. A search that reaches the cap is refused with 422 however large its response would have been, so a 303 is never returned for a search that reached the cap. **Seen live:** `files.size=..2|files.size=1099511627776..` returned a 303 with a stored response of 631,958,285 bytes holding **212** datasets, so a 303 does occur below the cap. | Agreed |

## B. How attribute types are determined

All decisions come from the index mapping, never from attribute names.

| Mapping type | Kind | Exact match (`=`) | Range (`..`) | Query field |
|---|---|---|---|---|
| `text` with `.keyword` subfield | text | phrase match | 400 | `<attr>.keyword` |
| `text` without subfield | text | phrase match | 400 | `<attr>` |
| `keyword` | keyword | phrase match | 400 | `<attr>` |
| `boolean` | boolean | `true`/`false` | 400 | `<attr>` |
| `float`, `double`, `integer`, `short`, `byte`, ... | numeric | number | numbers | `<attr>` |
| `long` | timestamp | date / date-time / epoch ms | dates / epoch ms | `<attr>` |
| anything else (`date`, `ip`, ...) | other | phrase match | 400 | `<attr>` |

- B1. The mapping is fetched for the real OpenSearch index being searched (public and consortium are separate entries), classified once, and cached. **Agreed**
- B2. An index's cache entry is (re)loaded in three cases: it is missing, it is older than **3600 seconds**, or a search names an attribute that is not in the cached copy (B5). **Agreed**
- B3. If a refresh fails and an older entry exists, the older entry stays in service and the failure is logged. If the first load fails, the request fails with 500. **Agreed**
- B4. An attribute that is absent from the mapping, even after the refresh in B5, returns **400** ("not a searchable attribute"), for exact matches and ranges alike. This includes misspellings, wrong case, the names of object attributes such as `origin_samples`, and explicit subfields such as `status.keyword`. It never silently returns zero hits. **Agreed**
- B5. When a search names an attribute that is not in the cached copy, the mapping is refreshed and the attribute looked up again. To keep a client from making every request fetch the mapping, each index keeps a dict of attribute names that a retrieval has looked for and not found, with the time of that retrieval. On a miss, entries 30 seconds old or older are dropped. A name still in the dict is rejected without a refresh. A name not in the dict is added and the mapping is retrieved, once for all such names in the request. So each distinct unrecognized name costs at most one retrieval per 30 seconds. The interval is a constructor setting; `0` means every time. **Agreed**
- B6. "Timestamp" means a field mapped as `long`. In the HuBMAP dev and prod mappings the only `long` fields are `created_timestamp`, `last_modified_timestamp` and `published_timestamp` (16 paths including nested ones). Every other number is mapped `float` by the `map_every_numeric` dynamic template. **Agreed for the initial delivery:** no reindex, and date ranges are allowed for `long` attributes only. If a `long` that is not a timestamp is ever introduced, it will accept date ranges, and that result is accepted for now. Alternatives are listed in section G. **Verified** on the HuBMAP production public and consortium entities indices: the same 16 timestamp paths in each, and no other `long` (section H). The dev files indices are an exception (B7). The exact format of the dates that are converted to numbers is specified in B8.
- B7. The dev files indices map `size` (a byte count) as `long`, so the code classes it as a timestamp beside `last_modified_at`, which is a real timestamp. **Agreed:** for `long` attributes, a bare whole number is always the literal stored value, at any length (A9), so ranges and exact matches on `size` work (`size=1000000..5000000`, `size=0..`). The cost is accepted: `size=2024-01-01..` still converts the date to epoch milliseconds and compares it with byte counts (B6), and a short number on a timestamp such as `created_timestamp=2024..2025` silently returns nothing. The production files indices do not exist yet, so their mapping must be checked again when they do.
- B8. **Date and time format.** A value for a `long` attribute that is not a whole number is read as a calendar date or date-time in the **ISO 8601 extended format** (hyphens in the date, colons in the time), and converted to an integer: the number of milliseconds since 1970-01-01T00:00:00.000Z. The accepted forms, from the minimal resolution (a day) to the most precise (a millisecond), are:

  | Resolution | Format | Example | Epoch milliseconds |
  |---|---|---|---|
  | Day (minimal) | `YYYY-MM-DD` | `2024-03-15` | low end `1710460800000`, high end `1710547199999` |
  | Minute | `YYYY-MM-DDThh:mm` | `2024-03-15T10:30` | `1710498600000` |
  | Second | `YYYY-MM-DDThh:mm:ss` | `2024-03-15T10:30:45` | `1710498645000` |
  | Millisecond (most precise) | `YYYY-MM-DDThh:mm:ss.sss` | `2024-03-15T10:30:45.123` | `1710498645123` |

  - **Fraction of a second:** exactly three digits, which is the precision of the stored values. A date-time of coarser resolution is the first millisecond of that minute or second: `2024-03-15T10:30` is 10:30:00.000, as a low bound, a high bound, and an exact match alike.
  - **Time zone designator (date-times only):** append `Z` for UTC, or an offset `+hh:mm` or `-hh:mm`. Examples: `2024-03-15T10:30:45.123Z` is `1710498645123`, `2024-03-15T10:30:45.123+01:00` is `1710495045123`, and `2024-03-15T10:30:45-05:00` is `1710516645000`. **With no designator the time is UTC.** (ISO 8601 itself would read it as local time, which a server cannot know.) A plain date takes no designator and is always a UTC day.
  - **A date is a whole day** (A10): as a low bound it is `00:00:00.000` UTC, as a high bound it is `23:59:59.999` UTC, and as an exact match it is that whole day. Every date-time is a single instant.
  - **Characters in a URL:** `+` in an offset must be sent as `%2B`, or it arrives as a space and is rejected. `:` may be sent as itself or as `%3A`.
  - **Spelling:** four-digit year, two-digit month, day, hour, minute and second, an uppercase `T` between date and time, an uppercase `Z`, and the 24-hour clock (hours 00 to 23). An impossible date or time (`2024-02-30`, hour `24`, second `60`, offset `+24:00`) returns 400.
  - **Only these forms are specified.** The values are read by Python's `datetime.fromisoformat()`, so other forms that resemble ISO 8601 may also work, depending on the version of Python the service runs. They are not part of the contract, and they are not assured of working in any future implementation. The documentation for end users presents only the forms above and says this (see F).
  - **Not dates:** a string of digits only is a whole number and is never read as a date, whatever Python version is running. `20240315` is the number 20,240,315, and `2024` is the number 2024. A date written without hyphens is therefore not a date.
- B9. **Decision: the parser stays on `datetime.fromisoformat()`.** It is not made stricter than Python. The forms in B8 are the ones guaranteed by the specification and pinned by the tests (`DateFormatTests`, and the Postman requests in folders 03 and 06, which use only those forms and impossible values). For information only, and not endorsed, forms observed to work on Python 3.12 beyond B8 are: a space or lowercase `t` between date and time, a time of hours only (`T10`), a fraction of one to nine digits (digits beyond the third are discarded), a comma as the decimal sign, offsets written `+0100` or `+01`, the ISO basic format with a time, week dates such as `2024-W11-5`, and a date followed by a zone designator. Python older than 3.11 accepts fewer of them. One of them is a trap: `2024-03-15Z` is the instant 00:00:00.000, so as a high bound it excludes nearly all of that day. The end-user documentation should not show any of these, and should say that other forms are not assured (B8). **Characterization tests:** exactly these forms are pinned, under their Python 3.12 values, in a clearly labelled place of their own: the pytest file `test/test_fromisoformat_beyond_the_standard.py` and Postman folder 10. They are not the contract. The pytest file runs, and asserts the values recorded on Python 3.12, on every Python version, and no test is skipped for the Python version. A form that another version reads differently fails its test, and the failure names the form. A form that stops working after a Python upgrade shows up there, and the end-user documentation is unaffected because it never promised it. The sandbox that produced the lists ran Python 3.12.3. **Python 3.13:** all 17 requests of Postman folder 10 returned 200 against a service running Python 3.13, so every one of these forms is accepted there too, which is why the folder is named "PYTHON 3.12,3.13". A 200 shows that a form was accepted. It shows which instant the form denotes only when a request returns hits to compare, which most do not. The pytest file, which does check the instants, has been run on 3.13, under the project's `.venv`: all 136 tests passed, including all 20 recorded forms (17 accepted, with their epoch values, and 3 refused), so Python 3.12 and 3.13 agree on every form recorded here.

## C. Changes visible to existing clients

| # | Behavior | Before | After | Status |
|---|----------|--------|-------|--------|
| C1 | Attributes mapped `keyword`, `boolean`, or numeric (e.g. `contains_human_genetic_sequences`, `publication_status`, `metadata.slide_id`, `volume`) | Always searched `<attr>.keyword`, which does not exist for these, so presumably **zero hits, no error** (verify, see D1) | Returns matches | Agreed: fix it and verify (D1) |
| C2 | Attribute repeated in an AND list | First value used, others silently ignored | 400 | Agreed |
| C3 | Empty value (`?status=`) | Searched for an empty phrase | 400 | Agreed |
| C4 | `..` in a value for a non-numeric attribute | Treated as literal text | 400 | Agreed |
| C5 | `\|` in a value (literal or `%7C`) | Treated as literal text | Separator, so an OR list | Agreed |
| C6 | Syntax errors (mixing, bad dates, ...) | n/a | 400, reported before any OpenSearch call | Proposed |
| C7 | Queries on text attributes with a `.keyword` subfield (nearly everything) | `match_phrase` on `<attr>.keyword` | Identical | n/a |
| C8 | Attribute not in the index mapping (misspelled, wrong case, object name, explicit `.keyword`) | Searched `<attr>.keyword`, which found nothing, so **zero hits, no error** | 400 after one refresh (B4, B5) | Agreed |
| C9 | Any attribute that is not in the mapping of the index the user can query | Searched `<attr>.keyword`, which found nothing: zero hits, no error | **400 for every user**, after one refresh of the cached mapping (B4, B5). The answer does not depend on who the user is or on what other indices contain. | Agreed |
| C10 | A search that matches 500 or more datasets | The first 500 are returned, with no sign that more matched | 422, no results (A13) | Agreed |

No request that returns results today changes its results, except through C2 to C5, which now return 400 or an OR list. Requests that returned empty results because the attribute does not exist (C8) now return 400.

## D. Verification for reviewers

1. **C1, a one-time manual check before deploying. It is not a test.** On the old code, `GET {production}/param-search/datasets?contains_human_genetic_sequences=true` should return 200 and an empty list, because the old code searched a field that does not exist for a boolean attribute. It is not in the Postman collection, because a test that passes on the old code and fails on the new code works against the change. After deploying, the same attribute returns datasets. On the Dev data with the new code, `contains_human_genetic_sequences=true` and `files.is_data_product=true` each match more datasets than the cap and return 422, and Postman folder 09 expects exactly that. Folder 05 is the check that inspects the hits, narrowed to one day.
2. Unit tests: `python3 -m unittest discover -s test`.
3. Type report for **each** deployment (HuBMAP and SenNet) using the mapping report snippet. Confirm that the `timestamp` list holds only the expected timestamp attributes. The SenNet mapping has not been inspected.
4. **Unrecognized attributes:** `...?statuss=Published` returns 400 with the "not a searchable attribute" message. The log shows one mapping fetch for it. Repeating the request within 30 seconds shows none. A different misspelling shows one.
5. **Existing examples:** run every example in the HuBMAP and SenNet docs pages and the tutorial notebook. Because unknown attributes now return 400, any example naming an attribute that is not in the mapping will fail loudly. Fix such examples as part of the documentation update.
6. **Manifest code: one line of the manifest block is edited, so the special PR reviewer is needed.** In `param_search_index()` the line that reads the command, `produce_manifest = request.args.get('produce-clt-manifest')`, now reads `produce_manifest = parsed_search.commands.get('produce-clt-manifest')`. It had to change because Flask's `request.args` splits a query string only on `&`, so it cannot see a command written inside an OR list, as in `a=1|b=2|produce-clt-manifest=true`, and the request would have been answered with JSON and no error. Nothing else in the block changed. The next line, which removed a `produce-clt-manifest.keyword` match from the query, now never finds one, because the parser takes the command out, and it is left in place. Separately, the cap check (A14) is one new `if opensearch_response.status_code == 200:` block between the `execute_opensearch_query()` call and `manifest_list = []`; no line of the manifest code was edited for it, but a manifest request that fills the cap now returns 422. To verify, run the manifest requests of Postman folder 08, with the command first, in the middle, and last, with `&` and with `|`.
7. **Cap:** run Postman folder 09. A broad search (`status=Published&data_access_level=public`) returns 422 with the message, and a three-day range returns results. Also run every example in the HuBMAP and SenNet docs and the tutorial notebook: any example that returns 500 or more datasets now fails with 422 and must be narrowed.
8. **Configuration, before deploying to any consumer (HuBMAP and SenNet):** add `PARAM_SEARCH_MAX_ES_DOC_HITS = 500` to `src/instance/app.cfg.example` and to every real `app.cfg`. `app.py` reads it as `self.PARAM_SEARCH_MAX_ES_DOC_HITS`, because `SearchAPI.__init__` copies every config key onto `self`. A consumer without the setting fails every parameterized search with a 500 (`AttributeError`). The module has no default of its own for the cap.
9. **The test files, kept in step.** Every test exists twice, once as a Postman request and once as a unit test, and **whenever a test changes, both are changed in the same step, and the change is reported as made to both.** There is no code that compares them. Asking for the change and checking that both were reported is the control.
   - `test/test_param_search_examples.py` has one unit test for every Postman request in folders 01 to 09 (76 of the 77; the exception is the unknown-entity-type request, which the application refuses and the module never sees). Each sends the same query to the module and checks the query it builds, or the refusal and its message. Postman checks what a server answers, and these check what the module does to produce that answer. For a request that expects 422 the test also checks that a response of exactly the query's size trips the cap and one fewer does not.
   - `test/test_fromisoformat_beyond_the_standard.py` mirrors Postman folder 10 (B9).
   - `test/test_param_search_query.py` is hand-written and covers what Postman cannot see: the mapping cache and its refresh, the parser's error cases, the cap check, the date formats of B8.
   - **Postman expectations:** every request names the HTTP status it expects in square brackets and fails if it gets another. A request that expects 200 is narrow (one day, like `created_timestamp=2024-03-15`) and must return an inspectable JSON list. A request that expects 422 is plainly broad (like `status=Published`). A 422 returned to a 200 test fails it with "NARROW THIS REQUEST". A 303 (a response stored in S3) means that the server counted fewer hits than the cap and that the response was too large to return directly, so it fails any of these tests with "TOO LARGE TO INSPECT", which says that the server counted fewer hits than the cap but that the response cannot be inspected here because of its size in bytes, and never with advice to narrow or broaden. The parameters of the data-dependent requests are provisional and are tuned from feedback.
   - **What is pinned:** both sides pin the date formats of B8 (the documented forms with their epoch milliseconds, and impossible dates and times, which return 400). Neither pins forms beyond B8, because which of them work depends on the Python version. The Python version characterization (B9) does, and is kept in its own file for that reason.
10. **Running the Python version characterization (B9):** it is the file `test/test_fromisoformat_beyond_the_standard.py`, and `pytest test` runs it with the others, on every Python version. Nothing in the test suite is skipped for the Python version. On its own: `pytest test/test_fromisoformat_beyond_the_standard.py`. A failure names the form and means that the Python running the tests reads that form differently from Python 3.12, whose values are asserted. Run under the project's `.venv` (Python 3.13), with pytest installed in that venv only (it is not in `requirements.txt`): `136 passed, 20 subtests passed`. Postman folder 10 has passed on Python 3.12 and 3.13; run it against a server on any other Python version, where a 400 is information and not a defect.
11. **A deliberate 303, and how to check it:** one request, in Postman folder 04 (`files.size=..2|files.size=1099511627776..`), expects HTTP 303 with a body that is only the URL of the response stored in S3. It matches fewer datasets than the cap but produces a very large response (the one examined was 631,958,285 bytes), so each run makes the server build and store it. To verify that such a stored response holds fewer hits than the cap, count the elements of the downloaded JSON list without loading all of it into memory:

   ```
   jq --stream -n 'reduce (inputs | select(length == 1 and (.[0] | length) == 1) | .[0][0] + 1) as $n (0; $n) | {count: ., below_cap: (. < 500)}' FILE
   ```

   It prints `{"count": N, "below_cap": true}` when N is below 500. Check the command first on a small file; this input must print a count of 3:

   ```
   echo '[{"a":1},{"b":{"c":2}},{"d":[1,2]}]' | jq --stream -n 'reduce (inputs | select(length == 1 and (.[0] | length) == 1) | .[0][0] + 1) as $n (0; $n) | {count: ., below_cap: (. < 500)}'
   ```

   `jq length FILE` gives the same count in one step but loads the whole file, which needs several gigabytes for a file this size. The streaming form reads the file once and uses little memory, and takes longer. Both commands were run on the 631,958,285-byte response of the request above and agreed: **212** elements, below the cap. The streaming command is therefore confirmed. Averages from the two stored responses seen so far: about 142 KB per dataset for the 500-hit response of 71 MB, and about 3 MB per dataset for this one, so the 10 MB gateway limit can be passed by about three datasets of the larger kind. A 303 says that the response was large. It does not say that many datasets matched.

## E. Coherence with `search-api-spec.yaml` (checked against the dev consortium mapping)

- The spec marks timestamps only with `type: integer` plus prose ("milliseconds since midnight Jan 1, 1970"), for `created_timestamp`, `last_modified_timestamp` and `published_timestamp`. Those three attributes are exactly the `long` fields in the index. The two sources agree.
- The spec covers only top-level properties of Donor, Sample, Dataset, Publication and Collection. Nested index paths (`origin_samples.created_timestamp`) are not in it, so it cannot drive type decisions at runtime.
- The spec's `integer` does **not** mean the index stores an integer: `warm_ischemia_time_value` is `keyword`, `cold_ischemia_time_value` and `start_datetime`/`end_datetime` are `text`, and `volume`/`issue` are `float`. Note that `start_datetime`/`end_datetime` are second offsets, not dates, which is why names are not used to infer types.
- The spec's `/param-search/{entity_type}` entry documents no query syntax. The 400 response is described only as "a valid entity-type parameter is required".

## F. Documentation to update (HuBMAP and SenNet pages, tutorial notebook, spec)

- Syntax A1 to A12, with an example of each: AND, OR, closed range, open-low, open-high, date, date-time.
- State clearly that `produce-clt-manifest` is a command: it can be anywhere in the request, with either operator, and is taken out before the rest is read as the searches. Between a `|` and a `&` it is ambiguous and returns 400 (A6).
- The date and time format exactly as specified in B8, with its table of examples, and the rule that a plain date is a whole UTC day while a date-time is one instant. Present only those forms. State that other formats may work depending on the version of Python the service runs, and are not assured of working in any future implementation.
- For `long` attributes, state that a whole number is the literal stored value (epoch milliseconds for timestamps, bytes for `size`), that dates are converted to epoch milliseconds, and that `2024..2025` on a timestamp is a search for those numbers, not for years.
- Which attributes accept ranges: the numeric and timestamp lists from the type report (D3, section H), per index and per deployment. Also state that numeric-looking attributes stored as text or keyword do not accept ranges.
- The result cap (A13, C10): at most 500 matches, 422 when a search reaches it, no paging, and how to narrow a search (add attributes, or a date range). Example notebooks and scripts that download everything must page by narrowing, for example by a series of timestamp ranges.
- Behavior changes C1 to C5 and C8, and the list of 400 conditions. State that attribute names are case sensitive, use dots for nested attributes, and that a subfield name such as `status.keyword` is not an attribute.
- State that any attribute that is not in the index the user can query returns 400 (C9), and that attribute names are case sensitive. Do not hedge in the error message or the docs.
- Spec: describe the new 400 cases, and document the query syntax in the `/param-search/{entity_type}` description.

## G. Alternatives for a later delivery

The initial delivery does not reindex and does not enforce a naming convention (B6). If a `long` that is not a timestamp appears, or if a more explicit contract is wanted, there are two alternatives:

1. **Declare timestamps as `date`.** Change the `*created_timestamp`, `*last_modified_timestamp` and `*published_timestamp` dynamic templates (and any other chosen fields) to `type: date` with `format: epoch_millis`. The mapping then states directly that these fields are dates. This needs a reindex. The code would also need to recognize the `date` type; today it falls into the "other" kind and rejects ranges.
2. **Enforce a naming convention.** Require that timestamp fields are named `*_timestamp` and that nothing else is mapped `long`. The code would use the name as an additional condition beside the mapped type. This needs no reindex, but it depends on every contributor keeping to the convention, and the mapping does not state it. For example, `start_datetime` and `end_datetime` look like dates but are second offsets stored as text.

A configured list of timestamp attribute paths per index is a third option. It is explicit and needs no reindex, but it is a long list to maintain, with 16 paths in the HuBMAP public index alone.

No questions for the architect are currently open.

## H. Type reports

Produced with the mapping report snippet.

### HuBMAP production, public entities (`hm_prod_public_entities`)

**timestamp (16):** `associated_collection.created_timestamp`, `associated_collection.last_modified_timestamp`, `created_timestamp`, `datasets.last_modified_timestamp`, `donor.created_timestamp`, `donor.last_modified_timestamp`, `donors.created_timestamp`, `donors.last_modified_timestamp`, `last_modified_timestamp`, `origin_samples.created_timestamp`, `origin_samples.donors.created_timestamp`, `origin_samples.donors.last_modified_timestamp`, `origin_samples.last_modified_timestamp`, `published_timestamp`, `source_samples.created_timestamp`, `source_samples.last_modified_timestamp`

**numeric (7):** `files.size`, `ingest_metadata.segmentation_metadata.ACVF`, `ingest_metadata.segmentation_metadata.Mean_SNZ`, `ingest_metadata.segmentation_metadata.QualityScore`, `issue`, `metadata.ablation_frequency_value`, `volume`

**boolean (5):** `contains_human_genetic_sequences`, `files.is_data_product`, `files.is_qa_qc`, `metadata._from_metadatatsv`, `publication_status`

**keyword (17):** `ingest_metadata.dag_provenance_list.input_parameters.value`, `metadata.barcode_offset`, `metadata.barcode_size`, `metadata.intended_tile_overlap_percentage`, `metadata.library_adapter_sequence`, `metadata.library_input_amount_value`, `metadata.roi_label`, `metadata.sample_indexing_set`, `metadata.segment_id`, `metadata.sequencing_read_format`, `metadata.tiled_image_columns`, `metadata.tiled_image_count`, `metadata.umi_offset`, `metadata.umi_size`, `metadata.warm_ischemia_time_value`, `origin_samples.metadata.warm_ischemia_time_value`, `source_samples.metadata.warm_ischemia_time_value`

**other (0), text (698).**

### HuBMAP production, consortium entities (`hm_prod_consortium_entities`)

Identical to the public index except for the following, which is why the documentation must say which index each list of attributes comes from:

- **timestamp:** the same 16.
- **numeric (9):** the 7 above, plus `anticipated_dataset_count` and `metadata.file_row`.
- **boolean:** the same 5.
- **keyword (18):** the 17 above, plus `metadata.slide_id`.
- **text (760):** 62 more than public.
- In total, 65 attributes exist only in the consortium index (2 numeric, 1 keyword, 62 text), and none exist only in the public index. No attribute has a different kind in the two indices.

The dev consortium mapping (read earlier) also has the numeric `source_samples.metadata.file_row`, which production lacks, so dev and production differ.

### Dev files indices (`hm_public_files`, `hm_consortium_files`)

The production files indices do not exist yet, because the service is being reworked. The dev indices are the best preview.

- **timestamp (2):** `last_modified_at`, `size`. `size` is a byte count mapped as `long` (B7).
- **numeric, boolean, keyword, other:** none.
- **text:** 21 in public, 22 in consortium. The one extra attribute is text.

Both the boolean and keyword lists are the attributes whose exact-match searches presumably return nothing today and start working (C1). Numeric-looking attributes that are in the keyword list, or are stored as text (`thickness_value`, `pixel_size_x_value`, and similar), do **not** support ranges. The documentation should say so, because users will expect them to.

## I. Documentation drafts, and what to verify before they are published

Drafts: `index.md` (the HuBMAP parameterized search page), `Parameter_Search_and_Download_Tutorial.ipynb`, and `search-api-spec.yaml` (the `/param-search/{entity_type}` entry only; nothing else in the file changed, and `info.version` was not changed). Not yet written: the SenNet page and notebook (the SenNet type report and mapping have not been seen). Everything below is checked against the code and the unit tests. The claims in the second table are not yet observed against a running service, and each has the request that checks it.

**Corrections to the existing text, outside the new features**

| Where | What was wrong | Now |
|---|---|---|
| Page, Response | "404 when no entities are matched." A search without `produce-clt-manifest` that matches nothing returns 200 and `[]`: the code does that, and it was seen on Dev. | 200 and `[]`; the 404 is for a manifest request only |
| Page, Inputs | "See the Donor Schema for the list of queryable Dataset parameters" | "Donor parameters" |
| Page, Inputs | a link ended with `]` instead of `)` | fixed |
| Notebook, cell 1 | a link had a stray leading `.` | fixed |
| Spec, summary | "Executes an Elasticsearch DSL query JSON via GET", copied from `/search` | describes the search by attribute values |
| Spec, description | entity types written in the singular (`'donor', 'dataset', 'sample'`); the path takes the plural | `donors`, `samples`, `datasets` |
| Spec, description | "GET method must provide a bearer token" | the token is optional |
| Spec, 200 | declared as `type: object`; the endpoint returns an array | an array, or a text manifest |
| Spec, parameters | only `produce-clt-manifest` was declared | the attribute value pairs are declared too |
| Notebook, download cell | handled 200, 303, 404, 504 only | also 204, 400, 422 |

**Claims to verify** (run against the service that will be documented; a day with no data is used where nothing should match)

| # | Claim in the page | Request | Expected | Basis |
|---|---|---|---|---|
| 1 | A search that matches nothing is 200 and `[]` | `/param-search/datasets?created_timestamp=1970-01-01` | 200, `[]` | seen on Dev |
| 2 | A manifest request that matches nothing is 404 | `/param-search/datasets?created_timestamp=1970-01-01&produce-clt-manifest=true` | 404 | code and the notebook's own comment, not seen |
| 3 | A manifest request whose matches are not datasets is 204 | `/param-search/samples?created_timestamp=<a day that has samples>&produce-clt-manifest=true` | 204 | code, not seen |
| 4 | A search that reaches the cap is 422 | `/param-search/datasets?status=Published` | 422, the cap message in `error` | seen on Dev |
| 5 | Every example in the page answers 200 or 303, and none 422 | the 11 examples, below | 200 or 303 | the module accepts each; the number of matches is not known |
| 6 | The link in a 303 expires | note how long a link lasts | the page says only "a limited time" | one link seen: about an hour |
| 7 | Timestamp and numeric attributes listed in the page | the type reports (section H) | as listed | production reports |
| 8 | The cap applies to manifest requests too (A14) | `/param-search/datasets?status=Published&produce-clt-manifest=true` | 422 | code; A14 is not yet approved |
| 9 | The notebook's new cells run | run the whole notebook once against the real service | no error | the cells were run against a simulated server only |
| 10 | A bearer token is optional: an unauthenticated request searches public data (spec, Authorization) | `/param-search/datasets?created_timestamp=2024-03-15` with no `Authorization` header | 200 or 303, not 401 | stated by Karl, seen on Dev |
| 11 | A token that is not valid is a 401 (spec, 401) | the same request with `Authorization: Bearer not-a-token` | 401 | the spec already listed a 401; not seen |
| 12 | The recognized entity types are `donors`, `samples` and `datasets` (page and spec) | `/param-search/widgets?created_timestamp=2024-03-15` | 400, with the recognized types in the message | code; the list comes from configuration |
| 13 | A manifest is produced when the command is anywhere in the request, including inside an OR list | `/param-search/datasets?created_timestamp=2024-03-15|created_timestamp=2024-03-16|produce-clt-manifest=true` | 200, a text manifest (not JSON) | the unit tests and Postman folder 08; the `app.py` line is exercised only by running the service |

The examples in 5, as they appear in the page: `dataset_type=RNAseq&metadata.is_targeted=No&created_timestamp=2024-01-01..2024-03-31` (the old example had no date range and probably exceeds the cap), `origin_samples.organ=RL&dataset_type=ATACseq` (unchanged), the same with `produce-clt-manifest=true`, `created_timestamp=2024-03-15|created_timestamp=2024-03-18`, `dataset_type=CODEX&created_timestamp=2024-01-01..2024-03-31`, `published_timestamp=2024-01-01..&created_timestamp=2023-01-01..2023-12-31`, `created_timestamp=2024-03-15T10:30:45.123`, `files.size=1..100&created_timestamp=2024-03-15`, `contains_human_genetic_sequences=true&created_timestamp=2024-03-15`, `created_timestamp=2024-01-01..2024-01-31|created_timestamp=2024-03-01..2024-03-31&produce-clt-manifest=true`, and the notebook's `dataset_type=CODEX&metadata.acquisition_instrument_model=BZ-X800&origin_samples.organ=SP` (unchanged).

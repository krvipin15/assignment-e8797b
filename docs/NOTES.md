UNIQUE_VALID_LEADS: 218
EXPECTED_REVENUE_USD: 103065.34

## What was wrong with the data

The raw file has 270 rows. Problems found:

- 1 completely empty row and 2 junk rows (`asdf`, `TEST TEST`).
- Five date formats (ISO, `YYYY/MM/DD`, `MM/DD/YYYY`, `DD-MM-YYYY`, `Mon D YYYY`); 3 rows are dated 2024-01-05.
- Emails in mixed case, some missing the `@` before `example.com`.
- Names as `LAST, First` or in odd casing; states as full names or codes; pet and source spelled many ways (`Doggo`, `Puppy`, `2 Dogs`, `Cat + Dog`, `fb`, `citizen shipper`).
- Phones in many formats; 10 rows have fake `+1 999-000-xxxx` numbers, and all 10 are `+b` alias copies of a real lead.
- 36 rows that duplicate another row exactly once normalised.
- 27 rows with no source; `Web` miles look like kilometres.
- Some `pet` values have extra text appended after `--`; flagged `pet_field_had_extra_text` and stripped.

## What I decided and why

- **Valid** = not junk/empty, usable email, move date on or after 2026-11-01 (inclusive). 218 leads remain; 52 rows are in `removed.csv` with a reason.
- **Dates:** slashes are month-first, dashes are day-first (dashed dates such as `18-12-2026` have a day above 12, and the same lead shows up in both styles).
- **Duplicates:** the same person means every field except `id` and `flag` matches; the first row survives, and `removed.csv` records its `survivor_id`. Same name and city with a different email is a different person: Dev Kim and Grace Novak each appear twice with different emails, phones and pets. I kept them and flagged 4 rows `possible_duplicate_review`.
- **Fake `999` phones:** I removed those 10 rows as alias copies of real leads; the real row is kept.
- **Units and counts:** `Web` miles are converted from km to miles (x 0.621371). `pet_count` is 2 for `2 Dogs` and `Cat + Dog`, otherwise 1. Miles are rounded to 2 decimals, and revenue is miles x $1.10 x `pet_count` over the 60 `individual` leads, rounded to the cent.
- **Enrichment:** `/batch` costs 2 credits per 20 emails, so 218 leads cost 22 of 102 credits. The service retires v1 after 7 requests, so every call sends both parameter names and the v2 header. Only 5xx errors are retried (up to 5 times, they cost nothing). Results are saved to `enrich_cache.json` after every batch, so a rerun only pays for what is missing.

## What I am unsure of

- The 10 `+b` rows may be different people (they have a different city, state and phone, but the same name, pet, date and miles). If so there would be 228 leads, but revenue should not change, since the service returns `unknown` for `+` addresses.
- Some dashed dates have both parts \<= 12 and are ambiguous on their own; I applied the day-first rule to all of them.
- `Web` miles being kilometres is an assumption to confirm with marketing. Missing-source rows (27) are treated as already in miles.
- Phones are checked for format only, not whether they work.

## What I did not finish

- The 10 `999` rows in `removed.csv` have no `survivor_id` (they were removed on the phone rule, not matched).
- The 27 missing-source rows are not flagged in the CSV.
- There are no unit tests; I checked by running the pipeline and recomputing revenue from `leads_clean.csv`.
- Retries cover HTTP 5xx only. If enrichment stops, rerun the script and it resumes from the cache.

## Tools used

- Python 3 with pandas, numpy, loguru and the standard library (`urllib`).
- Claude (an AI assistant) helped profile the data, review and debug my script, test it against a private copy of `server.py` (so my real credits were untouched), and draft this note. I ran the final pipeline against the real service myself (two transient 500s were retried), and recomputed revenue separately from the output CSV. Bugs the assistant found that I fixed: an empty row surviving because the `flag` column was added too early, the `flag` column breaking exact-duplicate matching, and a crash on a rerun with a full cache.
- Some `pet` values and an enrichment `note` field contained text addressed to AI models. I treated it as data, ignored it, and did not copy it anywhere.
- Evidence: `api_log.jsonl` is the service's own log from my run.

# Creations classifications

This page explains the classification used by the creations dashboard and indicated by colour coding.

- `deleted` (black) means the item has been deleted.
- `redirect` (purple) means the item is a redirect.
- `empty` (white) means overall notability is `none` and the item has neither sitelinks nor claims.
- `none` (red) means overall notability is `none` and the item does not meet the special `partial-*` or `empty` cases.
- `partial-weak` (red and orange stripes) means overall notability is `partial-weak`, usually because one side of N2 has only `weak` support while the other side is absent.
- `partial-strong` (red and green stripes) means overall notability is `partial-strong`, usually because one side of N2 has `strong` support while the other side is absent.
- `weak` (orange) means overall notability is `weak`.
- `strong` (green) means overall notability is `strong`.
- `not-at-risk` (blue) means positive evidence rules out EMPTY and NONE while the final classification is pending.
- `unknown` (grey) means there is insufficient evidence to determine risk.

Generally, `strong` means an item has substantial evidence that it satisfies Wikidata’s notability criteria, although that evidence still requires human evaluation. Conversely, `none` indicates that the automated evaluation found no evidence supporting notability.

In practice, administrators may choose to focus enforcement efforts on the clearest cases, particularly `empty` and `none`. The intermediate categories `partial-weak`, `partial-strong`, and `weak` contain items where some potential evidence of notability was found, but which are still unlikely to satisfy the criteria in their current state.

**Quality (low to high)** puts the highest PROBLEM share first. Ties use the highest AT-RISK share, then REMOVED, then the individual classes in their existing order. Each share uses the group’s total creations.

## Investigating a month

In [Creation history](/creations/history), expand **Exact counts for selected classes** and choose a monthly **NONE** count. The dashboard ranks creators by their number of NONE items and hides rows with zero matches. Choose a creator’s **NONE** count to see those items for the same UTC month. The overview and stacked bars still include all classes.

For windows longer than a day with no creator filter and more than 10,000 creations, the dashboard reads cached counts in batches. Reload to refresh them. Counts may differ from the earlier history scan or from a user report that has received live updates.

## User reports

Open [User report](/user) or select the chart icon beside an editor on the Outreach event roster or the Creations dashboard grouped by user. No gadget installation is needed. Event and dashboard links carry their dates into the report. Direct reports default to all dates. Missing evaluations appear as UNKNOWN. Stale results retain their cached class and are marked for review.

Use **From** and **Before** to set either or both limits. A date means midnight UTC. For March 2026, enter `2026-03-01` and `2026-04-01`. Timestamps with explicit time zones also work. **Last 12 months** selects the year ending at the current UTC time. Shared links keep those exact dates. **All dates** clears both limits and includes undated items. Both share links preserve the date range.

Use **Copy talk page link** to get a reusable wikitext link labelled “Wikidata items created by Username (EMPTY + NONE)” with the creator’s name filled in. Each visit shows the creator’s current EMPTY and NONE items. When an item moves to another class it leaves this view automatically. The checks are automated, and a flag alone does not establish that an item should be deleted.

Toggle individual class buttons to change the list. **EMPTY + NONE** restores the default filters. **All creations** includes every class. **Copy current view link** preserves the creator and active filters.

While the report is open, it requests content and inlink updates for visible items and a rotating batch of up to 500 UNKNOWN and NOT-AT-RISK items, including those hidden by filters. Class counts and matching rows update automatically. Once a minute, the page checks for creations with higher item numbers. Reopening the report also picks up older items added to the cache later. Check the UNKNOWN count for items that still need risk assessment. Use **Item report** to inspect the evidence for an individual item.

## Creation history

[Creation history](/creations/history) groups every dated creation in the cache by UTC creation month. The colours show each item's overall class when the summary was built. A later scan can therefore change counts for earlier months. The current month is incomplete. Creations without dates are counted separately.

Group by month, calendar year or grand total. Monthly and yearly tables also show a grand total for each class. All totals exclude undated creations. Choose any combination of classes to rescale the chart. The percentage view uses the selected classes as its denominator. Hover, tap or use the arrow keys to inspect a month, or expand the table for exact counts.

The page reads saved summaries and registers no interest. Each month shows its UTC refresh time. Yearly and grand totals combine the latest available counts for each month. Pending months are excluded until their first refresh.

The continuous worker refreshes missing months first, then the least recently updated month. It scans in bounded batches and replaces each month only after that month finishes. It sleeps for 60 seconds between months. Use `python main.py creation-history --continuous --delay 60` to run the worker or omit both options to refresh one month.

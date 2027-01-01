# Notability Detectors

The checker looks for three kinds of evidence that a Wikidata item is notable. **N1** covers sitelinks, **N2** covers identification and sources, and **N3** covers structural need. The overall result **N** is the highest of the three.

For details about when results refresh, see [Data flow and caches](data-flow.md).

## How to read the results

**Strong** means the evidence normally satisfies the criterion. **Weak** means there is some support. **None** means the check found no qualifying evidence. **Unknown** means the check is unresolved.

N2 combines identification (N2a) and sources (N2b).

- If either check is **unknown**, N2 is **unknown**.
- If both find evidence, N2 takes the weaker result. For example, a strong identifier and a weak source give **weak** N2.
- If only one finds evidence, N2 is **partial-strong** or **partial-weak**, according to that evidence.
- If neither finds evidence, N2 is **none**.

From highest to lowest, the results are **strong**, **unknown**, **weak**, **partial-strong**, **partial-weak**, **none**. This lets a strong result settle a check while weaker results can still change as missing evidence arrives.

**N12** is the higher of N1 and N2. The inlinks detector uses this score so that structural evidence does not propagate from item to item. **N3** is the highest of the four structural checks below.

## Where the rules come from

The checker reads source rules and two identifier classes from the [Wikidata content configuration](https://www.wikidata.org/wiki/User:Bovlb/wd-notability/content-config.jsonc) by default. If a refresh fails, it keeps the cached configuration or uses [built-in defaults](https://github.com/bovlb/wd-notability-public/blob/main/wd_notability/content/policy.py) when no cached copy is available.

The detector code defines the sitelink rules and the remaining identifier rules. The links below point to the published code.

## Sitelinks

**N1** asks whether an eligible Wikimedia page links to the item. An ordinary Wikipedia article generally gives **strong** evidence. A Commons category, a Commons category statement or a Wikisource mainspace subpage gives **weak** evidence. A redirect badge can also reduce a sitelink to **weak**.

The project and page type matter. For example, a Wiktionary mainspace entry gives **none**. A template normally gives **strong** evidence, most template subpages give **weak** evidence, and excluded subpages such as documentation and sandboxes give **none**.

See the [sitelink rules](https://github.com/bovlb/wd-notability-public/blob/main/wd_notability/content/sitelinks.py) for project, namespace, subpage and badge checks.

## Identifiers

**N2a** asks whether the item describes a clearly identifiable entity. An external identifier gives **strong** evidence unless it identifies an online account, in which case it gives **weak** evidence. The detector checks the external identifier datatype first, so an authority control identifier can give strong evidence.

For other statements, the detector checks specific properties and combinations. For example, an inventory number gives **strong** evidence, an official website gives **weak** evidence, and EXIF make and model give **weak** evidence together. A URL datatype alone does not qualify.

The configuration lists the online account and authority control classes under `identifiers.identifier_property_qids`. The [identifier rules](https://github.com/bovlb/wd-notability-public/blob/main/wd_notability/content/identifiers.py) define the other properties and combinations.

## Sources

**N2b** looks for evidence that serious, publicly available sources describe the item. The detector checks which properties appear and where they appear. It does not read or assess the cited publications.

See the `sources` section of the [Wikidata content configuration](https://www.wikidata.org/wiki/User:Bovlb/wd-notability/content-config.jsonc).

- **Inside a reference**, the detector checks `strong_reference_properties` first. If none match, it checks `weak_reference_properties`.
- **On the item itself**, properties in `other_strong_properties` or the class named by `strong_identifier_property_qid` give **strong** evidence. Properties in `weak_properties` give **weak** evidence.

## Inlinks

**N3_inlinks** checks incoming links from Wikidata items, properties and lexemes. It excludes redirects and self-links.

- A link from a property or lexeme gives **strong** evidence immediately.
- Reaching the [inlink count threshold](https://github.com/bovlb/wd-notability-public/blob/main/wd_notability/inlinks/constants.py) (currently 100) also gives **strong** evidence.
- Otherwise, the result follows the highest N12 score among the linking items. If the list is incomplete or a score is unresolved, the result is **unknown** unless a strong signal already settles it.
- A complete check with no links gives **none**.

## Structured Data on Commons Usage

**N3_sdc** gives **strong** evidence when at least one Commons media file uses the item in structured data.

## OpenStreetMap Usage

**N3_osm** gives **weak** evidence when an OpenStreetMap tag uses the item's ID as its value. The checker includes both `wikidata` and keys ending in `:wikidata`, such as `brand:wikidata`.

## Wikimedia Subscribers

**N3_wikisub** gives **weak** evidence when another Wikimedia wiki subscribes to the item. For example, a template may use data from the item.

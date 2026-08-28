# Genie

Genie assets for Sailfish, in two flavors:

- **Build presets with Genie** (builder-facing) — use Genie to explore a source and author its
  `preset.yaml` mapping, without the IDE coding agent. → `preset_genie_builder.py`, `preset_authoring_brief.md`
- **Query your OCSF data with Genie** (analyst / customer-facing) — ready-to-paste questions for
  the normalized gold tables. → **[`genie_starter_prompts.md`](genie_starter_prompts.md)**

The builder tools lean on Genie's real strength: querying the *live* bronze landing table and OCSF
gold tables in the customer's workspace — including enumerating the whole VARIANT payload with
`schema_of_variant_agg` (every key, not a sample).

| File | What it is | Use it to |
|---|---|---|
| `preset_genie_builder.py` | Databricks notebook that stands up a **Genie Agent** from a reusable template, scoped to a bronze table + its target OCSF gold table(s). | **Explore & map** — chat with the data to enumerate payload fields, measure coverage, see gold columns, and get variant→OCSF mapping suggestions. |
| `preset_authoring_brief.md` | A condensed, self-contained authoring guide distilled from the `sailfish` skill. | **Author with Genie** — paste it into a Genie conversation and ask it to *generate / redefine / validate* a `preset.yaml`. |
| `genie_starter_prompts.md` | A copy-paste library of natural-language Genie questions for the OCSF gold tables, grouped by use case (auth, network, endpoint, findings, hunting, compliance, data quality). | **Query your data** — hand to a customer/analyst to get value from the gold tables fast; seed a Genie Agent's `sample_questions` from a curated subset. |

## Which do I use?

- **Scout, then author elsewhere** (most reliable): run `preset_genie_builder.py` to create the
  Agent, chat with it to confirm the exhaustive field list and a mapping, then feed that into
  `notebooks/agent/preset_agent.py` (Foundation Model API) or hand-author the `gold:` block.
- **Author in Genie directly** (quick drafts / redefine / validate, no coding agent): open a
  Genie chat on the bronze + gold tables, paste `preset_authoring_brief.md`, and ask. Genie runs
  the discovery SQL itself, then emits the YAML.

## Honest limits of Genie-as-author

Genie is a natural-language→SQL engine, not a file-authoring agent. It *can* follow the pasted
brief and emit YAML as a text answer, but the full `sailfish` skill (SKILL.md + 9 references) is
too large to paste and would degrade Genie's reliability — which is why the brief is condensed.
For complex, multi-class presets, the notebook agent or the IDE coding agent (`.agents/skills/sailfish`)
remain the stronger authoring paths. Genie shines at the **discovery + mapping** step and at
quick **redefine / validate** passes.

## Quick start (Agent)

1. Land the source to a bronze table first (Auto Loader) — for gzipped files this is the
   reliable path.
2. Run `preset_genie_builder.py`, setting `bronze_table`, `gold_tables`, `warehouse_id`, and
   `parent_path`.
3. Open the printed Agent URL and start with: *"List every field in the bronze payload and its
   inferred type."*

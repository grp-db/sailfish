# data_policy Enum Reference

## confidentiality / confidentiality_id

| confidentiality_id | confidentiality |
|---|---|
| 1 | Unclassified *(use `confidentiality: "Unclassified"` — OCSF label is "Not Confidential" but gov standard is "Unclassified")* |
| 2 | Confidential |
| 3 | Secret |
| 4 | Top Secret |
| 5 | Private |
| 6 | Restricted |
| 99 | Other |

> Government use: CUI, FOUO → `confidentiality_id: 99, confidentiality: "Other"`
> Unclassified → `confidentiality_id: 1, confidentiality: "Unclassified"`

## category / category_id

| category_id | category |
|---|---|
| 1 | Personal |
| 2 | Governmental |
| 3 | Financial |
| 4 | Business |
| 5 | Military and Law Enforcement |
| 6 | Security |
| 99 | Other |

## org_type (free-form string)

Common values for government deployments:

| Value | Description |
|---|---|
| `federal` | Federal government agency |
| `state` | State government agency |
| `local` | Local/municipal government |
| `military` | Military branch or command |
| `intelligence` | Intelligence community |
| `law_enforcement` | Law enforcement agency |

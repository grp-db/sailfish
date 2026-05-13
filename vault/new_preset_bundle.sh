#!/usr/bin/env bash
# Run this in a Databricks notebook cell with %sh, or in any bash terminal.
#
# Usage (terminal):
#   bash vault/new_preset_bundle.sh
#
# Usage (Databricks notebook):
#   Paste the block below into a cell, add %sh as the first line, and update
#   REPO_ROOT, SOURCE, and SOURCE_TYPE before running.

REPO_ROOT=/path/to/dsl_lite   # CHANGE ME
SOURCE=aws                     # CHANGE ME  e.g. aws, gcp, okta
SOURCE_TYPE=cloudtrail         # CHANGE ME  e.g. cloudtrail, vpc_flowlogs

# ── Create pipeline preset directory and copy template ─────────────────────────
mkdir -p "${REPO_ROOT}/pipelines/customers/${SOURCE}/${SOURCE_TYPE}"

cp "${REPO_ROOT}/pipelines/templates/preset.yaml" \
   "${REPO_ROOT}/pipelines/customers/${SOURCE}/${SOURCE_TYPE}/preset.yaml"

# ── Create bundle directory layout and copy templates ──────────────────────────
mkdir -p "${REPO_ROOT}/bundles/customers/${SOURCE}/${SOURCE_TYPE}/resources"

cp "${REPO_ROOT}/bundles/templates/databricks.yml" \
   "${REPO_ROOT}/bundles/customers/${SOURCE}/${SOURCE_TYPE}/databricks.yml"

cp "${REPO_ROOT}/bundles/templates/sdp.yml" \
   "${REPO_ROOT}/bundles/customers/${SOURCE}/${SOURCE_TYPE}/resources/sdp.yml"

# ── Replace placeholders in bundle files ──────────────────────────────────────
sed -i \
  -e "s/<source>/${SOURCE}/g" \
  -e "s/<source_type>/${SOURCE_TYPE}/g" \
  -e "s/<SOURCE>/${SOURCE^^}/g" \
  -e "s/<SOURCE_TYPE>/${SOURCE_TYPE^^}/g" \
  "${REPO_ROOT}/bundles/customers/${SOURCE}/${SOURCE_TYPE}/databricks.yml" \
  "${REPO_ROOT}/bundles/customers/${SOURCE}/${SOURCE_TYPE}/resources/sdp.yml"

echo "Preset dir : pipelines/customers/${SOURCE}/${SOURCE_TYPE}/"
echo "Bundle dir : bundles/customers/${SOURCE}/${SOURCE_TYPE}/"

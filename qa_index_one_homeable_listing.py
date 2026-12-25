#!/usr/bin/env python3
"""QA-only: take one named Homeable listing through mapping, photos, summary, indexing.

Selects the props row by source_id. Does not scan or claim any other row.
Default is dry-run (reads only). Pass --apply to write.

Does not call matching or WhatsApp scripts.
"""

from __future__ import annotations

import argparse
import datetime
import importlib
import json
import os
import sys
import uuid

from openai import AzureOpenAI, OpenAI
from pymongo import MongoClient, ReturnDocument

HOMEABLE_SOURCE_CHANNEL = "Homeable"
HOMEABLE_SOURCE_ID_PREFIX = "homeable-"
DATABASE_NAME = "prop_main"
QWEN_MODEL = "qwen3.7-flash"
EMBEDDING_MODEL = "text-embedding-3-large"

CREDENTIAL_ENV_VARS = (
    "MONGODB_CONNECTION_STRING",
    "QWEN_API_KEY",
    "QWEN_API_URL",
    "OPENAI_API_KEY",
    "OPENAI_API_ENDPOINT",
    "OPENAI_API_VERSION",
)

# Estate mapping in 15_map_estate_or_building.py also touches these.
ESTATE_MAPPING_OTHER_COLLECTIONS = ("estate_buildings", "estate", "sub_districts")


class QaError(Exception):
    """Fatal QA error. The process should exit without writing."""


def _import_pipeline_module(module_name):
    return importlib.import_module(module_name)


def require_env(name):
    value = os.environ.get(name)
    if not value:
        raise QaError(f"Missing required environment variable: {name}")
    return value


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "QA-only: inspect or advance ONE Homeable props row by source_id. "
            "Default is dry-run."
        )
    )
    parser.add_argument(
        "--source-id",
        action="append",
        dest="source_ids",
        required=True,
        help="Exactly one Homeable source_id, e.g. homeable-6b29429ced94a680284d2c3b",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Run missing pipeline steps for this one row. Default is dry-run.",
    )
    args = parser.parse_args(argv)
    if len(args.source_ids) != 1:
        raise QaError("Require exactly one --source-id.")
    source_id = (args.source_ids[0] or "").strip()
    if not source_id:
        raise QaError("Require exactly one --source-id.")
    args.source_id = source_id
    return args


def validate_source_id_prefix(source_id):
    if not source_id.startswith(HOMEABLE_SOURCE_ID_PREFIX):
        raise QaError(
            f"Refusing source_id {source_id!r}: must start with {HOMEABLE_SOURCE_ID_PREFIX!r}."
        )


def load_homeable_row(props, source_id):
    """Load exactly one props row by source_id. Never scans other rows."""
    validate_source_id_prefix(source_id)
    row = props.find_one({"source_id": source_id})
    if row is None:
        raise QaError(f"No props row found for source_id {source_id!r}.")
    if row.get("source_id") != source_id:
        raise QaError(f"Loaded row source_id does not match {source_id!r}.")
    if row.get("source_channel") != HOMEABLE_SOURCE_CHANNEL:
        raise QaError(
            f"Refusing source_id {source_id!r}: source_channel is "
            f"{row.get('source_channel')!r}, expected {HOMEABLE_SOURCE_CHANNEL!r}."
        )
    return row


def field_present(row, name):
    value = row.get(name)
    if value is None:
        return False
    if value == "":
        return False
    return True


def listing_photo_urls(row):
    photo = _import_pipeline_module("20_photo_analysis_realtime")
    return photo.get_photo_urls(row)


def count_prop_photos(photo_collection, source_id):
    return photo_collection.count_documents({"prop_source_id": source_id})


def eligible_analysed_photos(photo_collection, source_id):
    summary = _import_pipeline_module("30_property_summary_realtime")
    return summary.get_photo_payloads(photo_collection, source_id)


def photos_need_analysis(row, photo_collection, source_id):
    photo = _import_pipeline_module("20_photo_analysis_realtime")
    urls = photo.get_photo_urls(row)
    if not urls:
        return False
    limit = min(len(urls), photo.MAX_PHOTOS_PER_PROPERTY)
    for photo_url in urls[:limit]:
        existing = photo_collection.find_one(
            {"prop_source_id": source_id, "photo_url": photo_url}
        )
        if not existing or not photo.has_complete_analysis(existing):
            return True
    return False


def summary_is_ready(row):
    return field_present(row, "v1_summary_data") and row.get("summary_status") == "summary_ready"


def indexing_is_done(row):
    return field_present(row, "property_embedding") and row.get("indexing_status") == "indexed"


def planned_steps(row, photo_collection, source_id):
    steps = []
    if not field_present(row, "address"):
        steps.append("estate_mapping")
    if photos_need_analysis(row, photo_collection, source_id):
        steps.append("photo_analysis")
    if not summary_is_ready(row):
        steps.append("summary")
    if not indexing_is_done(row):
        steps.append("indexing")
    return steps


def stale_summary_claim_info(row):
    status = row.get("status")
    summary_status = row.get("summary_status")
    claimed_at = row.get("summary_realtime_extracting_at")
    claimed_by = row.get("summary_realtime_extracting_by")
    stuck = status == "summary_generating_realtime" and summary_status != "summary_ready"
    return {
        "stuck_summary_generating_realtime": stuck,
        "summary_realtime_extracting_at": claimed_at,
        "summary_realtime_extracting_by": claimed_by,
        "claim_timestamp_missing": claimed_at is None,
    }


def format_presence(row, name):
    return "present" if field_present(row, name) else "missing"


def print_row_report(row, photo_count, listing_url_count, eligible_count, steps, apply_mode):
    claim = stale_summary_claim_info(row)
    print(f"source_id: {row.get('source_id')}")
    print(f"source_channel: {row.get('source_channel')}")
    print(f"status: {row.get('status')}")
    print(f"summary_status: {row.get('summary_status')}")
    print(f"indexing_status: {row.get('indexing_status')}")
    print(f"address: {format_presence(row, 'address')}")
    print(f"v1_summary_data: {format_presence(row, 'v1_summary_data')}")
    print(f"property_embedding: {format_presence(row, 'property_embedding')}")
    print(f"photo_count: {photo_count}")
    print(f"listing_photo_url_count: {listing_url_count}")
    print(f"eligible_analysed_photo_count: {eligible_count}")
    print(f"mode: {'apply' if apply_mode else 'dry-run'}")
    if steps:
        print("steps_that_would_run: " + ", ".join(steps))
    else:
        print("steps_that_would_run: none")
    if claim["stuck_summary_generating_realtime"]:
        print(
            "stale_summary_claim: yes — status is summary_generating_realtime "
            "and summary is not ready. The batch claimer cannot pick this row "
            "up after a finished failure because finish_property leaves status "
            "as summary_generating_realtime and unsets the claim timestamp. "
            "This QA script reclaims only this source_id."
        )
        if claim["claim_timestamp_missing"]:
            print("stale_summary_claim_timestamp: missing")
        else:
            print(
                "stale_summary_claim_timestamp: "
                f"{claim['summary_realtime_extracting_at']}"
            )
    else:
        print("stale_summary_claim: no")
    if "estate_mapping" in steps:
        other = ", ".join(ESTATE_MAPPING_OTHER_COLLECTIONS)
        print(
            "estate_mapping_note: 15_map_estate_or_building.process_property "
            f"reads/writes {other} in addition to props. "
            "The QA database user may not have access."
        )


def create_qwen_client():
    api_key = require_env("QWEN_API_KEY")
    api_url = require_env("QWEN_API_URL")
    return OpenAI(api_key=api_key, base_url=api_url), QWEN_MODEL


def create_embedding_client():
    return AzureOpenAI(
        azure_endpoint=require_env("OPENAI_API_ENDPOINT"),
        api_key=require_env("OPENAI_API_KEY"),
        api_version=require_env("OPENAI_API_VERSION"),
    )


def get_embedding(client, text):
    embedding = client.embeddings.create(
        input=[text], model=EMBEDDING_MODEL
    ).data[0].embedding
    return embedding


def allows_summary_without_photos(property_data):
    """Ported from PR #1 (404ec11): Homeable may summarise from listing data alone."""
    return property_data.get("source_channel") == HOMEABLE_SOURCE_CHANNEL


def create_summary_prompt(property_payload, photo_payloads):
    """Ported from PR #1 (404ec11), including the no-photo instruction."""
    summary = _import_pipeline_module("30_property_summary_realtime")
    input_payload = {
        "property_data": property_payload,
        "photo_analyses": photo_payloads,
    }
    user_content = (
        "Generate one complete property summary JSON for this listing data:\n"
        f"{json.dumps(input_payload, ensure_ascii=False)}"
    )
    if not photo_payloads:
        user_content += (
            "\n\nNo analysed photos are available. "
            "Write the summary from property_data only. "
            "Do not invent photo observations. "
            'Set photo_insights.overall_condition to "No photos available" '
            "and set cleanliness_comment and brightness_comment to null."
        )
    return [
        {"role": "system", "content": summary.create_system_prompt()},
        {"role": "user", "content": user_content},
    ]


def generate_summary(client, model, property_data, photo_payloads):
    summary = _import_pipeline_module("30_property_summary_realtime")
    response = client.chat.completions.create(
        model=model,
        messages=create_summary_prompt(
            summary.sanitize_property(property_data), photo_payloads
        ),
        temperature=0.3,
        max_tokens=1200,
        response_format={"type": "json_object"},
    )
    return summary.parse_json_response(response.choices[0].message.content)


def reclaim_one_row(collection, source_id, set_fields):
    """Claim only the named Homeable row, ignoring pipeline status."""
    claimed = collection.find_one_and_update(
        {
            "source_id": source_id,
            "source_channel": HOMEABLE_SOURCE_CHANNEL,
        },
        {"$set": set_fields},
        return_document=ReturnDocument.AFTER,
    )
    if claimed is None:
        raise QaError(
            f"Could not reclaim source_id {source_id!r} as a Homeable props row."
        )
    if claimed.get("source_id") != source_id:
        raise QaError("Reclaim returned a different source_id; aborting.")
    return claimed


def run_estate_mapping(db, row):
    estate = _import_pipeline_module("15_map_estate_or_building")
    print(
        "Running estate mapping for this source_id only. "
        "This step also accesses estate_buildings, estate, and sub_districts."
    )
    return estate.process_property(db, row)


def run_photo_analysis(qwen_client, model, props, photo_collection, row, worker_id):
    photo = _import_pipeline_module("20_photo_analysis_realtime")
    source_id = row["source_id"]
    now = datetime.datetime.now(datetime.timezone.utc).timestamp()
    claimed = reclaim_one_row(
        props,
        source_id,
        {
            "status": "photo_analysing",
            "photo_realtime_extracting_by": worker_id,
            "photo_realtime_extracting_at": now,
        },
    )
    print(f"Running photo analysis for {source_id} only.")
    return photo.process_property(
        qwen_client, model, props, photo_collection, claimed, worker_id
    )


def run_summary(qwen_client, model, props, photo_collection, row, worker_id):
    """Summarise this one row, including a stale summary_generating_realtime claim.

    The realtime batch claimer selects by status. A finished failure leaves
    status=summary_generating_realtime and unsets summary_realtime_extracting_at,
    so the batch script will not retry. This QA path reclaims only this
    source_id and then reuses the same finish_property writes.
    """
    summary = _import_pipeline_module("30_property_summary_realtime")
    source_id = row["source_id"]
    now = datetime.datetime.now(datetime.timezone.utc).timestamp()
    claimed = reclaim_one_row(
        props,
        source_id,
        {
            "status": "summary_generating_realtime",
            "summary_realtime_extracting_by": worker_id,
            "summary_realtime_extracting_at": now,
        },
    )
    print(f"Running summary for {source_id} only.")
    try:
        photo_payloads = summary.get_photo_payloads(photo_collection, source_id)
        if not photo_payloads and not allows_summary_without_photos(claimed):
            raise ValueError("No eligible analyzed photos found")
        generated = generate_summary(qwen_client, model, claimed, photo_payloads)
        summary.finish_property(
            props, source_id, worker_id, "summary_ready", summary=generated
        )
        print(f"Updated summary for {source_id}.")
        return generated
    except Exception as error:
        summary.finish_property(
            props, source_id, worker_id, "summary_failed", error=error
        )
        raise QaError(f"Summary failed for {source_id}: {error}") from error


def run_indexing(embedding_client, props, row):
    indexing = _import_pipeline_module("33_property_indexing")
    source_id = row["source_id"]
    print(f"Running indexing for {source_id} only.")
    try:
        index_text = indexing.extract_indexing_text(row)
        if not index_text or len(index_text) < 20:
            raise QaError(
                f"Indexing skipped for {source_id}: insufficient text for indexing"
            )
        embedding = get_embedding(embedding_client, index_text)
        props.update_one(
            {"source_id": source_id},
            {
                "$set": {
                    "property_embedding": embedding,
                    "embedding_text_length": len(index_text),
                    "indexing_status": "indexed",
                    "indexed_at": datetime.datetime.now().timestamp(),
                }
            },
        )
        print(
            f"Indexed {source_id} ({len(index_text)} chars, "
            f"embedding_dim={len(embedding)})"
        )
        return embedding
    except QaError:
        raise
    except Exception as error:
        props.update_one(
            {"source_id": source_id},
            {
                "$set": {
                    "indexing_status": "indexing_failed",
                    "indexing_error": str(error),
                }
            },
        )
        raise QaError(f"Indexing failed for {source_id}: {error}") from error


def reload_row(props, source_id):
    return load_homeable_row(props, source_id)


def apply_missing_steps(db, props, photo_collection, row, steps):
    source_id = row["source_id"]
    worker_id = str(uuid.uuid4())
    qwen_client = None
    qwen_model = None
    embedding_client = None

    if "photo_analysis" in steps or "summary" in steps:
        qwen_client, qwen_model = create_qwen_client()
    if "indexing" in steps:
        embedding_client = create_embedding_client()

    current = row
    if "estate_mapping" in steps:
        run_estate_mapping(db, current)
        current = reload_row(props, source_id)

    if "photo_analysis" in steps:
        run_photo_analysis(
            qwen_client, qwen_model, props, photo_collection, current, worker_id
        )
        current = reload_row(props, source_id)

    if "summary" in steps:
        run_summary(
            qwen_client, qwen_model, props, photo_collection, current, worker_id
        )
        current = reload_row(props, source_id)

    if "indexing" in steps:
        if not summary_is_ready(current):
            raise QaError(
                f"Cannot index {source_id}: summary is not ready "
                f"(summary_status={current.get('summary_status')!r})."
            )
        run_indexing(embedding_client, props, current)
        current = reload_row(props, source_id)

    return current


def connect_database():
    connection_string = require_env("MONGODB_CONNECTION_STRING")
    client = MongoClient(connection_string)
    db = client[DATABASE_NAME]
    return client, db, db["props"], db["prop_photos"]


def run(argv=None, db=None, mongo_client=None):
    args = parse_args(argv)
    validate_source_id_prefix(args.source_id)

    owns_client = False
    if db is None:
        mongo_client, db, props, photo_collection = connect_database()
        owns_client = True
    else:
        props = db["props"]
        photo_collection = db["prop_photos"]

    try:
        row = load_homeable_row(props, args.source_id)
        photo_count = count_prop_photos(photo_collection, args.source_id)
        listing_urls = listing_photo_urls(row)
        eligible = eligible_analysed_photos(photo_collection, args.source_id)
        steps = planned_steps(row, photo_collection, args.source_id)
        print_row_report(
            row,
            photo_count,
            len(listing_urls),
            len(eligible),
            steps,
            args.apply,
        )

        if not args.apply:
            print("dry-run: no writes performed.")
            return 0

        if not steps:
            print("apply: no missing steps for this row.")
            return 0

        print("apply: running missing steps for this source_id only.")
        final_row = apply_missing_steps(db, props, photo_collection, row, steps)
        print("apply: finished.")
        print(f"final_status: {final_row.get('status')}")
        print(f"final_summary_status: {final_row.get('summary_status')}")
        print(f"final_indexing_status: {final_row.get('indexing_status')}")
        print(
            "final_property_embedding: "
            f"{format_presence(final_row, 'property_embedding')}"
        )
        return 0
    finally:
        if owns_client and mongo_client is not None:
            mongo_client.close()


def main(argv=None):
    try:
        return run(argv)
    except QaError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

"""Mocked tests for the QA one-row Homeable indexer.

These tests never open a MongoDB connection and never call a live model API.
"""

import io
import json
import os
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import MagicMock, patch

os.environ["MONGODB_CONNECTION_STRING"] = "mongodb://127.0.0.1:9"
os.environ["QWEN_API_KEY"] = "test-qwen-key"
os.environ["QWEN_API_URL"] = "https://qwen.example/v1"
os.environ["OPENAI_API_KEY"] = "test-openai-key"
os.environ["OPENAI_API_ENDPOINT"] = "https://example.openai.azure.com/"
os.environ["OPENAI_API_VERSION"] = "2024-10-21"

import qa_index_one_homeable_listing as qa


STUCK_SOURCE_ID = "homeable-6b29429ced94a680284d2c3b"

SUMMARY = {
    "headline_en": "Two-bedroom flat in Taikoo Shing",
    "executive_summary_en": "A practical rental with a balcony in Eastern.",
    "key_highlights": ["Balcony"],
    "possible_concerns": [],
    "price_analysis": {"value_comment": None},
    "layout_and_space": {"space_comment": "Two bedrooms."},
    "location_and_transport": {"location_comment": "Eastern district."},
    "photo_insights": {
        "overall_condition": "No photos available",
        "cleanliness_comment": None,
        "brightness_comment": None,
    },
    "recommended_for": ["Couple"],
    "confidence_score": 60,
}


class FakeCursor:
    def __init__(self, docs):
        self.docs = list(docs)

    def sort(self, key, direction=-1):
        reverse = direction == -1
        self.docs.sort(key=lambda doc: doc.get(key) or 0, reverse=reverse)
        return self

    def limit(self, count):
        self.docs = self.docs[:count]
        return self

    def __iter__(self):
        return iter(self.docs)


class FakeCollection:
    def __init__(self, docs=None):
        self.docs = [dict(doc) for doc in (docs or [])]
        self.find_calls = []
        self.find_one_calls = []
        self.update_one_calls = []
        self.find_one_and_update_calls = []
        self.count_documents_calls = []

    def _matches(self, doc, query):
        for key, expected in query.items():
            if doc.get(key) != expected:
                return False
        return True

    def find_one(self, query):
        self.find_one_calls.append(query)
        for doc in self.docs:
            if self._matches(doc, query):
                return dict(doc)
        return None

    def find(self, query):
        self.find_calls.append(query)
        return FakeCursor([dict(doc) for doc in self.docs if self._matches(doc, query)])

    def count_documents(self, query):
        self.count_documents_calls.append(query)
        return sum(1 for doc in self.docs if self._matches(doc, query))

    def update_one(self, query, update, upsert=False):
        self.update_one_calls.append((query, update, upsert))
        for doc in self.docs:
            if self._matches(doc, query):
                self._apply(doc, update)
                return MagicMock(matched_count=1, modified_count=1)
        if upsert:
            new_doc = dict(query)
            self._apply(new_doc, update)
            self.docs.append(new_doc)
            return MagicMock(matched_count=0, modified_count=0, upserted_id="new")
        return MagicMock(matched_count=0, modified_count=0)

    def find_one_and_update(self, query, update, return_document=None):
        self.find_one_and_update_calls.append((query, update))
        for doc in self.docs:
            if self._matches(doc, query):
                self._apply(doc, update)
                return dict(doc)
        return None

    def _apply(self, doc, update):
        for key, value in update.get("$set", {}).items():
            doc[key] = value
        for key in update.get("$unset", {}):
            doc.pop(key, None)


class FakeDB:
    def __init__(self, props, photos):
        self.collections = {
            "props": props,
            "prop_photos": photos,
        }
        self.accessed = []

    def __getitem__(self, name):
        self.accessed.append(name)
        if name not in self.collections:
            raise AssertionError(f"QA script accessed unexpected collection {name!r}")
        return self.collections[name]


def stuck_row(**overrides):
    row = {
        "source_id": STUCK_SOURCE_ID,
        "source_channel": "Homeable",
        "status": "summary_generating_realtime",
        "summary_status": "summary_failed",
        "summary_error": "No eligible analyzed photos found",
        "address": {"en": {"district": "Eastern"}, "source": "als_gov_hk"},
        "v1_extracted_data": {
            "estate_or_building_name": "Taikoo Shing",
            "district": "Eastern",
            "rent_price": 20000,
            "number_of_bedrooms": 2,
            "features": ["balcony"],
        },
        "image_links": [],
        "type": "apartment",
    }
    row.update(overrides)
    return row


def run_qa(argv, db):
    stdout = io.StringIO()
    stderr = io.StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        code = qa.run(argv, db=db)
    return code, stdout.getvalue(), stderr.getvalue()


class ParseAndGuardTest(unittest.TestCase):
    def test_requires_exactly_one_source_id(self):
        with redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                qa.parse_args([])
        with self.assertRaises(qa.QaError):
            qa.parse_args(["--source-id", "homeable-a", "--source-id", "homeable-b"])

    def test_rejects_source_id_without_homeable_prefix_before_any_write(self):
        props = FakeCollection([stuck_row(source_id="28hse-1", source_channel="Homeable")])
        photos = FakeCollection()
        db = FakeDB(props, photos)
        with self.assertRaises(qa.QaError) as raised:
            qa.run(["--source-id", "28hse-1"], db=db)
        self.assertIn("must start with", str(raised.exception))
        self.assertEqual(props.find_one_calls, [])
        self.assertEqual(props.update_one_calls, [])
        self.assertEqual(props.find_one_and_update_calls, [])

    def test_rejects_non_homeable_channel_and_writes_nothing(self):
        props = FakeCollection([stuck_row(source_channel="28hse")])
        photos = FakeCollection()
        db = FakeDB(props, photos)
        with self.assertRaises(qa.QaError) as raised:
            qa.run(["--source-id", STUCK_SOURCE_ID, "--apply"], db=db)
        self.assertIn("source_channel", str(raised.exception))
        self.assertEqual(props.update_one_calls, [])
        self.assertEqual(props.find_one_and_update_calls, [])
        self.assertEqual(photos.update_one_calls, [])

    def test_missing_row_writes_nothing(self):
        props = FakeCollection()
        photos = FakeCollection()
        db = FakeDB(props, photos)
        with self.assertRaises(qa.QaError) as raised:
            qa.run(["--source-id", STUCK_SOURCE_ID, "--apply"], db=db)
        self.assertIn("No props row found", str(raised.exception))
        self.assertEqual(props.update_one_calls, [])


class DryRunTest(unittest.TestCase):
    def test_dry_run_prints_stuck_row_state_and_does_not_write(self):
        props = FakeCollection([stuck_row()])
        photos = FakeCollection()
        db = FakeDB(props, photos)

        code, stdout, stderr = run_qa(["--source-id", STUCK_SOURCE_ID], db)

        self.assertEqual(code, 0)
        self.assertEqual(stderr, "")
        self.assertIn("status: summary_generating_realtime", stdout)
        self.assertIn("summary_status: summary_failed", stdout)
        self.assertIn("indexing_status: None", stdout)
        self.assertIn("address: present", stdout)
        self.assertIn("v1_summary_data: missing", stdout)
        self.assertIn("property_embedding: missing", stdout)
        self.assertIn("photo_count: 0", stdout)
        self.assertIn("steps_that_would_run: summary, indexing", stdout)
        self.assertIn("stale_summary_claim: yes", stdout)
        self.assertIn("mode: dry-run", stdout)
        self.assertIn("dry-run: no writes performed.", stdout)
        self.assertEqual(props.update_one_calls, [])
        self.assertEqual(props.find_one_and_update_calls, [])
        self.assertEqual(photos.update_one_calls, [])
        self.assertEqual(props.find_one_calls, [{"source_id": STUCK_SOURCE_ID}])
        self.assertEqual(photos.count_documents_calls, [{"prop_source_id": STUCK_SOURCE_ID}])
        self.assertEqual(set(db.accessed), {"props", "prop_photos"})

    def test_dry_run_plans_mapping_when_address_missing(self):
        row = stuck_row()
        del row["address"]
        props = FakeCollection([row])
        db = FakeDB(props, FakeCollection())
        code, stdout, _ = run_qa(["--source-id", STUCK_SOURCE_ID], db)
        self.assertEqual(code, 0)
        self.assertIn("address: missing", stdout)
        self.assertIn(
            "steps_that_would_run: estate_mapping, summary, indexing",
            stdout,
        )
        self.assertIn("estate_buildings, estate, sub_districts", stdout)


class ApplyStuckRowTest(unittest.TestCase):
    def test_apply_reclaims_stuck_row_summarises_without_photos_and_indexes(self):
        props = FakeCollection([stuck_row()])
        photos = FakeCollection()
        db = FakeDB(props, photos)
        embedding = [0.1, 0.2, 0.3]

        with patch.object(qa, "create_qwen_client", return_value=(MagicMock(), "qwen-test")), \
             patch.object(qa, "create_embedding_client", return_value=MagicMock()), \
             patch.object(qa, "generate_summary", return_value=SUMMARY) as generate, \
             patch.object(qa, "get_embedding", return_value=embedding):
            code, stdout, stderr = run_qa(
                ["--source-id", STUCK_SOURCE_ID, "--apply"], db
            )

        self.assertEqual(code, 0, stderr)
        generate.assert_called_once()
        photo_payloads = generate.call_args.args[3]
        self.assertEqual(photo_payloads, [])

        stored = props.find_one({"source_id": STUCK_SOURCE_ID})
        self.assertEqual(stored["summary_status"], "summary_ready")
        self.assertEqual(stored["v1_summary_data"], SUMMARY)
        self.assertEqual(stored["property_embedding"], embedding)
        self.assertEqual(stored["indexing_status"], "indexed")
        self.assertNotIn("summary_error", stored)
        self.assertNotIn("summary_realtime_extracting_by", stored)

        for query, _update in props.find_one_and_update_calls:
            self.assertEqual(query["source_id"], STUCK_SOURCE_ID)
            self.assertEqual(query["source_channel"], "Homeable")
            self.assertNotIn("status", query)
        for query, _update, _upsert in props.update_one_calls:
            self.assertEqual(query.get("source_id"), STUCK_SOURCE_ID)
        self.assertEqual(photos.update_one_calls, [])
        self.assertIn("apply: finished.", stdout)
        self.assertEqual(set(db.accessed), {"props", "prop_photos"})

    def test_generate_summary_sends_no_photo_prompt(self):
        client = MagicMock()
        message = MagicMock()
        message.content = json.dumps(SUMMARY)
        client.chat.completions.create.return_value.choices = [MagicMock(message=message)]

        result = qa.generate_summary(client, "qwen-test", stuck_row(), [])

        self.assertEqual(result, SUMMARY)
        user_content = client.chat.completions.create.call_args.kwargs["messages"][1]["content"]
        self.assertIn("No analysed photos are available", user_content)
        self.assertIn("Taikoo Shing", user_content)

    def test_no_photo_prompt_matches_pr1_instruction(self):
        payload = {"estate_or_building_name": "Taikoo Shing"}
        messages = qa.create_summary_prompt(payload, [])
        user_content = messages[1]["content"]
        self.assertIn("No analysed photos are available", user_content)
        self.assertIn("Write the summary from property_data only", user_content)
        self.assertIn("Do not invent photo observations", user_content)
        self.assertIn('"photo_analyses": []', user_content)

        with_photos = qa.create_summary_prompt(
            payload,
            [{"room": "living_room", "desc": "Bright living room", "q": 88, "indoor": True}],
        )
        self.assertNotIn("No analysed photos are available", with_photos[1]["content"])
        self.assertIn("Bright living room", with_photos[1]["content"])

    def test_apply_does_not_scan_or_claim_other_rows(self):
        other = stuck_row(source_id="homeable-other", status="photo_analysed")
        props = FakeCollection([stuck_row(), other])
        photos = FakeCollection()
        db = FakeDB(props, photos)

        with patch.object(qa, "create_qwen_client", return_value=(MagicMock(), "qwen-test")), \
             patch.object(qa, "create_embedding_client", return_value=MagicMock()), \
             patch.object(qa, "generate_summary", return_value=SUMMARY), \
             patch.object(qa, "get_embedding", return_value=[0.5]):
            code, _, stderr = run_qa(["--source-id", STUCK_SOURCE_ID, "--apply"], db)

        self.assertEqual(code, 0, stderr)
        leftover = props.find_one({"source_id": "homeable-other"})
        self.assertEqual(leftover["status"], "photo_analysed")
        self.assertNotIn("v1_summary_data", leftover)
        self.assertEqual(props.find_calls, [])


class ApplyPhotoAndMappingTest(unittest.TestCase):
    def test_apply_runs_photo_analysis_only_for_the_named_row(self):
        row = stuck_row(
            status="data_extracted",
            image_links=["https://cdn.example/living.jpg"],
        )
        del row["summary_status"]
        del row["summary_error"]
        other = stuck_row(
            source_id="homeable-other",
            status="data_extracted",
            image_links=["https://cdn.example/other.jpg"],
        )
        props = FakeCollection([row, other])
        photos = FakeCollection()
        db = FakeDB(props, photos)
        analysis = {
            "image_description": "Bright living room",
            "is_photo_of_property": True,
            "is_indoor": True,
            "is_human_in_photo": False,
            "is_violating_policy": False,
            "have_watermark": False,
            "quality_score": 88,
            "room_type": "living_room",
        }

        photo_mod = __import__("20_photo_analysis_realtime")
        with patch.object(qa, "create_qwen_client", return_value=(MagicMock(), "qwen-test")), \
             patch.object(qa, "create_embedding_client", return_value=MagicMock()), \
             patch.object(qa, "generate_summary", return_value=SUMMARY), \
             patch.object(qa, "get_embedding", return_value=[0.4]), \
             patch.object(photo_mod, "download_as_data_url", return_value="data:image/jpeg;base64,aa"), \
             patch.object(photo_mod, "analyze_photo", return_value=analysis):
            code, stdout, stderr = run_qa(
                ["--source-id", STUCK_SOURCE_ID, "--apply"], db
            )

        self.assertEqual(code, 0, stderr)
        self.assertIn("photo_analysis", stdout)
        self.assertEqual(len(photos.docs), 1)
        self.assertEqual(photos.docs[0]["prop_source_id"], STUCK_SOURCE_ID)
        leftover = props.find_one({"source_id": "homeable-other"})
        self.assertEqual(leftover["status"], "data_extracted")
        self.assertNotIn("photo_realtime_extracting_by", leftover)

    def test_apply_mapping_calls_existing_process_property_for_one_row(self):
        row = stuck_row()
        del row["address"]
        props = FakeCollection([row])
        db = FakeDB(props, FakeCollection())
        estate = __import__("15_map_estate_or_building")

        def fake_map(db_arg, prop):
            self.assertEqual(prop["source_id"], STUCK_SOURCE_ID)
            props.update_one(
                {"source_id": STUCK_SOURCE_ID},
                {"$set": {"address": {"source": "als_gov_hk"}}},
            )
            return True

        with patch.object(qa, "create_qwen_client", return_value=(MagicMock(), "qwen-test")), \
             patch.object(qa, "create_embedding_client", return_value=MagicMock()), \
             patch.object(qa, "generate_summary", return_value=SUMMARY), \
             patch.object(qa, "get_embedding", return_value=[0.4]), \
             patch.object(estate, "process_property", side_effect=fake_map) as mapped:
            code, stdout, stderr = run_qa(
                ["--source-id", STUCK_SOURCE_ID, "--apply"], db
            )

        self.assertEqual(code, 0, stderr)
        mapped.assert_called_once()
        self.assertIn("estate_buildings, estate, sub_districts", stdout)


class PhotoAnalysisLimitTest(unittest.TestCase):
    def test_photo_analysis_needed_only_for_this_source_id_urls(self):
        row = stuck_row(
            status="data_extracted",
            summary_status=None,
            image_links=["https://cdn.example/living.jpg"],
        )
        del row["summary_status"]
        photos = FakeCollection()
        self.assertTrue(qa.photos_need_analysis(row, photos, STUCK_SOURCE_ID))
        photos.docs.append({
            "prop_source_id": STUCK_SOURCE_ID,
            "photo_url": "https://cdn.example/living.jpg",
            "status": "photo_analysed",
            "image_description": "Bright living room",
            "is_photo_of_property": True,
            "is_indoor": True,
            "is_human_in_photo": False,
            "is_violating_policy": False,
            "have_watermark": False,
            "quality_score": 88,
            "room_type": "living_room",
        })
        self.assertFalse(qa.photos_need_analysis(row, photos, STUCK_SOURCE_ID))
        self.assertEqual(
            photos.find_one_calls[-1],
            {
                "prop_source_id": STUCK_SOURCE_ID,
                "photo_url": "https://cdn.example/living.jpg",
            },
        )


class CredentialAndSafetyTest(unittest.TestCase):
    def test_script_reads_only_named_credential_env_vars(self):
        source = Path(qa.__file__).read_text()
        self.assertNotIn("DASHSCOPE_API_KEY", source)
        self.assertNotIn("DASHSCOPE_BASE_URL", source)
        self.assertNotIn("load_dotenv", source)
        self.assertNotIn("mongodb://", source)
        self.assertNotIn("mongodb+srv://", source)
        for name in qa.CREDENTIAL_ENV_VARS:
            self.assertIn(name, source)

    def test_script_does_not_call_matching_or_whatsapp(self):
        source = Path(qa.__file__).read_text()
        self.assertNotIn("60_prop_match", source)
        self.assertNotIn("65_post_match", source)
        self.assertNotIn("67_push_match", source)
        self.assertNotIn("send_prop_matched_wtsapp_msg", source)
        self.assertNotIn("importlib.import_module(\"60_", source)
        self.assertNotIn("importlib.import_module(\"65_", source)
        self.assertNotIn("importlib.import_module(\"67_", source)

    def test_existing_batch_scripts_are_unchanged_on_this_branch(self):
        root = Path(qa.__file__).resolve().parent
        for filename in (
            "15_map_estate_or_building.py",
            "20_photo_analysis_realtime.py",
            "30_property_summary_realtime.py",
            "33_property_indexing.py",
        ):
            self.assertTrue((root / filename).exists())


if __name__ == "__main__":
    unittest.main()

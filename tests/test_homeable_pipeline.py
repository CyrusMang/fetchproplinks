"""Mocked checks for the Homeable props pipeline.

These tests never open a MongoDB connection. Collection objects are mocks,
and the indexing entry point is called with MongoClient patched.
"""

import importlib
import inspect
import json
import os
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

# Set before importing pipeline modules. load_dotenv() does not override
# variables that are already present, so this stays off the live database
# and off a real Azure OpenAI credential.
os.environ.pop("MONGODB_DATABASE", None)
os.environ["MONGODB_CONNECTION_STRING"] = "mongodb://127.0.0.1:9"
os.environ["OPENAI_API_KEY"] = "test-key"
os.environ["OPENAI_API_ENDPOINT"] = "https://example.openai.azure.com/"
os.environ["OPENAI_API_VERSION"] = "2024-10-21"

summary = importlib.import_module("30_property_summary_realtime")
photo = importlib.import_module("20_photo_analysis_realtime")
estate = importlib.import_module("15_map_estate_or_building")
indexing = importlib.import_module("33_property_indexing")
extract = importlib.import_module("10_extract_data_realtime")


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

PHOTO_ANALYSIS = {
    "image_description": "Bright living room",
    "is_photo_of_property": True,
    "is_indoor": True,
    "is_human_in_photo": False,
    "is_violating_policy": False,
    "have_watermark": False,
    "quality_score": 88,
    "room_type": "living_room",
}


def matches_query(document, query):
    """Enough of MongoDB query matching to check the pipeline filters."""
    for key, condition in query.items():
        if key == "$or":
            if not any(matches_query(document, clause) for clause in condition):
                return False
            continue
        if key == "$and":
            if not all(matches_query(document, clause) for clause in condition):
                return False
            continue
        if not _field_matches(document, key, condition):
            return False
    return True


def _field_matches(document, key, condition):
    present = key in document
    value = document.get(key)
    if not isinstance(condition, dict) or not any(str(op).startswith("$") for op in condition):
        return present and value == condition
    for operator, expected in condition.items():
        if operator == "$exists":
            if bool(present) != bool(expected):
                return False
        elif operator == "$ne":
            if present and value == expected:
                return False
        elif operator == "$lt":
            if not present or value is None or not value < expected:
                return False
        elif operator == "$in":
            if not present or value not in expected:
                return False
        else:
            raise AssertionError(f"unsupported operator {operator}")
    return True


def claim_query(claim_fn):
    collection = MagicMock()
    collection.find_one_and_update.return_value = None
    claim_fn(collection, "worker-1")
    return collection.find_one_and_update.call_args.args[0]


def photo_collection_with(photos):
    collection = MagicMock()
    collection.find.return_value.sort.return_value.limit.return_value = photos
    return collection


def llm_client_returning(payload):
    client = MagicMock()
    message = MagicMock()
    message.content = json.dumps(payload)
    client.chat.completions.create.return_value.choices = [MagicMock(message=message)]
    return client


def listing(**overrides):
    data = {
        "source_id": "homeable-pub-1",
        "source_channel": "Homeable",
        "source_url": "https://homeable.example/listings/pub-1",
        "type": "apartment",
        "status": "photo_analysed",
        "v1_extracted_data": {
            "estate_or_building_name": "Taikoo Shing",
            "district": "Eastern",
            "rent_price": 20000,
            "number_of_bedrooms": 2,
            "features": ["balcony"],
        },
        "image_links": [],
    }
    data.update(overrides)
    return data


class SummaryWithoutPhotosTest(unittest.TestCase):
    def test_homeable_without_eligible_photos_is_summarised_from_listing_data(self):
        props = MagicMock()
        photos = photo_collection_with([])
        client = llm_client_returning(SUMMARY)

        ok = summary.handle_claimed_property(
            client, "test-model", props, photos, listing(), "worker-1"
        )

        self.assertTrue(ok)
        client.chat.completions.create.assert_called_once()
        messages = client.chat.completions.create.call_args.kwargs["messages"]
        self.assertEqual(messages[0]["content"], summary.create_system_prompt())
        user_content = messages[1]["content"]
        self.assertIn("Taikoo Shing", user_content)
        self.assertIn('"photo_analyses": []', user_content)
        self.assertIn("No analysed photos are available", user_content)
        self.assertIn("Write the summary from property_data only", user_content)

        filt, update = props.update_one.call_args.args
        self.assertEqual(filt, {
            "source_id": "homeable-pub-1",
            "summary_realtime_extracting_by": "worker-1",
        })
        self.assertEqual(update["$set"]["summary_status"], "summary_ready")
        self.assertEqual(update["$set"]["v1_summary_data"], SUMMARY)
        self.assertIn("summary_generated_at", update["$set"])
        self.assertNotIn("summary_error", update["$set"])
        self.assertEqual(update["$unset"]["summary_error"], "")
        photos.find.assert_called_once_with({
            "prop_source_id": "homeable-pub-1",
            "status": "photo_analysed",
            "is_photo_of_property": True,
            "is_violating_policy": False,
            "is_human_in_photo": False,
        })

    def test_homeable_with_eligible_photos_still_sends_those_photos(self):
        analysed = [{
            "room_type": "living_room",
            "image_description": "Bright living room",
            "quality_score": 88,
            "is_indoor": True,
        }]
        props = MagicMock()
        client = llm_client_returning(SUMMARY)

        ok = summary.handle_claimed_property(
            client, "test-model", props, photo_collection_with(analysed), listing(), "worker-1"
        )

        self.assertTrue(ok)
        user_content = client.chat.completions.create.call_args.kwargs["messages"][1]["content"]
        self.assertIn("Bright living room", user_content)
        self.assertNotIn("No analysed photos are available", user_content)
        self.assertEqual(
            props.update_one.call_args.args[1]["$set"]["summary_status"],
            "summary_ready",
        )

    def test_prompt_with_photos_keeps_the_previous_user_message(self):
        prop = listing(source_channel="28hse", source_id="28hse-9")
        payload = summary.sanitize_property(prop)
        photo_payloads = [{
            "room": "living_room",
            "desc": "Bright living room",
            "q": 88,
            "indoor": True,
        }]
        messages = summary.create_summary_prompt(payload, photo_payloads)
        expected = (
            "Generate one complete property summary JSON for this listing data:\n"
            + json.dumps(
                {"property_data": payload, "photo_analyses": photo_payloads},
                ensure_ascii=False,
            )
        )
        self.assertEqual(messages[1]["content"], expected)

    def test_scraped_listings_still_fail_without_eligible_photos(self):
        channels = ["28hse", "house730", "midland", "homeable", "HOMEABLE", None, ""]
        for channel in channels:
            with self.subTest(channel=channel):
                props = MagicMock()
                client = llm_client_returning(SUMMARY)
                prop = listing(source_channel=channel, source_id=f"{channel}-1")

                ok = summary.handle_claimed_property(
                    client, "test-model", props, photo_collection_with([]), prop, "worker-1"
                )

                self.assertFalse(ok)
                client.chat.completions.create.assert_not_called()
                update = props.update_one.call_args.args[1]
                self.assertEqual(update["$set"]["summary_status"], "summary_failed")
                self.assertEqual(
                    update["$set"]["summary_error"],
                    "No eligible analyzed photos found",
                )
                self.assertNotIn("v1_summary_data", update["$set"])

    def test_summary_claim_selects_photo_analysed_homeable(self):
        query = claim_query(summary.claim_property)
        doc = listing()
        self.assertNotIn("source_channel", json.dumps(query))
        self.assertTrue(matches_query(doc, query))
        self.assertTrue(matches_query({**doc, "source_channel": "28hse"}, query))
        self.assertFalse(matches_query({**doc, "status": "data_extracted"}, query))
        self.assertFalse(matches_query({**doc, "status": "photo_analysis_failed"}, query))
        self.assertFalse(matches_query({**doc, "summary_batch_code": "batch-1"}, query))
        missing_facts = dict(doc)
        del missing_facts["v1_extracted_data"]
        self.assertFalse(matches_query(missing_facts, query))

    def test_finished_failure_is_not_reclaimed(self):
        """finish_property records summary_status and clears the claim timestamp.

        The claim looks at status, which stays summary_generating_realtime, so a
        completed failure is not selected on the next run.
        """
        props = MagicMock()
        client = llm_client_returning(SUMMARY)
        summary.handle_claimed_property(
            client,
            "test-model",
            props,
            photo_collection_with([]),
            listing(source_channel="28hse", source_id="28hse-1"),
            "worker-1",
        )
        update = props.update_one.call_args.args[1]
        self.assertNotIn("status", update["$set"])
        self.assertIn("summary_realtime_extracting_at", update["$unset"])

        query = claim_query(summary.claim_property)
        finished_failure = {
            "status": "summary_generating_realtime",
            "summary_status": "summary_failed",
            "summary_error": "No eligible analyzed photos found",
            "v1_extracted_data": {"district": "Eastern"},
            "source_channel": "28hse",
        }
        self.assertFalse(matches_query(finished_failure, query))
        self.assertTrue(matches_query(
            {**finished_failure, "status": "summary_failed"},
            query,
        ))
        self.assertTrue(matches_query(
            {**finished_failure, "summary_realtime_extracting_at": 0},
            query,
        ))


class PhotoAnalysisPickupTest(unittest.TestCase):
    def test_claim_selects_homeable_entering_at_data_extracted(self):
        query = claim_query(photo.claim_property)
        doc = listing(status="data_extracted")
        self.assertTrue(matches_query(doc, query))
        self.assertNotIn("source_channel", json.dumps(query))
        self.assertNotIn("post_type", json.dumps(query))
        self.assertTrue(matches_query({**doc, "post_type": "sale"}, query))
        self.assertFalse(matches_query({**doc, "type": "house"}, query))
        self.assertFalse(matches_query({**doc, "status": "pending_extraction"}, query))
        self.assertFalse(matches_query({**doc, "status": "photo_analysis_failed"}, query))

    def test_no_photo_urls_still_sets_photo_analysed(self):
        props = MagicMock()
        photos = MagicMock()
        prop = listing(status="data_extracted", image_links=[])
        del prop["image_links"]

        analysed, failed = photo.process_property(
            None, "test-model", props, photos, prop, "worker-1"
        )

        self.assertEqual((analysed, failed), (0, 0))
        self.assertEqual(props.update_one.call_args.args[1]["$set"]["status"], "photo_analysed")
        photos.update_one.assert_not_called()

    def test_successful_photo_still_sets_photo_analysed(self):
        props = MagicMock()
        photos = MagicMock()
        photos.find_one.return_value = None
        prop = listing(
            status="data_extracted",
            image_links=["https://cdn.example/living.jpg"],
        )
        with patch.object(photo, "download_as_data_url", return_value="data:image/jpeg;base64,aa"), \
             patch.object(photo, "analyze_photo", return_value=dict(PHOTO_ANALYSIS)):
            analysed, failed = photo.process_property(
                MagicMock(), "test-model", props, photos, prop, "worker-1"
            )

        self.assertEqual((analysed, failed), (1, 0))
        self.assertEqual(props.update_one.call_args.args[1]["$set"]["status"], "photo_analysed")

    def test_every_photo_failing_sets_photo_analysis_failed(self):
        props = MagicMock()
        photos = MagicMock()
        photos.find_one.return_value = None
        prop = listing(
            status="data_extracted",
            image_links=["https://cdn.example/a.jpg", "https://cdn.example/b.jpg"],
        )
        with patch.object(photo, "download_as_data_url", side_effect=ValueError("download failed")):
            analysed, failed = photo.process_property(
                None, "test-model", props, photos, prop, "worker-1"
            )

        self.assertEqual((analysed, failed), (0, 2))
        self.assertEqual(
            props.update_one.call_args.args[1]["$set"]["status"],
            "photo_analysis_failed",
        )


class EstateMappingPickupTest(unittest.TestCase):
    def test_batch_selects_homeable_when_address_is_absent(self):
        props = MagicMock()
        props.find.return_value.sort.return_value.limit.return_value = []
        db = MagicMock()
        db.__getitem__.return_value = props

        processed, success = estate.process_batch(db, 10)

        self.assertEqual((processed, success), (0, 0))
        query = props.find.call_args.args[0]
        doc = listing(status="data_extracted")
        self.assertTrue(matches_query(doc, query))
        self.assertTrue(matches_query({**doc, "status": "photo_analysed"}, query))
        self.assertFalse(matches_query({**doc, "address": {"source": "als_gov_hk"}}, query))
        self.assertFalse(matches_query({**doc, "estate_building_map_error": "not_found"}, query))
        self.assertFalse(matches_query({**doc, "status": "archived"}, query))
        missing_facts = dict(doc)
        del missing_facts["v1_extracted_data"]
        self.assertFalse(matches_query(missing_facts, query))
        self.assertIn("client['prop_main']", inspect.getsource(estate.main))


class IndexingPickupTest(unittest.TestCase):
    def test_query_selects_summary_ready_homeable_without_embedding(self):
        doc = {
            "source_channel": "Homeable",
            "source_id": "homeable-pub-1",
            "status": "summary_generating_realtime",
            "summary_status": "summary_ready",
            "v1_summary_data": SUMMARY,
        }
        query = indexing.PROPERTIES_TO_INDEX_QUERY
        self.assertTrue(matches_query(doc, query))
        self.assertTrue(matches_query({**doc, "source_channel": "28hse"}, query))
        self.assertFalse(matches_query({**doc, "property_embedding": [0.1]}, query))
        self.assertFalse(matches_query({**doc, "summary_status": "summary_failed"}, query))
        missing_summary = dict(doc)
        del missing_summary["v1_summary_data"]
        self.assertFalse(matches_query(missing_summary, query))

    def test_main_reads_prop_main_with_that_query(self):
        with patch.object(indexing, "acquire_lock", return_value=object()), \
             patch.object(indexing, "MongoClient") as mongo:
            props = MagicMock()
            props.find.return_value.sort.return_value.limit.return_value = []
            db = MagicMock()
            db.__getitem__.return_value = props
            mongo.return_value.__getitem__.return_value = db
            indexing.main()

        mongo.assert_called_once_with("mongodb://127.0.0.1:9")
        self.assertEqual(mongo.return_value.__getitem__.call_args.args[0], "prop_main")
        self.assertEqual(db.__getitem__.call_args.args[0], "props")
        props.find.assert_called_once_with(indexing.PROPERTIES_TO_INDEX_QUERY)

    def test_listing_summary_meets_the_indexing_text_minimum(self):
        text = indexing.extract_indexing_text({
            "v1_summary_data": SUMMARY,
            "v1_extracted_data": listing()["v1_extracted_data"],
        })
        self.assertGreaterEqual(len(text.strip()), 20)

        short = indexing.extract_indexing_text({
            "v1_summary_data": {"headline_en": "Hi"},
            "v1_extracted_data": {},
        })
        self.assertLess(len(short.strip()), 20)


class ExtractionDoesNotClaimApprovedRowsTest(unittest.TestCase):
    def test_data_extracted_homeable_is_not_an_extraction_candidate(self):
        query = claim_query(extract.claim_property)
        doc = listing(status="data_extracted")
        self.assertFalse(matches_query(doc, query))
        pending_rent = {
            "type": "apartment",
            "post_type": "rent",
            "status": "pending_extraction",
            "source_channel": "28hse",
        }
        self.assertTrue(matches_query(pending_rent, query))


class DatabaseConfigurationTest(unittest.TestCase):
    def test_realtime_scripts_default_to_prop_main_and_others_hardcode_it(self):
        self.assertEqual(summary.MONGODB_DATABASE, "prop_main")
        self.assertEqual(photo.MONGODB_DATABASE, "prop_main")
        self.assertEqual(extract.MONGODB_DATABASE, "prop_main")
        self.assertIn('mongo_client[MONGODB_DATABASE]["props"]', inspect.getsource(summary.main))
        self.assertIn('mongo_client[MONGODB_DATABASE]["props"]', inspect.getsource(photo.main))
        self.assertIn("client['prop_main']", inspect.getsource(estate.main))
        self.assertIn('client["prop_main"]', inspect.getsource(indexing.main))
        root = Path(summary.__file__).resolve().parent
        for filename in (
            "10_extract_data_realtime.py",
            "15_map_estate_or_building.py",
            "20_photo_analysis_realtime.py",
            "30_property_summary_realtime.py",
            "33_property_indexing.py",
        ):
            source = (root / filename).read_text()
            self.assertIn('os.getenv("MONGODB_CONNECTION_STRING")', source)
            self.assertNotIn("mongodb://", source)
            self.assertNotIn("mongodb+srv://", source)


if __name__ == "__main__":
    unittest.main()

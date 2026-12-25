import unittest

from pipeline import InboundRecord, PipelineError, process_batch, transform_record, validate_record


class PipelineTests(unittest.TestCase):
    def test_normalizes_and_preserves_arbitrary_json(self):
        source = {
            "id": 42,
            "type": "Retail Orders",
            "occurred_at": "2025-03-01T10:00:00+02:00",
            "customer": {"tier": "gold"},
        }
        normalized, record_id = validate_record(source)
        document = transform_record(normalized, "2025-03-01T08:01:00Z")

        self.assertEqual(record_id, "42")
        self.assertEqual(document["dataset"], "retail_orders")
        self.assertEqual(document["event_timestamp"], "2025-03-01T08:00:00Z")
        self.assertEqual(document["payload"], source)
        self.assertTrue(document["_id"].startswith("pbel-"))

    def test_generates_stable_id_when_source_has_no_identifier(self):
        record = {"value": 7, "timestamp": "2025-03-01T10:00:00Z"}
        first, _ = validate_record(record)
        second, _ = validate_record(record)

        self.assertEqual(transform_record(first)["_id"], transform_record(second)["_id"])

    def test_normalizes_unix_millisecond_timestamp(self):
        normalized, _ = validate_record({"timestamp": 1740787200000, "value": "x"})

        self.assertEqual(normalized["timestamp"], "2025-03-01T00:00:00Z")

    def test_delivery_failure_is_visible_and_prevents_offset_commit(self):
        committed = []

        def fail_delivery(_document):
            raise PipelineError("Cloudant request failed (HTTP 503).")

        result = process_batch(
            [InboundRecord(value={"id": "retry-me", "payload": 1})],
            fail_delivery,
            lambda: committed.append(True),
        )

        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["records"][0]["result"], "Delivery failed")
        self.assertEqual(result["failures"][0]["message"], "Cloudant request failed (HTTP 503).")
        self.assertEqual(committed, [])

    def test_rejects_bad_record_and_does_not_commit_offsets(self):
        delivered = []
        committed = []
        result = process_batch(
            [
                InboundRecord(value={"id": "ok", "amount": 3}),
                InboundRecord(value={"id": "bad", "timestamp": "not-a-date"}),
            ],
            lambda document: delivered.append(document) is None and False,
            lambda: committed.append(True),
        )

        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["delivered"], 1)
        self.assertEqual(result["rejected"], 1)
        self.assertEqual(len(delivered), 1)
        self.assertEqual(committed, [])
        self.assertEqual(result["records"][1]["result"], "Rejected")
        self.assertEqual(result["output_documents"], delivered)

    def test_empty_batch_is_idle_and_does_not_commit(self):
        committed = []
        result = process_batch([], lambda _document: False, lambda: committed.append(True))

        self.assertEqual(result["status"], "idle")
        self.assertIsNone(result["quality_percent"])
        self.assertEqual(committed, [])


if __name__ == "__main__":
    unittest.main()

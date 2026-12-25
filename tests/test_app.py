import unittest

from app import Dashboard
from connectors import load_settings


class DashboardTests(unittest.TestCase):
    def test_local_run_processes_selected_records_without_cloud_connection(self):
        dashboard = Dashboard(load_settings({}))
        status, result = dashboard.run([
            {
                "id": "order-17",
                "type": "Retail Orders",
                "occurred_at": "2025-03-01T10:00:00+02:00",
                "order": {"total": 42.5},
            }
        ])

        self.assertEqual(status, 200)
        self.assertEqual(result["mode"], "local")
        self.assertEqual(result["status"], "Complete")
        self.assertEqual(result["delivered"], 1)
        self.assertEqual(result["security"]["cloudant"], "Not connected")
        output = dashboard.output()["documents"]
        self.assertEqual(output[0]["payload"]["order"]["total"], 42.5)
        self.assertEqual(output[0]["dataset"], "retail_orders")

    def test_local_run_shows_invalid_record_as_rejected(self):
        dashboard = Dashboard(load_settings({}))
        status, result = dashboard.run([{"id": "bad", "timestamp": "not-a-date"}])

        self.assertEqual(status, 422)
        self.assertEqual(result["status"], "Failed")
        self.assertEqual(result["rejected"], 1)
        self.assertEqual(result["records"][0]["result"], "Rejected")
        self.assertEqual(dashboard.output()["documents"], [])
        self.assertEqual(result["activities"][0]["kind"], "error")

    def test_local_run_requires_operator_input_instead_of_sample_success(self):
        dashboard = Dashboard(load_settings({}))
        status, response = dashboard.run(None)

        self.assertEqual(status, 400)
        self.assertIn("no sample data", response["error"])
        self.assertEqual(dashboard.snapshot()["status"], "Not run")


if __name__ == "__main__":
    unittest.main()

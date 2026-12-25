import unittest

from connectors import load_settings


class SettingsTests(unittest.TestCase):
    def test_empty_environment_selects_local_input_mode(self):
        settings = load_settings({})

        self.assertEqual(settings.mode, "local")
        self.assertIsNone(settings.configuration_error)

    def test_partial_cloud_configuration_is_an_error_not_local_fallback(self):
        settings = load_settings({"ES_API_KEY": "placeholder"})

        self.assertEqual(settings.mode, "misconfigured")
        self.assertIn("ES_KAFKA_BROKERS", settings.configuration_error)

    def test_cloudant_must_use_https_without_embedded_credentials(self):
        settings = load_settings({
            "ES_KAFKA_BROKERS": "broker.example:9093",
            "ES_TOPIC": "events",
            "ES_API_KEY": "placeholder",
            "CLOUDANT_URL": "http://cloudant.example",
            "CLOUDANT_DATABASE": "events",
            "CLOUDANT_API_KEY": "placeholder",
        })

        self.assertEqual(settings.mode, "misconfigured")
        self.assertIn("HTTPS", settings.configuration_error)


if __name__ == "__main__":
    unittest.main()

import datetime as dt
import unittest
from unittest.mock import patch

import pandas as pd

from modern_pipeline.scripts import build_bloomberg_lng_monthly as builder


class BloombergOriginsTests(unittest.TestCase):
    def setUp(self):
        self.origins = pd.DataFrame([
            (dt.date(2025, 1, 31), "United States", "America", 6.0),
            (dt.date(2025, 1, 31), "Norway", "Other", 2.0),
            (dt.date(2025, 1, 31), "Qatar", "Middle East", 1.0),
        ], columns=["month", "origin", "region", "valueMcm"])
        self.regions = builder.region_wide_from_origins(self.origins)

    def test_country_detail_preserves_regions(self):
        doc, = builder.region_mongo_documents(self.regions, self.origins)
        self.assertEqual(doc["byOrigin"], {"United States": 6, "Norway": 2, "Qatar": 1})
        self.assertEqual(doc["values"]["Other"], 2)
        self.assertEqual(doc["totalMcm"], 9)

    def test_legacy_has_no_split(self):
        self.regions["source"] = "legacy_plot"
        doc, = builder.region_mongo_documents(self.regions, self.origins)
        self.assertIsNone(doc["byOrigin"])

    def test_reject_invalid_breakdowns(self):
        for rows in [pd.concat([self.origins, self.origins]), self.origins.iloc[:0],
                     self.origins.assign(valueMcm=0), self.origins.assign(valueMcm=float("nan")),
                     self.origins.assign(valueMcm=[2, 6, 1])]:
            with self.assertRaises(ValueError):
                builder.region_mongo_documents(self.regions, rows)

    @patch.object(builder, "get_database")
    def test_partial_update_preserves_other_months(self, get_database):
        docs = builder.region_mongo_documents(self.regions, self.origins)
        collection = get_database.return_value["test"]
        builder.upsert_region_months("test", docs)
        collection.bulk_write.assert_called_once()
        collection.delete_many.assert_not_called()

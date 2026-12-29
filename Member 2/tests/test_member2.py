import unittest

from member2 import pipeline as p


class Member2Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        p.build_silver()
        p.build_history()

    def test_silver_keys_unique(self):
        for source, key in p.KEYS.items():
            self.assertTrue(p.read(f"silver_{source}")[key].is_unique, source)

    def test_bad_rows_quarantined(self):
        self.assertEqual(len(p.read("quarantine")), 4)

    def test_billing_correction_counted_once(self):
        bills = p.read("silver_billing")
        self.assertEqual((bills["bill_status"] == "CORRECTED").sum(), 100)

    def test_one_current_row(self):
        dim = p.read("dim_patient_scd2")
        self.assertTrue((dim[dim["current_flag"]].groupby("patient_id").size() == 1).all())

    def test_late_event_cannot_overwrite(self):
        dim = p.read("dim_patient_scd2")
        now = dim[(dim["patient_id"] == "P00001") & dim["current_flag"]]
        self.assertEqual(now["city"].iloc[0], "Trichy")

    def test_point_in_time(self):
        self.assertEqual(p.as_of("P00001", "2026-06-04")["city"].iloc[0], "Coimbatore")


if __name__ == "__main__":
    unittest.main()

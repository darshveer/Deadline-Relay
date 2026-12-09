"""Unit tests for real 5G trace parsers (UCC, NUWiNS, NS-3/generic, p95 scaling)."""

import io
import pathlib
import tempfile
import unittest

from scripts.parse_traces import (
    normalize_p95,
    parse_generic_csv,
    parse_nuwins_list,
    parse_ucc_csv,
)


class TestTraceParsers(unittest.TestCase):
    def test_ucc_string_timestamps_ping_loss_and_p95_scaling(self):
        # 20 rows where 19 rows are ~10 Mbps (DL_bitrate=10000) and 1 row is a 500 Mbps outlier spike
        lines = [
            "Timestamp,NetworkMode,DL_bitrate,UL_bitrate,State,PINGAVG,PINGLOSS",
            "2019.12.14_10.11.12,5G,10000,50,D,42.0,0.0",
            "2019.12.14_10.11.12,5G,12000,60,D,-,20.0",  # Duplicate timestamp -> merged
            "2019.12.14_10.11.13,5G,500000,100,D,-,100.0",  # 500 Mbps outlier + 100% ping loss
        ]
        for sec in range(14, 34):
            lines.append(f"2019.12.14_10.11.{sec:02d},5G,10000,40,D,36.0,0.0")

        rows = parse_ucc_csv(io.StringIO("\n".join(lines)), direction="dl", scale_p95_kbps=10000.0)
        self.assertGreaterEqual(len(rows), 20)
        self.assertEqual(rows[0]["time_sec"], 0.0)
        self.assertEqual(rows[1]["time_sec"], 1.0)
        # Real delay_ms & loss_pct preserved (not overwritten with 25.0 / 0.0)
        self.assertEqual(rows[0]["delay_ms"], 42.0)
        self.assertEqual(rows[0]["loss_pct"], 0.2)
        self.assertEqual(rows[1]["loss_pct"], 1.0)
        # Outlier capped at 1.5 * 10000 = 15000 kbps, and normal 10000 kbps rows NOT squashed to 200 kbps!
        self.assertEqual(rows[1]["bitrate_kbps"], 15000.0)
        self.assertGreater(rows[2]["bitrate_kbps"], 5000.0)

    def test_nuwins_walking_and_driving_formats(self):
        walking_tput = "###############################\nRun 1\n10.0,20.0,30.0,40.0\n"
        walking_ping = "###############################\nRun 1\n15.0,18.0,22.0,19.0\n"
        rows_w = parse_nuwins_list(io.StringIO(walking_tput), io.StringIO(walking_ping), no_scale=True)
        self.assertEqual(len(rows_w), 4)
        self.assertEqual(rows_w[0]["bitrate_kbps"], 10000.0)
        self.assertEqual(rows_w[2]["delay_ms"], 22.0)

        # Multi-line driving format (line 0 = timestamps at 0.5s, line 1 = throughput Mbps)
        driving_t = ",".join(str(round(10.0 + i * 0.5, 1)) for i in range(20))
        driving_v = ",".join("12.0" if i < 10 else "0.0" for i in range(20))
        driving_tput = f"###############################\nRun 1\n{driving_t}\n{driving_v}\n"
        rows_d = parse_nuwins_list(io.StringIO(driving_tput), io.StringIO(walking_ping), bin_sec=1.0, no_scale=True)
        self.assertGreaterEqual(len(rows_d), 9)
        self.assertEqual(rows_d[0]["bitrate_kbps"], 12000.0)
        self.assertEqual(rows_d[-1]["bitrate_kbps"], 0.0)

    def test_generic_csv_preserves_delay_and_loss(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = pathlib.Path(tmp) / "ns3.csv"
            p.write_text(
                "time_sec,throughput_kbps,mean_delay_ms,packet_loss_ratio\n"
                "0,5000,18.5,0.02\n"
                "1,8000,22.0,0.05\n",
                encoding="utf-8",
            )
            rows = parse_generic_csv(p, no_scale=True)
            self.assertEqual(rows[0]["delay_ms"], 18.5)
            self.assertEqual(rows[0]["loss_pct"], 0.02)
            self.assertEqual(rows[1]["bitrate_kbps"], 8000.0)

    def test_p95_normalization_caps_outlier(self):
        raw = [{"time_sec": i, "bitrate_kbps": 1000.0, "delay_ms": 20.0, "loss_pct": 0.0} for i in range(19)]
        raw.append({"time_sec": 19, "bitrate_kbps": 100000.0, "delay_ms": 20.0, "loss_pct": 0.0})
        scaled = normalize_p95(raw, scale_p95_kbps=10000.0)
        self.assertLessEqual(scaled[-1]["bitrate_kbps"], 15000.0)
        self.assertGreater(scaled[0]["bitrate_kbps"], 100.0)


if __name__ == "__main__":
    unittest.main()

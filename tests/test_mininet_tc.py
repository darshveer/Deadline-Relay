"""Unit tests for Mininet5GTopo Linux tc (tbf + netem) command generation and lifecycle."""

import subprocess
import tempfile
import pathlib
import unittest
from unittest.mock import patch

from topo import Mininet5GTopo


class TestMininetTcCommands(unittest.TestCase):
    def _make_trace(self, tmp_dir):
        p = pathlib.Path(tmp_dir) / "trace.csv"
        p.write_text(
            "time_sec,bitrate_kbps,delay_ms,loss_pct\n"
            "0,10000,25.0,0.0\n"
            "1,5000,40.0,0.02\n"
            "2,0,500.0,1.0\n"
            "3,8000,15.0,0.0\n",
            encoding="utf-8",
        )
        return str(p)

    def test_tc_commands_lifecycle_and_blackout(self):
        with tempfile.TemporaryDirectory() as tmp:
            trace_path = self._make_trace(tmp)
            topo = Mininet5GTopo(trace_path)
            ok_proc = subprocess.CompletedProcess(args=[], returncode=0, stdout="", stderr="")

            with patch("topo.subprocess.run", return_value=ok_proc) as mock_run:
                # 1. Startup cleanup
                topo._cleanup_tc(topo.iface)
                # 2. Normal 10 Mbps step (burst >= max(16000, 10_000_000 / 250 = 40000))
                self.assertTrue(topo.apply_step(topo.iface, 10_000_000.0, 25.0, 0.0))
                # 3. Lossy 2% step (5 Mbps -> burst = 20000)
                self.assertTrue(topo.apply_step(topo.iface, 5_000_000.0, 40.0, 0.02))
                # 4. 100% blackout step (valid non-zero tbf rate + netem loss 100%)
                self.assertTrue(topo.apply_step(topo.iface, 0.0, 500.0, 1.0))
                # 5. Recovery step (8 Mbps -> burst = 32000)
                self.assertTrue(topo.apply_step(topo.iface, 8_000_000.0, 15.0, 0.0))
                # 6. Teardown
                topo.stop()

            self.assertEqual(topo.tc_steps_applied, 4)
            self.assertEqual(topo.tc_errors, 0)

            cmds = [" ".join(c.args[0]) for c in mock_run.call_args_list]
            # Verify no invalid 0kbit rate anywhere
            for cmd in cmds:
                self.assertNotIn("0kbit", cmd.replace("100kbit", "").replace("5000kbit", "").replace("8000kbit", "").replace("10000kbit", ""))

            # Startup del
            self.assertEqual(cmds[0], "tc qdisc del dev s1-eth2 root")
            # Normal 10 Mbps
            self.assertIn("rate 10000kbit burst 40000 latency 50ms", cmds[1])
            self.assertIn("netem delay 25.0ms loss 0.00%", cmds[2])
            # Lossy 2%
            self.assertIn("rate 5000kbit burst 20000 latency 50ms", cmds[3])
            self.assertIn("netem delay 40.0ms loss 2.00%", cmds[4])
            # Blackout 100% loss
            self.assertIn("rate 100kbit burst 16000 latency 50ms", cmds[5])
            self.assertIn("netem delay 500.0ms loss 100%", cmds[6])
            # Recovery 8 Mbps
            self.assertIn("rate 8000kbit burst 32000 latency 50ms", cmds[7])
            self.assertIn("netem delay 15.0ms loss 0.00%", cmds[8])
            # Teardown del
            self.assertEqual(cmds[9], "tc qdisc del dev s1-eth2 root")


if __name__ == "__main__":
    unittest.main()

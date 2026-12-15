"""Unit tests for the catalyst-v15 preregistered selection gate and block bootstrap."""
from __future__ import annotations

import unittest

from daytrader.research.catalyst_runner import block_bootstrap_ci, select_training_winner


class TestCatalystRunner(unittest.TestCase):
    def _fake_run(
        self, cid: str, closes: int, days: int, net: float, clean: bool = True, flat: bool = True
    ):
        return {
            "config": {"id": cid},
            "from_date": "2022-01-03",
            "to_date": "2025-12-31",
            "initial_capital": 25000.0,
            "ending_equity": 25000.0 + net,
            "winning_trades": closes // 2,
            "metrics": {
                "gross_pnl": net + 200.0,
                "slippage_drag": 150.0,
                "fees": 200.0,
                "net_pnl": net,
                "fills": closes * 2,
                "closed_trades": closes,
                "days": 200,
                "traded_days": days,
                "clean": clean,
                "flat": flat,
                "max_drawdown": 300.0,
            },
            "by_year": {},
            "daily": [{"date": f"2025-01-{i+1:02d}", "net_pnl": net / 20.0} for i in range(20)],
        }

    def test_selection_gate_requires_sample_clean_flat_and_positive_2x_stress(self) -> None:
        std = {
            "runs": [
                self._fake_run("too_few", 50, 40, 2000.0),
                self._fake_run("fails_stress", 150, 90, 1800.0),
                self._fake_run("not_flat", 150, 90, 2500.0, flat=False),
                self._fake_run("qualified", 140, 80, 1200.0),
            ]
        }
        stress = {
            "runs": [
                self._fake_run("too_few", 50, 40, 1500.0),
                self._fake_run("fails_stress", 150, 90, -50.0),
                self._fake_run("not_flat", 150, 90, 1800.0, flat=False),
                self._fake_run("qualified", 140, 80, 600.0),
            ]
        }
        sel = select_training_winner(std, stress, min_closes=100, min_days=60)
        self.assertIsNotNone(sel["selected"])
        self.assertEqual(sel["selected"]["config_id"], "qualified")
        self.assertEqual(len(sel["all_trials"]), 4)

    def test_block_bootstrap_is_deterministic(self) -> None:
        daily = [{"net_pnl": 100.0 if i % 3 else -80.0} for i in range(50)]
        b1 = block_bootstrap_ci(daily, block_size=5, n_boot=500, seed=42)
        b2 = block_bootstrap_ci(daily, block_size=5, n_boot=500, seed=42)
        self.assertEqual(b1, b2)
        self.assertLessEqual(b1["p025"], b1["p50"])
        self.assertLessEqual(b1["p50"], b1["p975"])


if __name__ == "__main__":
    unittest.main()

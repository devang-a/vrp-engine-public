import datetime
import unittest
import importlib.util

from daytrader.research.nonlinear import chronological_folds, merge_reports


class ChronologicalLearningTests(unittest.TestCase):
    @unittest.skipUnless(importlib.util.find_spec("sklearn"), "Optional research environment required")
    def test_risk_normalized_payoff_is_converted_back_to_decision_time_basis_points(self):
        from daytrader.research.nonlinear import fit_forecasts
        first = datetime.date(2024, 9, 1)
        training = [dict(date=str(first+datetime.timedelta(days=i)), instrument_id="TRAIN",ts_ns=i,
                         horizon=120,atr=.01,x=[0,0],long_net_bps=100,short_net_bps=-100,skip_forecast=True)
                    for i in range(122)]
        target = dict(date="2025-01-02",instrument_id="NEW",ts_ns=123,horizon=120,atr=.02,x=[0,0],prediction_only=True)
        config = dict(name="risk",family="classifier",target_scale="risk",max_leaf_nodes=3,
                      min_samples_leaf=5,max_iter=5,l2_regularization=1)
        scored, _ = fit_forecasts(training+[target],config,2025,"2025-01-02")
        # Prior 100bps / 50bps risk = 2R. Current 100bps risk -> 200bps payoff.
        self.assertEqual(len(scored),1)
        self.assertEqual(scored[0]["score"],200)
        self.assertEqual(scored[0]["side"],"BUY")

    def test_joined_portfolios_carry_equity_and_reject_a_hidden_capital_reset(self):
        def report(day, initial, ending):
            metrics = dict(gross_pnl=ending-initial, slippage_drag=0, fees=0, net_pnl=ending-initial,
                           fills=2, closed_trades=1, days=1, traded_days=1, clean=True, flat=True, max_drawdown=0)
            return dict(initial_capital=initial, ending_equity=ending, daily=[dict(date=day, equity=ending)],
                        trades=[], quality={}, metrics=metrics)
        first = report("2024-08-09", 25000, 25010)
        second = report("2024-08-12", 25010, 24990)
        joined = merge_reports([first, second])
        self.assertEqual(joined["ending_equity"], 24990)
        self.assertEqual(joined["metrics"]["net_pnl"], -10)
        self.assertEqual(joined["metrics"]["max_drawdown"], 20)
        second["initial_capital"] = 25000
        with self.assertRaisesRegex(RuntimeError, "balance reset"):
            merge_reports([first, second])
    def test_all_symbols_of_a_session_stay_together_and_labels_mature_before_prediction(self):
        first = datetime.date(2024, 8, 1)
        dates = [str(first + datetime.timedelta(days=d)) for d in range(550) for _ in range(3)]
        folds = list(chronological_folds(dates, 2025, "2025-12-31", window=180))
        self.assertEqual(len(folds), 4)
        for train, test, audit in folds:
            training_dates = {dates[i] for i in train}
            testing_dates = {dates[i] for i in test}
            self.assertLess(max(training_dates), min(testing_dates))
            self.assertLessEqual(len(training_dates), 180)
            self.assertLessEqual(max(testing_dates), "2025-12-31")
            self.assertEqual(len(train), 3 * len(training_dates))
            self.assertEqual(len(test), 3 * len(testing_dates))
        # Later observations cannot change an earlier fitting window or test block.
        earlier = list(chronological_folds(dates, 2025, "2025-03-31", window=180))
        self.assertEqual(earlier[0], folds[0])

    @unittest.skipUnless(importlib.util.find_spec("sklearn"), "Optional research environment required")
    def test_production_model_forecasts_ignore_current_and_future_labels(self):
        from daytrader.research.nonlinear import fit_forecasts
        first = datetime.date(2024, 9, 1)
        rows = []
        for day in range(150):
            date = str(first + datetime.timedelta(days=day))
            for stock in range(3):
                rows.append(dict(date=date, instrument_id=f"T{stock}", ts_ns=day*10+stock,
                                 horizon=30, atr=0.01, x=[day % 7, stock, day / 150],
                                 long_net_bps=(day % 3)*4+stock,
                                 short_net_bps=-(day % 3)*4-stock-10))
        for config in [dict(name="test", family="ridge", alpha=10000.0),
                       dict(name="test", family="classifier", max_leaf_nodes=3,
                            min_samples_leaf=5, max_iter=5, l2_regularization=1)]:
            before, _ = fit_forecasts(rows, config, 2025, "2025-01-28")
            changed = [dict(r, long_net_bps=400, short_net_bps=-400)
                       if r["date"] >= "2025-01-01" else r for r in rows]
            after, _ = fit_forecasts(changed, config, 2025, "2025-01-28")
            self.assertGreater(len(before), 30)
            self.assertEqual(before, after)
            changed = [dict(r, long_net_bps=r["long_net_bps"]+40)
                       if r["date"] < "2025-01-01" else r for r in rows]
            trained, _ = fit_forecasts(changed, config, 2025, "2025-01-28")
            self.assertNotEqual(before, trained)  # Not a vacuous predictor.
        baseline = [dict(r, skip_forecast=True) for r in rows]
        heldout = [dict(r, instrument_id="HELDOUT", prediction_only=True) for r in rows]
        config = dict(name="test", family="classifier", max_leaf_nodes=3,
                      min_samples_leaf=5, max_iter=5, l2_regularization=1)
        before, fits = fit_forecasts(baseline+heldout, config, 2025, "2025-01-28")
        changed = [dict(r, long_net_bps=400, short_net_bps=-400) for r in heldout]
        after, _ = fit_forecasts(baseline+changed, config, 2025, "2025-01-28")
        self.assertEqual(before, after)  # Even past held-out labels cannot train the model.
        self.assertTrue(all("HELDOUT" not in f["training_instrument_ids"] for f in fits))
        self.assertTrue(all(f["instrument_id"] == "HELDOUT" for f in before))


if __name__ == "__main__":
    unittest.main()

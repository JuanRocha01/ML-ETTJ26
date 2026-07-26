from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from .contracts import EvaluationContext


@dataclass(frozen=True)
class RolldownTarget:
    segment: str
    target_bd: int


def _monthly_curve_pairs(
    curve_dates: pd.DatetimeIndex,
    calendar: pd.DataFrame,
    parameters: dict,
) -> pd.DataFrame:
    required_columns = {"date", "is_business_day", "bd_index"}
    missing = required_columns.difference(calendar.columns)
    if missing:
        columns = ", ".join(sorted(missing))
        raise ValueError(f"Calendar is missing required columns: {columns}")

    business_calendar = calendar.loc[
        calendar["is_business_day"], ["date", "bd_index"]
    ].copy()
    business_calendar["date"] = pd.to_datetime(
        business_calendar["date"], errors="raise"
    ).dt.normalize()
    business_calendar = business_calendar.drop_duplicates(
        ["date", "bd_index"]
    ).sort_values("bd_index")

    available = business_calendar.loc[
        business_calendar["date"].isin(curve_dates)
    ].copy()
    current = available.rename(
        columns={"date": "ref_date", "bd_index": "ref_bd_index"}
    )
    following = available.rename(
        columns={"date": "next_ref_date", "bd_index": "next_bd_index"}
    )
    current["next_bd_index"] = current["ref_bd_index"] + 1
    pairs = current.merge(
        following[["next_ref_date", "next_bd_index"]],
        on="next_bd_index",
        how="inner",
        validate="one_to_one",
    )
    start = pd.Timestamp(parameters.get("rolldown_start_date", "2020-01-01"))
    end = pd.Timestamp(parameters.get("rolldown_end_date", "2026-12-31"))
    pairs = pairs.loc[
        pairs["ref_date"].between(start, end)
        & pairs["next_ref_date"].le(end)
    ].copy()
    if pairs.empty:
        return pairs[["ref_date", "next_ref_date"]]

    pairs["month"] = pairs["ref_date"].dt.to_period("M")
    return (
        pairs.sort_values(["month", "ref_date"])
        .groupby("month", as_index=False, sort=True)
        .first()[["ref_date", "next_ref_date"]]
    )


def _targets(parameters: dict) -> list[RolldownTarget]:
    result: list[RolldownTarget] = []
    for segment in ("short", "medium", "long"):
        for tenor in parameters.get(
            f"rolldown_{segment}_targets_bd", ()
        ):
            result.append(RolldownTarget(segment, int(tenor)))
    if len(result) != 4:
        raise ValueError(
            "Rolldown configuration must define exactly one short, "
            "two medium and one long target"
        )
    return result


def _curve_points(
    pairs: pd.DataFrame,
    targets: list[RolldownTarget],
) -> pd.DataFrame:
    if pairs.empty:
        return pd.DataFrame(
            columns=[
                "ref_date",
                "next_ref_date",
                "tenor_segment",
                "target_bd",
            ]
        )
    target_frame = pd.DataFrame(
        {
            "tenor_segment": [target.segment for target in targets],
            "target_bd": [target.target_bd for target in targets],
        }
    )
    return pairs.merge(target_frame, how="cross")


def _log_discount(
    rates: np.ndarray,
    tenors_bd: np.ndarray,
    *,
    business_days_per_year: int,
) -> np.ndarray:
    rates, tenors = np.broadcast_arrays(
        np.asarray(rates, dtype=np.float64),
        np.asarray(tenors_bd, dtype=np.float64),
    )
    result = np.full(rates.shape, np.nan, dtype=np.float64)
    valid = (
        np.isfinite(rates)
        & np.isfinite(tenors)
        & (rates > -1.0)
        & (tenors > 0.0)
        & (business_days_per_year > 0)
    )
    result[valid] = (
        -(tenors[valid] / business_days_per_year)
        * np.log1p(rates[valid])
    )
    return result


def _rate_from_log_discount(
    log_discount: np.ndarray,
    tenors_bd: np.ndarray,
    *,
    business_days_per_year: int,
) -> np.ndarray:
    logs, tenors = np.broadcast_arrays(
        np.asarray(log_discount, dtype=np.float64),
        np.asarray(tenors_bd, dtype=np.float64),
    )
    result = np.full(logs.shape, np.nan, dtype=np.float64)
    valid = (
        np.isfinite(logs)
        & np.isfinite(tenors)
        & (tenors > 0.0)
        & (business_days_per_year > 0)
    )
    result[valid] = np.expm1(
        -logs[valid] * business_days_per_year / tenors[valid]
    )
    return result


class RolldownCalculator:
    """One-business-day curve transport with log-discount Taylor terms."""

    result_keys = ("rolldown_results", "rolldown_metrics")

    def calculate(
        self,
        context: EvaluationContext,
    ) -> dict[str, pd.DataFrame]:
        parameters = context.parameters
        business_days_per_year = int(
            parameters.get("business_days_per_year", 252)
        )
        if business_days_per_year <= 0:
            raise ValueError("business_days_per_year must be positive")

        derivative_step = int(
            parameters.get("curve_derivative_step_bd", 5)
        )
        if derivative_step <= 0:
            raise ValueError("curve_derivative_step_bd must be positive")

        targets = _targets(parameters)
        required_tenors = {1}
        for target in targets:
            required_tenors.update(
                {
                    target.target_bd,
                    target.target_bd + 1,
                    target.target_bd - derivative_step,
                    target.target_bd + derivative_step,
                }
            )
        missing_tenors = sorted(
            required_tenors.difference(context.curve.tenors)
        )
        if missing_tenors:
            values = ", ".join(str(value) for value in missing_tenors)
            raise ValueError(
                f"Rolldown curve is missing required tenors: {values}"
            )

        pairs = _monthly_curve_pairs(
            context.curve.dates,
            context.calendar,
            parameters,
        )
        sample = _curve_points(pairs, targets)
        if sample.empty:
            return {
                "rolldown_results": sample,
                "rolldown_metrics": pd.DataFrame(),
            }

        target_tenor = sample["target_bd"].astype(int).to_numpy()
        source_tenor = target_tenor + 1
        ref_date = sample["ref_date"]
        next_ref_date = sample["next_ref_date"]

        rate_at_target = context.curve.lookup(ref_date, target_tenor)
        rate_at_source = context.curve.lookup(ref_date, source_tenor)
        rate_at_one_day = context.curve.lookup(
            ref_date,
            np.ones(len(sample), dtype=int),
        )
        rate_plus = context.curve.lookup(
            ref_date, target_tenor + derivative_step
        )
        rate_minus = context.curve.lookup(
            ref_date, target_tenor - derivative_step
        )
        actual_rate_d1 = context.curve.lookup(
            next_ref_date, target_tenor
        )

        log_discount_at_target = _log_discount(
            rate_at_target,
            target_tenor,
            business_days_per_year=business_days_per_year,
        )
        log_discount_at_source = _log_discount(
            rate_at_source,
            source_tenor,
            business_days_per_year=business_days_per_year,
        )
        log_discount_at_one_day = _log_discount(
            rate_at_one_day,
            np.ones(len(sample), dtype=int),
            business_days_per_year=business_days_per_year,
        )
        log_discount_plus = _log_discount(
            rate_plus,
            target_tenor + derivative_step,
            business_days_per_year=business_days_per_year,
        )
        log_discount_minus = _log_discount(
            rate_minus,
            target_tenor - derivative_step,
            business_days_per_year=business_days_per_year,
        )
        actual_log_discount_d1 = _log_discount(
            actual_rate_d1,
            target_tenor,
            business_days_per_year=business_days_per_year,
        )

        log_discount_first_derivative = (
            (log_discount_plus - log_discount_minus)
            / (2.0 * derivative_step)
        )
        log_discount_second_derivative = (
            (
                log_discount_plus
                - 2.0 * log_discount_at_target
                + log_discount_minus
            )
            / derivative_step**2
        )
        predicted_log_discount_d1_direct = (
            log_discount_at_source - log_discount_at_one_day
        )
        predicted_log_discount_d1_taylor = (
            log_discount_at_target
            + log_discount_first_derivative
            + 0.5 * log_discount_second_derivative
            - log_discount_at_one_day
        )
        predicted_rate_d1_direct = _rate_from_log_discount(
            predicted_log_discount_d1_direct,
            target_tenor,
            business_days_per_year=business_days_per_year,
        )
        predicted_rate_d1_taylor = _rate_from_log_discount(
            predicted_log_discount_d1_taylor,
            target_tenor,
            business_days_per_year=business_days_per_year,
        )

        result = pd.DataFrame(
            {
                "methodology": context.methodology,
                "ref_date": sample["ref_date"],
                "next_ref_date": sample["next_ref_date"],
                "tenor_segment": sample["tenor_segment"],
                "target_bd": sample["target_bd"].astype(int),
                "source_tenor_bd": source_tenor,
                "curve_rate_d": rate_at_target,
                "actual_rate_d1": actual_rate_d1,
                "predicted_rate_d1_direct": predicted_rate_d1_direct,
                "predicted_rate_d1_taylor": predicted_rate_d1_taylor,
                "log_discount_d": log_discount_at_target,
                "actual_log_discount_d1": actual_log_discount_d1,
                "predicted_log_discount_d1_direct": (
                    predicted_log_discount_d1_direct
                ),
                "predicted_log_discount_d1_taylor": (
                    predicted_log_discount_d1_taylor
                ),
                "log_discount_first_derivative": (
                    log_discount_first_derivative
                ),
                "log_discount_second_derivative": (
                    log_discount_second_derivative
                ),
            }
        )
        base_reanchored_log_discount = (
            log_discount_at_target - log_discount_at_one_day
        )
        result["log_discount_translation_direct"] = (
            predicted_log_discount_d1_direct
            - base_reanchored_log_discount
        )
        result["log_discount_translation_taylor"] = (
            predicted_log_discount_d1_taylor
            - base_reanchored_log_discount
        )
        result["log_discount_innovation"] = (
            actual_log_discount_d1 - predicted_log_discount_d1_direct
        )
        result["rate_error_direct"] = (
            result["predicted_rate_d1_direct"] - result["actual_rate_d1"]
        )
        result["rate_error_taylor"] = (
            result["predicted_rate_d1_taylor"] - result["actual_rate_d1"]
        )
        result["log_discount_error_direct"] = (
            result["predicted_log_discount_d1_direct"]
            - result["actual_log_discount_d1"]
        )
        result["log_discount_error_taylor"] = (
            result["predicted_log_discount_d1_taylor"]
            - result["actual_log_discount_d1"]
        )
        result["taylor_approximation_error_rate"] = (
            result["predicted_rate_d1_taylor"]
            - result["predicted_rate_d1_direct"]
        )
        result["taylor_approximation_error_log_discount"] = (
            result["predicted_log_discount_d1_taylor"]
            - result["predicted_log_discount_d1_direct"]
        )
        result = result.replace([np.inf, -np.inf], np.nan).dropna(
            subset=[
                "predicted_rate_d1_direct",
                "predicted_rate_d1_taylor",
                "actual_rate_d1",
                "predicted_log_discount_d1_direct",
                "predicted_log_discount_d1_taylor",
                "actual_log_discount_d1",
                "log_discount_first_derivative",
                "log_discount_second_derivative",
            ]
        )
        result = result.sort_values(
            ["methodology", "ref_date", "target_bd"]
        ).reset_index(drop=True)

        metric_rows: list[dict] = []
        for segment, group in result.groupby(
            "tenor_segment", observed=True, sort=True
        ):
            direct_rate_rmse = float(
                np.sqrt(np.mean(np.square(group["rate_error_direct"])))
            )
            approximation_rate_rmse = float(
                np.sqrt(
                    np.mean(
                        np.square(
                            group["taylor_approximation_error_rate"]
                        )
                    )
                )
            )
            approximation_log_discount_rmse = float(
                np.sqrt(
                    np.mean(
                        np.square(
                            group[
                                "taylor_approximation_error_log_discount"
                            ]
                        )
                    )
                )
            )
            direct_translation = group[
                "log_discount_translation_direct"
            ].to_numpy()
            taylor_translation = group[
                "log_discount_translation_taylor"
            ].to_numpy()
            translation_denominator = float(
                np.sum(np.square(direct_translation))
            )
            translation_residual = float(
                np.sum(
                    np.square(taylor_translation - direct_translation)
                )
            )
            if translation_denominator > 0.0:
                taylor_transport_fidelity = (
                    1.0
                    - translation_residual / translation_denominator
                )
            elif translation_residual == 0.0:
                taylor_transport_fidelity = 1.0
            else:
                taylor_transport_fidelity = np.nan

            for prediction_method in ("direct", "taylor"):
                rate_error = group[f"rate_error_{prediction_method}"]
                log_discount_error = group[
                    f"log_discount_error_{prediction_method}"
                ]
                is_taylor = prediction_method == "taylor"
                metric_rows.append(
                    {
                        "methodology": context.methodology,
                        "tenor_segment": segment,
                        "prediction_method": prediction_method,
                        "n_observations": len(group),
                        "rate_rmse": float(
                            np.sqrt(np.mean(np.square(rate_error)))
                        ),
                        "rate_mae": float(np.mean(np.abs(rate_error))),
                        "rate_bias": float(np.mean(rate_error)),
                        "log_discount_rmse": float(
                            np.sqrt(
                                np.mean(np.square(log_discount_error))
                            )
                        ),
                        "log_discount_mae": float(
                            np.mean(np.abs(log_discount_error))
                        ),
                        "log_discount_bias": float(
                            np.mean(log_discount_error)
                        ),
                        "taylor_approximation_rmse_rate": (
                            approximation_rate_rmse
                            if is_taylor
                            else np.nan
                        ),
                        "taylor_approximation_rmse_log_discount": (
                            approximation_log_discount_rmse
                            if is_taylor
                            else np.nan
                        ),
                        "taylor_transport_fidelity": (
                            taylor_transport_fidelity
                            if is_taylor
                            else np.nan
                        ),
                        "taylor_error_share_of_rate_rmse": (
                            approximation_rate_rmse / direct_rate_rmse
                            if is_taylor and direct_rate_rmse > 0.0
                            else np.nan
                        ),
                    }
                )
        return {
            "rolldown_results": result,
            "rolldown_metrics": pd.DataFrame(metric_rows),
        }

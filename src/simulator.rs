use serde::Serialize;

use crate::quote::constant_product_amount_out;

/// Read-only two-pool V2 round-trip estimate. All amounts and gas costs are
/// raw units of the starting token; callers must supply correctly oriented reserves.
#[derive(Clone, Debug)]
pub struct V2RoundTripInput {
    pub amount_in: u128,
    pub first_reserve_in: u128,
    pub first_reserve_out: u128,
    pub second_reserve_in: u128,
    pub second_reserve_out: u128,
    pub first_fee_bps: u16,
    pub second_fee_bps: u16,
    pub gas_cost_start_token: u128,
    pub safety_margin_bps: u16,
    pub first_snapshot_age_secs: u64,
    pub second_snapshot_age_secs: u64,
    pub max_snapshot_age_secs: u64,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct V2RoundTripEstimate {
    pub amount_in: String,
    pub intermediate_amount: String,
    pub amount_returned: String,
    pub gross_pnl: String,
    pub gas_cost_start_token: String,
    pub padded_gas_cost: String,
    pub net_pnl: String,
    pub profitable_after_costs: bool,
    pub first_snapshot_age_secs: u64,
    pub second_snapshot_age_secs: u64,
    pub model: &'static str,
    pub execution: &'static str,
    pub limitations: &'static str,
}

fn signed_difference(lhs: u128, rhs: u128) -> String {
    if lhs >= rhs {
        (lhs - rhs).to_string()
    } else {
        format!("-{}", rhs - lhs)
    }
}

pub fn estimate_v2_round_trip(
    input: &V2RoundTripInput,
) -> Result<V2RoundTripEstimate, &'static str> {
    if input.amount_in == 0 {
        return Err("amount_in must be positive");
    }
    if input.first_snapshot_age_secs > input.max_snapshot_age_secs
        || input.second_snapshot_age_secs > input.max_snapshot_age_secs
    {
        return Err("one or both pool snapshots are stale");
    }
    if input.safety_margin_bps > 10_000 {
        return Err("safety_margin_bps must not exceed 10000");
    }
    let intermediate = constant_product_amount_out(
        input.amount_in,
        input.first_reserve_in,
        input.first_reserve_out,
        input.first_fee_bps,
    )
    .ok_or("first pool has invalid reserves, fee, or arithmetic overflow")?;
    let returned = constant_product_amount_out(
        intermediate,
        input.second_reserve_in,
        input.second_reserve_out,
        input.second_fee_bps,
    )
    .ok_or("second pool has invalid reserves, fee, or arithmetic overflow")?;
    let padded_numerator = input
        .gas_cost_start_token
        .checked_mul(10_000 + u128::from(input.safety_margin_bps))
        .ok_or("padded gas-cost arithmetic overflow")?;
    let padded_gas = padded_numerator
        .checked_add(9_999)
        .ok_or("padded gas-cost rounding overflow")?
        / 10_000;
    let total_cost = input
        .amount_in
        .checked_add(padded_gas)
        .ok_or("total cost arithmetic overflow")?;

    Ok(V2RoundTripEstimate {
        amount_in: input.amount_in.to_string(),
        intermediate_amount: intermediate.to_string(),
        amount_returned: returned.to_string(),
        gross_pnl: signed_difference(returned, input.amount_in),
        gas_cost_start_token: input.gas_cost_start_token.to_string(),
        padded_gas_cost: padded_gas.to_string(),
        net_pnl: signed_difference(returned, total_cost),
        profitable_after_costs: returned > total_cost,
        first_snapshot_age_secs: input.first_snapshot_age_secs,
        second_snapshot_age_secs: input.second_snapshot_age_secs,
        model: "two_pool_v2_constant_product_round_trip_estimate",
        execution: "simulation_only_no_signing_or_submission",
        limitations: "Uses caller-supplied reserve snapshots, fee assumptions, and gas cost denominated in raw starting-token units. Does not model block ordering, intervening trades, token taxes, transfer restrictions, exact execution, or price impact beyond the constant-product model.",
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input() -> V2RoundTripInput {
        V2RoundTripInput {
            amount_in: 1_000,
            first_reserve_in: 100_000,
            first_reserve_out: 200_000,
            second_reserve_in: 200_000,
            second_reserve_out: 100_000,
            first_fee_bps: 30,
            second_fee_bps: 30,
            gas_cost_start_token: 1,
            safety_margin_bps: 500,
            first_snapshot_age_secs: 2,
            second_snapshot_age_secs: 3,
            max_snapshot_age_secs: 120,
        }
    }

    #[test]
    fn estimates_round_trip_and_deducts_gas_and_safety_margin() {
        let result = estimate_v2_round_trip(&input()).unwrap();
        assert_eq!(result.intermediate_amount, "1974");
        assert_eq!(result.amount_returned, "974");
        assert_eq!(result.gross_pnl, "-26");
        assert_eq!(result.padded_gas_cost, "2");
        assert_eq!(result.net_pnl, "-28");
        assert!(!result.profitable_after_costs);
    }

    #[test]
    fn rejects_stale_snapshots() {
        let mut request = input();
        request.second_snapshot_age_secs = 121;
        assert_eq!(
            estimate_v2_round_trip(&request).unwrap_err(),
            "one or both pool snapshots are stale"
        );
    }

    #[test]
    fn rejects_invalid_reserves_and_fee_parameters() {
        let mut request = input();
        request.first_reserve_in = 0;
        assert!(estimate_v2_round_trip(&request).is_err());
        let mut request = input();
        request.second_fee_bps = 10_000;
        assert!(estimate_v2_round_trip(&request).is_err());
    }

    #[test]
    fn rounds_fractional_safety_margin_up_to_avoid_understating_gas() {
        let mut request = input();
        request.gas_cost_start_token = 1;
        request.safety_margin_bps = 1;
        let result = estimate_v2_round_trip(&request).unwrap();
        assert_eq!(result.padded_gas_cost, "2");
    }

    #[test]
    fn gas_can_turn_a_gross_edge_into_a_net_loss() {
        let mut request = input();
        request.first_reserve_in = 100_000;
        request.first_reserve_out = 220_000;
        request.second_reserve_in = 200_000;
        request.second_reserve_out = 110_000;
        request.gas_cost_start_token = 250;
        request.safety_margin_bps = 1_000;
        let result = estimate_v2_round_trip(&request).unwrap();
        assert!(result.gross_pnl.parse::<i128>().unwrap() > 0);
        assert!(!result.profitable_after_costs);
    }
}

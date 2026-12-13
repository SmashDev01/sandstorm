use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize)]
pub struct BacktestSampleInput {
    pub timestamp_unix_secs: u64,
    pub amount_in: String,
    pub amount_returned: String,
    pub gas_cost_input_token: String,
    #[serde(default)]
    pub label: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct BacktestRequest {
    pub samples: Vec<BacktestSampleInput>,
    #[serde(default)]
    pub safety_margin_bps: u16,
}

#[derive(Clone, Debug, Serialize)]
pub struct EvaluatedSample {
    pub timestamp_unix_secs: u64,
    pub label: Option<String>,
    pub amount_in: String,
    pub amount_returned: String,
    pub gross_pnl: String,
    pub estimated_gas_cost: String,
    pub safety_margin_bps: u16,
    pub padded_gas_cost: String,
    pub net_pnl: String,
    pub profitable_after_costs: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct BacktestResult {
    pub sample_count: usize,
    pub profitable_samples: usize,
    pub losing_samples: usize,
    pub win_rate_bps: u32,
    pub total_gross_pnl: String,
    pub total_gas_cost: String,
    pub total_padded_gas_cost: String,
    pub total_net_pnl: String,
    pub best_sample_index: Option<usize>,
    pub samples: Vec<EvaluatedSample>,
    pub methodology: &'static str,
    pub limitations: &'static str,
}

fn signed_difference(lhs: u128, rhs: u128) -> String {
    if lhs >= rhs {
        (lhs - rhs).to_string()
    } else {
        format!("-{}", rhs - lhs)
    }
}

pub fn evaluate_sample(
    input: &BacktestSampleInput,
    safety_margin_bps: u16,
) -> Result<EvaluatedSample, &'static str> {
    if safety_margin_bps > 10_000 {
        return Err("safety_margin_bps must be between 0 and 10000");
    }
    let amount_in = input
        .amount_in
        .parse::<u128>()
        .map_err(|_| "amount_in must be a u128 integer string")?;
    let amount_returned = input
        .amount_returned
        .parse::<u128>()
        .map_err(|_| "amount_returned must be a u128 integer string")?;
    let gas_cost = input
        .gas_cost_input_token
        .parse::<u128>()
        .map_err(|_| "gas_cost_input_token must be a u128 integer string")?;
    if amount_in == 0 {
        return Err("amount_in must be positive");
    }
    let gross_pnl = signed_difference(amount_returned, amount_in);
    let padded_gas_cost = gas_cost
        .checked_mul(10_000 + u128::from(safety_margin_bps))
        .ok_or("padded gas-cost arithmetic overflow")?
        / 10_000;
    let total_cost = amount_in
        .checked_add(padded_gas_cost)
        .ok_or("total cost arithmetic overflow")?;
    let net_pnl = signed_difference(amount_returned, total_cost);

    Ok(EvaluatedSample {
        timestamp_unix_secs: input.timestamp_unix_secs,
        label: input.label.clone(),
        amount_in: input.amount_in.clone(),
        amount_returned: input.amount_returned.clone(),
        gross_pnl,
        estimated_gas_cost: gas_cost.to_string(),
        safety_margin_bps,
        padded_gas_cost: padded_gas_cost.to_string(),
        net_pnl,
        profitable_after_costs: amount_returned > total_cost,
    })
}

pub fn run_backtest(request: BacktestRequest) -> Result<BacktestResult, &'static str> {
    if request.samples.is_empty() {
        return Err("at least one backtest sample is required");
    }
    if request.samples.len() > 10_000 {
        return Err("backtest is limited to 10000 samples per request");
    }

    let mut samples = Vec::with_capacity(request.samples.len());
    let mut total_gross_profit = 0_i128;
    let mut total_net_profit = 0_i128;
    let mut total_gas_cost = 0_u128;
    let mut total_padded_gas_cost = 0_u128;
    let mut profitable_samples = 0_usize;
    let mut best_sample_index: Option<usize> = None;
    let mut best_net: Option<i128> = None;

    for input in &request.samples {
        let evaluated = evaluate_sample(input, request.safety_margin_bps)?;
        let gross = evaluated
            .gross_pnl
            .parse::<i128>()
            .map_err(|_| "gross PnL exceeds supported aggregate range")?;
        let net = evaluated
            .net_pnl
            .parse::<i128>()
            .map_err(|_| "net PnL exceeds supported aggregate range")?;
        let gas = evaluated
            .estimated_gas_cost
            .parse::<u128>()
            .map_err(|_| "invalid gas cost")?;
        let padded = evaluated
            .padded_gas_cost
            .parse::<u128>()
            .map_err(|_| "invalid padded gas cost")?;
        total_gross_profit = total_gross_profit
            .checked_add(gross)
            .ok_or("gross PnL aggregate overflow")?;
        total_net_profit = total_net_profit
            .checked_add(net)
            .ok_or("net PnL aggregate overflow")?;
        total_gas_cost = total_gas_cost
            .checked_add(gas)
            .ok_or("gas-cost aggregate overflow")?;
        total_padded_gas_cost = total_padded_gas_cost
            .checked_add(padded)
            .ok_or("padded gas-cost aggregate overflow")?;
        if evaluated.profitable_after_costs {
            profitable_samples += 1;
        }
        if best_net.is_none_or(|current| net > current) {
            best_net = Some(net);
            best_sample_index = Some(samples.len());
        }
        samples.push(evaluated);
    }

    let sample_count = samples.len();
    let win_rate_bps = ((profitable_samples as u128 * 10_000) / sample_count as u128) as u32;

    Ok(BacktestResult {
        sample_count,
        profitable_samples,
        losing_samples: sample_count - profitable_samples,
        win_rate_bps,
        total_gross_pnl: total_gross_profit.to_string(),
        total_gas_cost: total_gas_cost.to_string(),
        total_padded_gas_cost: total_padded_gas_cost.to_string(),
        total_net_pnl: total_net_profit.to_string(),
        best_sample_index,
        samples,
        methodology: "Per-sample returned input-token amount minus input principal and caller-supplied gas cost converted to raw input-token units, with optional safety margin.",
        limitations: "This endpoint backtests supplied samples; it does not create historical chain data. Results inherit quote quality, reserve freshness, gas conversion, token-tax, slippage and execution assumptions in the supplied dataset. No transaction is sent.",
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(amount_returned: &str, gas: &str) -> BacktestSampleInput {
        BacktestSampleInput {
            timestamp_unix_secs: 1,
            amount_in: "1000".to_owned(),
            amount_returned: amount_returned.to_owned(),
            gas_cost_input_token: gas.to_owned(),
            label: None,
        }
    }

    #[test]
    fn safety_margin_and_gas_cost_turn_gross_profit_into_net_loss() {
        let result = evaluate_sample(&sample("1010", "9"), 1_000).unwrap();
        assert_eq!(result.gross_pnl, "10");
        assert_eq!(result.padded_gas_cost, "9");
        assert_eq!(result.net_pnl, "1");
        assert!(result.profitable_after_costs);

        let result = evaluate_sample(&sample("1010", "10"), 1_000).unwrap();
        assert_eq!(result.net_pnl, "-1");
        assert!(!result.profitable_after_costs);
    }

    #[test]
    fn backtest_aggregates_net_pnl_and_win_rate() {
        let result = run_backtest(BacktestRequest {
            samples: vec![sample("1100", "10"), sample("990", "5")],
            safety_margin_bps: 0,
        })
        .unwrap();
        assert_eq!(result.sample_count, 2);
        assert_eq!(result.profitable_samples, 1);
        assert_eq!(result.win_rate_bps, 5_000);
        assert_eq!(result.total_gross_pnl, "90");
        assert_eq!(result.total_gas_cost, "15");
        assert_eq!(result.total_net_pnl, "75");
    }

    #[test]
    fn rejects_empty_and_oversized_backtests() {
        assert!(run_backtest(BacktestRequest {
            samples: vec![],
            safety_margin_bps: 0
        })
        .is_err());
        assert!(run_backtest(BacktestRequest {
            samples: vec![sample("1000", "1"); 10_001],
            safety_margin_bps: 0
        })
        .is_err());
    }
}

/// Read-only Uniswap-V2-style constant-product quote math.
///
/// This computes a theoretical output from caller-supplied reserves. It does
/// not fetch pool state, account for token decimals, or guarantee execution.
pub fn constant_product_amount_out(
    amount_in: u128,
    reserve_in: u128,
    reserve_out: u128,
    fee_bps: u16,
) -> Option<u128> {
    const BPS: u128 = 10_000;

    if amount_in == 0\n        || reserve_in == 0\n        || reserve_out == 0\n        || u128::from(fee_bps) >= BPS\n    {
        return None;
    }

    let amount_in_after_fee = amount_in.checked_mul(BPS - u128::from(fee_bps))?;
    let numerator = amount_in_after_fee.checked_mul(reserve_out)?;
    let denominator = reserve_in
        .checked_mul(BPS)?
        .checked_add(amount_in_after_fee)?;

    Some(numerator / denominator)
}

#[cfg(test)]
mod tests {
    use super::constant_product_amount_out;

    #[test]
    fn applies_fee_and_constant_product_price_impact() {
        assert_eq!(
            constant_product_amount_out(1_000, 10_000, 20_000, 30),
            Some(197)
        );
    }

    #[test]
    fn rejects_empty_reserves_zero_input_and_invalid_fee() {
        assert_eq!(constant_product_amount_out(0, 10, 20, 30), None);
        assert_eq!(constant_product_amount_out(1, 0, 20, 30), None);
        assert_eq!(constant_product_amount_out(1, 10, 0, 30), None);
        assert_eq!(constant_product_amount_out(1, 10, 20, 10_000), None);
    }

    #[test]
    fn returns_none_on_arithmetic_overflow() {
        assert_eq!(
            constant_product_amount_out(u128::MAX, 1, u128::MAX, 30),
            None
        );
    }
}

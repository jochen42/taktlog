//! The filters that give a range of time for the choice of the chunks.
//!
//! `ChunkFilter` of upstream calculates a range from each filter with the column `time`. For
//! `time::date = '2026-01-01'` it converts the day back to one point in time, midnight, and all
//! other chunks of the day were missing in the result, without an error. Arithmetic with months
//! and `NOT` can have the same effect. Thus only a direct comparison of the column gives a range.
//! The query applies all filters to the rows, thus a missing range changes only the time it needs.

use arrow::datatypes::{DataType, TimeUnit};
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{Between, BinaryExpr, Cast, Operator};
use datafusion::prelude::Expr;

/// The parts of the filters that compare the column `time` with a value.
pub fn exact(filters: &[Expr]) -> Vec<Expr> {
    let parts = filters.iter().flat_map(split_conjunction);
    parts.filter(|part| is_exact(part)).cloned().collect()
}

fn is_exact(filter: &Expr) -> bool {
    match filter {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            use Operator::*;
            matches!(op, Eq | Lt | LtEq | Gt | GtEq)
                && ((is_time(left) && is_value(right)) || (is_value(left) && is_time(right)))
        }
        Expr::Between(Between {
            expr,
            negated,
            low,
            high,
        }) => !negated && is_time(expr) && is_value(low) && is_value(high),
        _ => false,
    }
}

/// The column, or a cast that does not change its values.
fn is_time(expr: &Expr) -> bool {
    match expr {
        Expr::Column(column) => column.name == "time",
        Expr::Cast(Cast { expr, data_type }) => {
            let same = match data_type {
                DataType::Timestamp(TimeUnit::Nanosecond, zone) => {
                    zone.as_deref().is_none_or(|zone| zone == "UTC" || zone == "+00:00")
                }
                _ => false,
            };
            same && is_time(expr)
        }
        _ => false,
    }
}

fn is_value(expr: &Expr) -> bool {
    expr.column_refs().is_empty() && !expr.is_volatile()
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::{cast, col, lit};

    use super::*;

    #[test]
    fn only_a_direct_comparison_gives_a_range() {
        let time = || col("time");
        let direct = time().gt_eq(lit(5));
        let day = cast(time(), DataType::Date32).eq(lit(1));
        let zone = |zone: &str| DataType::Timestamp(TimeUnit::Nanosecond, Some(zone.into()));
        let kept = |filter: Expr| exact(&[filter]);
        assert_eq!(kept(direct.clone().and(day.clone())), [direct.clone()]);
        for filter in [
            lit(5).lt(time()),
            time().between(lit(1), lit(2)),
            cast(time(), zone("UTC")).lt(lit(5)),
        ] {
            assert_eq!(kept(filter.clone()), [filter]);
        }
        for filter in [
            day.clone(),
            direct.clone().or(day),
            Expr::Not(Box::new(direct)),
            (time() + lit(1)).lt(lit(5)),
            time().not_between(lit(1), lit(2)),
            cast(time(), zone("+05:00")).lt(lit(5)),
            time().lt(col("other")),
            col("other").lt(lit(5)),
        ] {
            assert!(kept(filter.clone()).is_empty(), "{filter}");
        }
    }
}

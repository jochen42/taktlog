//! Limits for the functions that can make a large result from a small input.
//!
//! An operator evaluates a function for a batch of rows in one step. No reservation counts the
//! memory of this step, and nobody can cancel the query during the step. `repeat(x, 1000000)`
//! makes 8 GB in one step. Thus each function that can make its result larger than its input is
//! in a [`Limited`]:
//!
//! - It calculates an upper limit for the size of the result of each row, before the function
//!   runs. If the sum is large, the function gets the rows in parts.
//! - The result of one step has a limit, and [`Memory`] must permit each part.
//! - A constant has a much smaller limit: an operator makes a copy of it for each row of a batch.
//!
//! The analyzer puts the functions into a [`Limited`]. It runs before the optimizer, which
//! calculates constant expressions. The operator `||` becomes a function, for the same reason.

use std::any::Any;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Int64Array, IntervalMonthDayNanoArray, OffsetSizeTrait,
};
use arrow::compute::kernels::concat_elements::concat_elements_utf8_many;
use arrow::compute::{cast, concat};
use arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, DataFusionError, Result, plan_err};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyInfo};
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::logical_expr::type_coercion::binary::BinaryTypeCoercer;
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Documentation, Expr, Operator, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr as PhysicalBinaryExpr, Column};
use datafusion::prelude::SessionContext;

/// The rows of a batch. The limit of a constant is the limit of a step divided by this.
const BATCH: usize = 8192;
/// If the estimate for a batch is above the limit, the function gets the rows in parts. The
/// estimate for a part is at most this, if it has more than one row.
const PART: u64 = 16 << 20;
/// A growing buffer has its old and its new memory at the same time.
const COPIES: u64 = 3;
/// The longest text of a number in a list.
const NUMBER: u64 = 330;

/// Permits the memory for a result.
pub trait Memory: fmt::Debug + Send + Sync {
    /// Returns an error if the query must not use `bytes` more. The caller keeps the value while
    /// it makes the result.
    fn permit(&self, bytes: u64) -> Result<Box<dyn Any + Send>>;
}

#[derive(Debug, Clone)]
pub struct GrowthLimits {
    /// The result of one function for one batch.
    pub step_bytes: usize,
    pub memory: Arc<dyn Memory>,
}

impl GrowthLimits {
    /// Puts the limits into a session.
    pub fn apply(&self, ctx: &SessionContext) -> Result<()> {
        let state = ctx.state_ref();
        let mut state = state.write();
        // The planner calculates the arguments of a table function before the analyzer runs.
        let functions: Vec<_> = state.scalar_functions().values().cloned().collect();
        for function in functions {
            if let Some(limited) = self.limit(&function) {
                state.register_udf(limited)?;
            }
        }
        state.register_function_rewrite(Arc::new(self.clone()))
    }

    fn limit(&self, function: &Arc<ScalarUDF>) -> Option<Arc<ScalarUDF>> {
        if function.inner().as_any().is::<Limited>() {
            return None;
        }
        Some(Arc::new(ScalarUDF::new_from_impl(Limited {
            growth: growth(function.name())?,
            inner: Arc::clone(function),
            limits: self.clone(),
        })))
    }

    fn rewrite_one(&self, expr: Expr) -> Transformed<Expr> {
        match expr {
            Expr::ScalarFunction(ScalarFunction { func, args }) => match self.limit(&func) {
                Some(func) => Transformed::yes(Expr::ScalarFunction(ScalarFunction { func, args })),
                None => Transformed::no(Expr::ScalarFunction(ScalarFunction { func, args })),
            },
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::StringConcat,
                right,
            }) => {
                // `a || b || c` is one call with three arguments: the planner is slow for deep
                // calls, and each call makes a copy.
                let mut args = Vec::new();
                for side in [*left, *right] {
                    match side {
                        Expr::ScalarFunction(call) if call.func.name() == CONCAT => {
                            args.extend(call.args);
                        }
                        side => args.push(side),
                    }
                }
                let func = Arc::new(ScalarUDF::new_from_impl(ConcatOperator::default()));
                let func = self.limit(&func).expect("the operator is in the list");
                Transformed::yes(Expr::ScalarFunction(ScalarFunction { func, args }))
            }
            expr => Transformed::no(expr),
        }
    }
}

impl FunctionRewrite for GrowthLimits {
    fn name(&self) -> &str {
        "growth_limits"
    }

    fn rewrite(&self, expr: Expr, _: &DFSchema, _: &ConfigOptions) -> Result<Transformed<Expr>> {
        Ok(self.rewrite_one(expr))
    }
}

/// How the size of a result depends on the arguments.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Growth {
    /// The sum of the arguments.
    Sum,
    /// The first argument, this number of times.
    Times(u64),
    /// The first argument, as often as the second one tells.
    Repeat,
    /// As many characters as the second argument tells.
    Pad,
    /// The third argument replaces each occurrence of the second one.
    Replace,
    RegexReplace,
    RegexMatch,
    /// The first argument is between each two of the others.
    Separator,
    ListToText,
    Series,
    Resize,
    ReplaceElement,
    Format,
}

fn growth(function: &str) -> Option<Growth> {
    Some(match function {
        CONCAT | "concat" | "overlay" | "make_array" | "array_concat" | "array_append"
        | "array_prepend" | "map" | "struct" | "named_struct" => Growth::Sum,
        // Hexadecimal digits.
        "encode" => Growth::Times(2),
        // One element for each character.
        "string_to_array" => Growth::Times(8),
        "repeat" | "array_repeat" => Growth::Repeat,
        "lpad" | "rpad" => Growth::Pad,
        "replace" => Growth::Replace,
        "regexp_replace" => Growth::RegexReplace,
        "regexp_match" => Growth::RegexMatch,
        "concat_ws" => Growth::Separator,
        "array_to_string" => Growth::ListToText,
        "range" | "generate_series" => Growth::Series,
        "array_resize" => Growth::Resize,
        "array_replace" | "array_replace_n" | "array_replace_all" => Growth::ReplaceElement,
        "to_char" => Growth::Format,
        _ => return None,
    })
}

impl Growth {
    /// An upper limit for the size of the result, for each row.
    fn bound(self, args: &[ArrayRef], rows: usize) -> Result<Vec<u64>> {
        let sizes: Vec<_> = args.iter().map(sizes).collect();
        let size = |arg: usize, row: usize| sizes.get(arg).map_or(0, |sizes| sizes[row]);
        let mut number = Vec::new();
        if matches!(self, Self::Repeat | Self::Pad | Self::Resize)
            && let Some(arg) = args.get(1)
        {
            let numbers = cast(arg, &DataType::Int64)?;
            number = (numbers.as_primitive::<arrow::datatypes::Int64Type>().iter())
                .map(|number| number.map_or(0, |n| u64::try_from(n).unwrap_or(0)))
                .collect();
        }
        let number = |row: usize| number.get(row).copied().unwrap_or(0);
        if self == Self::Series {
            return series(args, rows);
        }
        let bound = |row: usize| {
            let first = size(0, row);
            let more = match self {
                Self::Sum => (1..args.len()).fold(0, |sum: u64, arg| {
                    sum.saturating_add(size(arg, row)).saturating_add(4)
                }),
                Self::Times(times) => first.saturating_mul(times),
                Self::Repeat => first.saturating_mul(number(row)),
                Self::Pad => number(row).saturating_mul(4),
                Self::Replace => match size(1, row) {
                    0 => first.saturating_add(1).saturating_mul(size(2, row)),
                    from => (first / from).saturating_mul(size(2, row)),
                },
                // A reference to a group has two characters or more. The groups with the same
                // number do not overlap between two matches.
                Self::RegexReplace => {
                    let new = size(2, row);
                    let groups = first.saturating_mul(new / 2);
                    groups.saturating_add(first.saturating_add(1).saturating_mul(new))
                }
                Self::RegexMatch => first.saturating_mul(size(1, row) / 2 + 1),
                Self::Separator => (1..args.len()).fold(0, |sum: u64, arg| {
                    sum.saturating_add(size(arg, row)).saturating_add(first)
                }),
                // Each element has at least 4 bytes in `sizes`.
                Self::ListToText => {
                    let element = size(1, row).saturating_add(size(2, row)).max(1);
                    (first / 4).saturating_mul(element.saturating_add(NUMBER))
                }
                Self::Resize => number(row).saturating_mul(size(2, row).max(16)),
                Self::ReplaceElement => (first / 4).saturating_mul(size(2, row)),
                Self::Format => size(1, row).saturating_mul(32),
                Self::Series => 0,
            };
            // `Repeat` with 0 has no copy of the first argument.
            let once = if self == Self::Repeat { 0 } else { first };
            more.saturating_add(once).saturating_add(16)
        };
        Ok((0..rows).map(bound).collect())
    }
}

/// The size of a series of numbers or times.
fn series(args: &[ArrayRef], rows: usize) -> Result<Vec<u64>> {
    if args.iter().any(|arg| arg.data_type().is_null()) {
        return Ok(vec![16; rows]);
    }
    let time = args.iter().any(|arg| arg.data_type().is_temporal());
    let numbers = |arg: &ArrayRef| -> Result<Int64Array> {
        let arg = match time {
            true => cast(arg, &DataType::Timestamp(TimeUnit::Microsecond, None))?,
            false => Arc::clone(arg),
        };
        let numbers = cast(&arg, &DataType::Int64)?;
        Ok(numbers.as_primitive().clone())
    };
    let (start, stop, step) = match args {
        [stop] => (None, numbers(stop)?, None),
        [start, stop] => (Some(numbers(start)?), numbers(stop)?, None),
        [start, stop, step, ..] => (Some(numbers(start)?), numbers(stop)?, Some(step)),
        [] => return Ok(vec![16; rows]),
    };
    let interval = DataType::Interval(IntervalUnit::MonthDayNano);
    let step: Vec<u128> = match step {
        None => vec![1; rows],
        Some(step) if time => {
            let step = cast(step, &interval)?;
            let step: &IntervalMonthDayNanoArray = step.as_primitive();
            let steps = step.iter().map(|step| {
                step.map_or(u128::MAX, |step| {
                    let parts = [
                        i128::from(step.months) * 28 * 86_400_000_000,
                        i128::from(step.days) * 86_400_000_000,
                        i128::from(step.nanoseconds) / 1000,
                    ];
                    // Parts with different signs can give any small step.
                    let same = parts.iter().all(|p| *p >= 0) || parts.iter().all(|p| *p <= 0);
                    let sum = parts.iter().sum::<i128>().unsigned_abs();
                    if same { sum.max(1) } else { 1 }
                })
            });
            steps.collect()
        }
        Some(step) => {
            let step = cast(step, &DataType::Int64)?;
            let step: &Int64Array = step.as_primitive();
            let steps = step.iter().map(|step| {
                // The function refuses the step 0.
                step.map_or(u128::MAX, |step| u128::from(step.unsigned_abs()).max(1))
            });
            steps.collect()
        }
    };
    let value = |numbers: &Int64Array, row| numbers.is_valid(row).then(|| numbers.value(row));
    let size = |row: usize| {
        let start = start.as_ref().map_or(Some(0), |start| value(start, row));
        let (Some(start), Some(stop)) = (start, value(&stop, row)) else {
            return 16;
        };
        let range = (i128::from(stop) - i128::from(start)).unsigned_abs();
        let count = range / step[row] + 1;
        u64::try_from(count.saturating_mul(8)).unwrap_or(u64::MAX)
    };
    Ok((0..rows).map(size).collect())
}

/// The bytes of each value, as if no two values had the same memory.
fn sizes(array: &ArrayRef) -> Vec<u64> {
    fn list<O: OffsetSizeTrait>(offsets: &[O], values: &ArrayRef) -> Vec<u64> {
        let sums = sums(values);
        let sum = |offsets: &[O]| sums[offsets[1].as_usize()] - sums[offsets[0].as_usize()];
        offsets.windows(2).map(sum).collect()
    }
    /// The sum of the elements before each position. Each element needs 4 bytes for its position.
    fn sums(values: &ArrayRef) -> Vec<u64> {
        let mut sums = vec![0_u64];
        for size in sizes(values) {
            sums.push(sums[sums.len() - 1].saturating_add(size.max(4)));
        }
        sums
    }
    fn lengths<O: OffsetSizeTrait>(offsets: &[O]) -> Vec<u64> {
        let length = |o: &[O]| (o[1].as_usize() - o[0].as_usize()) as u64;
        offsets.windows(2).map(length).collect()
    }
    fn views(views: &[u128]) -> Vec<u64> {
        // The first 4 bytes are the length.
        views.iter().map(|v| u64::from(*v as u32)).collect()
    }
    let rows = array.len();
    match array.data_type() {
        DataType::Null => vec![0; rows],
        DataType::Utf8 => lengths(array.as_string::<i32>().value_offsets()),
        DataType::LargeUtf8 => lengths(array.as_string::<i64>().value_offsets()),
        DataType::Binary => lengths(array.as_binary::<i32>().value_offsets()),
        DataType::LargeBinary => lengths(array.as_binary::<i64>().value_offsets()),
        DataType::Utf8View => views(array.as_string_view().views()),
        DataType::BinaryView => views(array.as_binary_view().views()),
        DataType::FixedSizeBinary(size) => vec![*size as u64; rows],
        DataType::List(_) => {
            let array = array.as_list::<i32>();
            list(array.value_offsets(), array.values())
        }
        DataType::LargeList(_) => {
            let array = array.as_list::<i64>();
            list(array.value_offsets(), array.values())
        }
        DataType::Map(..) => {
            let array = array.as_map();
            let entries: ArrayRef = Arc::new(array.entries().clone());
            list(array.value_offsets(), &entries)
        }
        DataType::FixedSizeList(_, size) => {
            let sums = sums(array.as_fixed_size_list().values());
            let size = *size as usize;
            (0..rows)
                .map(|row| sums[(row + 1) * size] - sums[row * size])
                .collect()
        }
        DataType::Struct(_) => {
            let mut total = vec![0_u64; rows];
            for column in array.as_struct().columns() {
                for (total, size) in total.iter_mut().zip(sizes(column)) {
                    *total = total.saturating_add(size);
                }
            }
            total
        }
        DataType::Dictionary(..) => {
            let array = array.as_any_dictionary();
            let values = sizes(array.values());
            if values.is_empty() {
                return vec![0; rows];
            }
            let keys = array.normalized_keys();
            keys.into_iter().map(|key| values[key]).collect()
        }
        other => match other.primitive_width() {
            Some(width) => vec![width as u64; rows],
            None if *other == DataType::Boolean => vec![1; rows],
            // An unusual type: each value counts as the full array.
            None => vec![array.get_array_memory_size() as u64; rows],
        },
    }
}

/// A function with a limit for its result.
#[derive(Debug)]
struct Limited {
    inner: Arc<ScalarUDF>,
    growth: Growth,
    limits: GrowthLimits,
}

// All functions of a query have the same limits.
impl PartialEq for Limited {
    fn eq(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
}

impl Eq for Limited {}

impl Hash for Limited {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.inner.hash(state);
    }
}

impl Limited {
    fn too_large(&self, what: &str, limit: usize) -> DataFusionError {
        let name = match self.inner.name() {
            CONCAT => "operator ||".to_owned(),
            name => format!("function {name}"),
        };
        DataFusionError::ResourcesExhausted(format!(
            "the {name} makes {what} with more than {limit} bytes"
        ))
    }

    /// Runs the function, and tests the size of its result.
    fn part(&self, args: ScalarFunctionArgs, bound: u64) -> Result<(ColumnarValue, u64)> {
        let _permit = (self.limits.memory).permit(bound.saturating_mul(COPIES))?;
        let result = self.inner.invoke_with_args(args)?;
        let size = match &result {
            ColumnarValue::Array(array) => sizes(array).into_iter().fold(0, u64::saturating_add),
            ColumnarValue::Scalar(value) => sizes(&value.to_array()?)[0],
        };
        Ok((result, size))
    }

    fn invoke(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let step = self.limits.step_bytes as u64;
        if (args.args.iter()).all(|arg| matches!(arg, ColumnarValue::Scalar(_))) {
            let limit = self.limits.step_bytes / BATCH;
            let too_large = || self.too_large("a constant", limit);
            let bound = self.growth.bound(&arrays(&args.args, 1)?, 1)?[0];
            if bound > step {
                return Err(too_large());
            }
            // Some functions make an array from constants.
            let args = ScalarFunctionArgs {
                number_rows: 1,
                ..args
            };
            let (result, size) = self.part(args, bound)?;
            if size > limit as u64 {
                return Err(too_large());
            }
            return Ok(match result {
                ColumnarValue::Array(array) => ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::try_from_array(&array, 0)?,
                ),
                scalar => scalar,
            });
        }
        let too_large = || self.too_large("a result for one batch of rows", step as usize);
        let bounds = self.growth.bound(&arrays(&args.args, rows)?, rows)?;
        if bounds.iter().any(|bound| *bound > step) {
            return Err(too_large());
        }
        // No overflow: each value is at most the limit of a step.
        let bound: u64 = bounds.iter().sum();
        if bound <= step {
            return Ok(self.part(args, bound)?.0);
        }
        let (mut parts, mut total, mut start) = (Vec::new(), 0, 0);
        while start < rows {
            let (mut end, mut bound) = (start + 1, bounds[start]);
            while end < rows && bound + bounds[end] <= PART {
                bound += bounds[end];
                end += 1;
            }
            let slice = |arg: &ColumnarValue| match arg {
                ColumnarValue::Array(array) => {
                    ColumnarValue::Array(array.slice(start, end - start))
                }
                scalar => scalar.clone(),
            };
            let part = ScalarFunctionArgs {
                args: args.args.iter().map(slice).collect(),
                arg_fields: args.arg_fields.clone(),
                number_rows: end - start,
                return_field: Arc::clone(&args.return_field),
                config_options: Arc::clone(&args.config_options),
            };
            let (part, size) = self.part(part, bound)?;
            total += size;
            if total > step {
                return Err(too_large());
            }
            parts.push(part.into_array(end - start)?);
            start = end;
        }
        let _permit = self.limits.memory.permit(total)?;
        let parts: Vec<_> = parts.iter().map(AsRef::as_ref).collect();
        Ok(ColumnarValue::Array(concat(&parts)?))
    }
}

/// The arguments with one value for each row. The size of a constant counts for each row, but
/// this makes no copy of it.
fn arrays(args: &[ColumnarValue], rows: usize) -> Result<Vec<ArrayRef>> {
    let array = |arg: &ColumnarValue| match arg {
        ColumnarValue::Array(array) => Ok(Arc::clone(array)),
        ColumnarValue::Scalar(value) => {
            let keys = arrow::array::Int32Array::from(vec![0; rows]);
            let values = value.to_array()?;
            // A cast of a dictionary makes a copy. It occurs only for numbers.
            match value.data_type().primitive_width() {
                Some(_) => value.to_array_of_size(rows),
                None => Ok(Arc::new(arrow::array::DictionaryArray::new(keys, values)) as ArrayRef),
            }
        }
    };
    args.iter().map(array).collect()
}

impl ScalarUDFImpl for Limited {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        self.inner.schema_name(args)
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn with_updated_config(&self, config: &ConfigOptions) -> Option<ScalarUDF> {
        let inner = self.inner.inner().with_updated_config(config)?;
        Some(ScalarUDF::new_from_impl(Self {
            inner: Arc::new(inner),
            growth: self.growth,
            limits: self.limits.clone(),
        }))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.invoke(args)
    }

    fn simplify(&self, args: Vec<Expr>, info: &dyn SimplifyInfo) -> Result<ExprSimplifyResult> {
        Ok(match self.inner.simplify(args, info)? {
            // The new expression can have the function without its limit.
            ExprSimplifyResult::Simplified(expr) => ExprSimplifyResult::Simplified(
                expr.transform_up(|expr| Ok(self.limits.rewrite_one(expr)))?
                    .data,
            ),
            original => original,
        })
    }

    fn short_circuits(&self) -> bool {
        self.inner.short_circuits()
    }

    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        self.inner.conditional_arguments(args)
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        self.inner.evaluate_bounds(input)
    }

    fn propagate_constraints(
        &self,
        interval: &Interval,
        inputs: &[&Interval],
    ) -> Result<Option<Vec<Interval>>> {
        self.inner.propagate_constraints(interval, inputs)
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        self.inner.output_ordering(inputs)
    }

    fn preserves_lex_ordering(&self, inputs: &[ExprProperties]) -> Result<bool> {
        self.inner.preserves_lex_ordering(inputs)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

const CONCAT: &str = "string_concat_operator";

/// The operator `||` for texts. The function `concat` is different: it ignores NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ConcatOperator {
    signature: Signature,
}

impl Default for ConcatOperator {
    fn default() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ConcatOperator {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        CONCAT
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(vec![self.return_type(types)?; types.len()])
    }

    /// The type of `((a || b) || c) || d`.
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        let [first, others @ ..] = types else {
            return plan_err!("the operator || needs two values");
        };
        others.iter().try_fold(first.clone(), |left, right| {
            BinaryTypeCoercer::new(&left, &Operator::StringConcat, right).get_result_type()
        })
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        let types: Vec<_> = (args.arg_fields.iter())
            .map(|field| field.data_type().clone())
            .collect();
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        let result = self.return_type(&types)?;
        Ok(Arc::new(Field::new(self.name(), result, nullable)))
    }

    /// Uses the functions of the library, thus the result is the same as without the limit.
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let columns = (args.args.iter())
            .map(|arg| arg.to_array(args.number_rows))
            .collect::<Result<Vec<_>>>()?;
        if columns.iter().all(|c| *c.data_type() == DataType::Utf8) {
            let texts: Vec<_> = columns.iter().map(|c| c.as_string::<i32>()).collect();
            let result = concat_elements_utf8_many(&texts)?;
            return Ok(ColumnarValue::Array(Arc::new(result)));
        }
        let (first, others) = columns
            .split_first()
            .expect("the planner checks the number");
        let result = (others.iter()).try_fold(Arc::clone(first), |left, right| {
            let field = |name, array: &ArrayRef| Field::new(name, array.data_type().clone(), true);
            let schema = Schema::new(vec![field("l", &left), field("r", right)]);
            let batch = RecordBatch::try_new(Arc::new(schema), vec![left, Arc::clone(right)])?;
            let column = |name, i| Arc::new(Column::new(name, i));
            let (left, right) = (column("l", 0), column("r", 1));
            PhysicalBinaryExpr::new(left, Operator::StringConcat, right)
                .evaluate(&batch)?
                .into_array(args.number_rows)
        })?;
        Ok(ColumnarValue::Array(result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::util::pretty::pretty_format_batches;
    use std::sync::Mutex;

    /// Remembers what the functions asked for.
    #[derive(Debug, Default)]
    struct Asked(Mutex<Vec<u64>>);

    impl Memory for Asked {
        fn permit(&self, bytes: u64) -> Result<Box<dyn Any + Send>> {
            self.0.lock().unwrap().push(bytes);
            Ok(Box::new(()))
        }
    }

    const STEP: usize = 32 << 20;

    fn session() -> (SessionContext, Arc<Asked>) {
        let (ctx, asked) = (SessionContext::new(), Arc::new(Asked::default()));
        let limits = GrowthLimits {
            step_bytes: STEP,
            memory: Arc::clone(&asked) as _,
        };
        limits.apply(&ctx).unwrap();
        (ctx, asked)
    }

    async fn run(ctx: &SessionContext, query: &str) -> Result<String> {
        let batches = ctx.sql(query).await?.collect().await?;
        Ok(pretty_format_batches(&batches)?.to_string())
    }

    const ROWS: &str = "(SELECT value v, 'a' || value t, CASE WHEN value % 3 = 0 THEN NULL \
                        ELSE 'ä,' || value END n, [value, value + 1] l \
                        FROM generate_series(1, 20))";

    /// Each function gives the same rows, names, and types as without the limit.
    #[tokio::test]
    async fn a_small_result_is_the_same() {
        let (limited, asked) = session();
        let plain = SessionContext::new();
        for expression in [
            "t || n",
            "n || v",
            "t || n || v || 'x'",
            "v || (t || n) || (t || v)",
            "arrow_cast(t, 'Utf8View') || n || v || t",
            "arrow_cast(t, 'LargeUtf8') || n || arrow_cast(t, 'Utf8View') || v",
            "arrow_cast(t, 'Dictionary(Int32, Utf8)') || n || t",
            "t || NULL::text || t",
            "'x' || NULL || t",
            "l || v",
            "l || l",
            "v || l",
            "concat(t, n, 'c')",
            "concat('a', 'b', t, '')",
            "concat_ws('-', t, n, 'c')",
            "overlay(t placing n from 1)",
            "repeat(n, v)",
            "repeat(t, 0)",
            "repeat('ab', 3)",
            "lpad(n, v, 'ö')",
            "rpad(t, 10)",
            "replace(n, ',', '--')",
            "replace(n, '', t)",
            "regexp_replace(n, '(.)', '\\1\\1', 'g')",
            "regexp_match(n, '(.)(.)')",
            "encode(t::bytea, 'hex')",
            "string_to_array(n, ',')",
            "array_to_string(l, '; ')",
            "array_to_string([1e300, v], n)",
            "array_repeat(n, 3)",
            "list_repeat(l, v)",
            "array_resize(l, v, 7)",
            "array_replace_all(l, 2, 5)",
            "range(v)",
            "generate_series(v, 30, 3)",
            "range(30, v, -4)",
            "generate_series(DATE '2026-01-01', DATE '2026-06-01', INTERVAL '1 month')",
            "generate_series(to_timestamp(1767225600), to_timestamp(1767225600 + v * 3600), \
             INTERVAL '20 minutes')",
            "make_array(t, n)",
            "struct(t, n)",
            "map([t], [v])",
            "to_char(DATE '2026-01-01', '%Y ' || t)",
        ] {
            let query = format!("SELECT {expression} FROM {ROWS} ORDER BY v");
            let before = asked.0.lock().unwrap().len();
            let (with, without) = (run(&limited, &query).await, run(&plain, &query).await);
            assert_eq!(with.unwrap(), without.unwrap(), "{expression}");
            assert!(asked.0.lock().unwrap().len() > before, "{expression}");
        }
        // The same expression in two places is still the same.
        for query in [
            format!("SELECT t || 'x', count(*) FROM {ROWS} GROUP BY t || 'x' ORDER BY t || 'x'"),
            format!("SELECT max(repeat(t, 2)) FROM {ROWS} WHERE t || 'x' LIKE 'a1%'"),
            format!("SELECT max(t || n) OVER (PARTITION BY repeat(t, 2)) m FROM {ROWS} ORDER BY m"),
        ] {
            let (with, without) = (run(&limited, &query).await, run(&plain, &query).await);
            assert_eq!(with.unwrap(), without.unwrap(), "{query}");
        }
    }

    /// `step` has `$` for the column. The name changes at each level.
    fn doubled(start: &str, step: &str, times: usize) -> String {
        (0..times).fold(start.into(), |from, i| {
            let step = step.replace('$', &format!("x{i}"));
            format!("SELECT {step} AS x{} FROM ({from})", i + 1)
        })
    }

    /// Runs a test with the stack of the threads for queries: the planner is recursive.
    fn with_large_stack(test: impl Future<Output = ()> + Send + 'static) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .thread_stack_size(128 << 20)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(runtime.spawn(test)).unwrap();
    }

    #[test]
    fn a_large_result_is_an_error_and_uses_no_memory() {
        with_large_stack(large_results());
    }

    async fn large_results() {
        let (ctx, asked) = session();
        let rows = "FROM generate_series(1, 8192) t(v)";
        let mut queries = Vec::new();
        for expression in [
            "repeat('x', 100000 + v)",
            "repeat('x', 9223372036854775807 - v)",
            "repeat('xxx', 9223372036854775807 - v)",
            "lpad('x', 100000 + v, 'ab')",
            "rpad('x', 100000 + v)",
            "replace(repeat('x', 1000 + v % 2), 'x', repeat('y', 1000))",
            "regexp_replace(repeat('x', 1000 + v % 2), 'x', repeat('y', 1000), 'g')",
            "regexp_replace(repeat('x', 2000 + v % 2), '(.*)', repeat('\\1', 1000))",
            "concat(repeat('x', 3000 + v % 2), repeat('x', 3000 + v % 3))",
            "concat_ws(repeat('x', 3000), v, v, v)",
            "range(1000000 + v)",
            "range(-9223372036854775808, 9223372036854775807 - v)",
            "generate_series(to_timestamp(946684800), to_timestamp(1767225600 + v * 3600), \
             INTERVAL '1 second')",
            "array_repeat(v, 100000)",
            "array_resize([v], 100000, 1)",
            "array_to_string(range(100 + v % 2), repeat('x', 1000))",
            // Constants.
            "repeat('x', 100000)",
            "length(repeat(repeat(repeat('x', 1000), 1000), 1000))",
            "range(1, 9000000000000000000)",
        ] {
            queries.push(format!("SELECT {expression} {rows}"));
        }
        let start = "SELECT 'x' || v AS x0 FROM generate_series(1, 8192) t(v)";
        queries.push(doubled(start, "$ || $", 40));
        queries.push(doubled(start, "concat($, $)", 40));
        queries.push(doubled(start, "encode($::bytea, 'hex')", 40));
        queries.push(doubled(
            "SELECT [v] AS x0 FROM generate_series(1, 8192) t(v)",
            "array_concat($, $)",
            40,
        ));
        for query in queries {
            let start = std::time::Instant::now();
            let short: String = query.chars().take(100).collect();
            let Err(error) = run(&ctx, &query).await else {
                panic!("no error: {short}");
            };
            assert!(
                matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)),
                "{short}: {error}"
            );
            println!("{:?} {short}: {error}", start.elapsed());
        }
        let largest = asked.0.lock().unwrap().iter().copied().max().unwrap();
        assert!(largest <= COPIES * STEP as u64, "{largest}");
    }

    /// `cargo test --profile measure -p taktlog_query the_cost -- --ignored --nocapture`
    #[tokio::test]
    #[ignore = "a measurement"]
    async fn the_cost_for_a_small_result() {
        let (limited, _) = session();
        let plain = SessionContext::new();
        for expression in [
            "t || '-' || t",
            "concat(t, '-', t)",
            "replace(t, '1', '22')",
            "lpad(t, 12, '0')",
        ] {
            let query = format!(
                "SELECT max({expression}) FROM (SELECT value::text t \
                 FROM generate_series(1, 20000000))"
            );
            let mut times = [Vec::new(), Vec::new()];
            for _ in 0..5 {
                for (ctx, times) in [&plain, &limited].iter().zip(&mut times) {
                    let start = std::time::Instant::now();
                    run(ctx, &query).await.unwrap();
                    times.push(start.elapsed());
                }
            }
            times.iter_mut().for_each(|times| times.sort());
            println!(
                "{expression}: {:?}, with limits {:?}",
                times[0][2], times[1][2]
            );
        }
    }

    /// The bound is much larger than the result: the function gets the rows in parts.
    #[tokio::test]
    async fn a_high_estimate_is_not_an_error() {
        let (ctx, asked) = session();
        let query = "SELECT count(DISTINCT r), sum(length(r)) FROM (SELECT \
                     replace(repeat('x', 500) || ',' || v, ',', repeat('y', 100)) r \
                     FROM generate_series(1, 8192) t(v))";
        let expected = "SELECT 8192, sum(600 + length(v::text)) \
                        FROM generate_series(1, 8192) t(v)";
        let rows = |text: String| text.lines().nth(3).unwrap().replace(' ', "");
        let result = run(&ctx, query).await.unwrap();
        assert_eq!(rows(result), rows(run(&ctx, expected).await.unwrap()));
        let asked = asked.0.lock().unwrap();
        assert!(asked.iter().filter(|bytes| **bytes > PART).count() > 10);
    }
}

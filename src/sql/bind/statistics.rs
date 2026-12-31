//! Resolves aggregate functions that are made of others, such as `stddev`, which needs a count and two sums. The shards know
//! only the others.

use super::*;
use crate::sql::functions::{Float, Ordered, Statistic};

/// How the result comes from those of the parts.
#[derive(Clone, Copy)]
pub(super) enum Making {
    /// There is only one part, and it is the result.
    Itself,
    /// The part is a list. The type is that of what the function was called with.
    Json(AggregateName, Option<Type>),
    Call(Pure, Type),
    /// `percent_rank`, of the rank and the number of rows.
    PercentRank,
    /// `cume_dist`, of the number of rows up to this one and of all.
    CumeDist,
}

/// An aggregate, and the type of its argument.
pub(super) type Part = (Aggregate, Option<Type>);

fn part(kind: AggregateKind, arg: Expr, arg_ty: Type, ty: Type) -> Part {
    let aggregate = Aggregate {
        kind,
        arg: Some(arg),
        distinct: false,
        listing: None,
        ty,
    };
    (aggregate, Some(arg_ty))
}

fn sum(of: Expr) -> Part {
    part(AggregateKind::Sum, of, Type::Numeric, Type::Numeric)
}

fn product(a: &Expr, b: &Expr) -> Expr {
    let (a, b) = (a.clone().into(), b.clone().into());
    Expr::Arith(ArithOp::Multiply, a, b, Type::Numeric)
}

fn float(function: Float, of: &Expr) -> Expr {
    Expr::Call(Function::Pure(Pure::Float(function)), vec![of.clone()])
}

impl Making {
    pub fn make(self, parts: Vec<Typed>) -> Typed {
        let mut exprs = parts.iter().map(|part| part.expr.clone());
        let mut next = || exprs.next().expect("there are as many as it needs");
        let to_float = |e: Expr| cast(e, Type::Int8, Type::Double);
        let ratio = |a, b| {
            let (a, b) = (Box::new(to_float(a)), Box::new(to_float(b)));
            Expr::Arith(ArithOp::Divide, a, b, Type::Double)
        };
        match self {
            Self::Itself => parts.into_iter().next().expect("there is one part"),
            Self::Json(name, ty) => {
                let element = parts[0].ty.and_then(Type::element).unwrap_or(Type::Text);
                let json_of = match name {
                    AggregateName::JsonObjectAgg(_) => JsonForm::Members,
                    // Rows and arrays are on lines of their own in Postgres.
                    _ => match ty {
                        Some(ty) if element == Type::Json && ty != Type::Json => JsonForm::Rows,
                        _ => JsonForm::Array,
                    },
                };
                // Its values are only made JSON here, so that DISTINCT and ORDER BY compare them as they are.
                let list = match element {
                    Type::Json => next(),
                    ty => Expr::Call(Function::ToJsons(ty), vec![next()]),
                };
                let json = Expr::Call(Function::JsonOfList(json_of), vec![list]);
                as_json(json, name.name())
            }
            Self::Call(function, ty) => {
                Typed::new(Expr::Call(Function::Pure(function), exprs.collect()), ty)
            }
            Self::PercentRank => {
                let less = |e| {
                    let one = Expr::Const(Value::Int(1)).into();
                    Expr::Arith(ArithOp::Subtract, Box::new(e), one, Type::Int8)
                };
                let (rank, count) = (next(), next());
                let one = Expr::Const(Value::Int(1)).into();
                let is_alone = Expr::Compare(CompareOp::LessOrEqual, count.clone().into(), one);
                let zero = Expr::Const(Value::Double(Double(0.0)));
                let ratio = ratio(less(rank), less(count));
                Typed::new(
                    Expr::Case(vec![(is_alone, zero)], ratio.into()),
                    Type::Double,
                )
            }
            Self::CumeDist => {
                let count = next();
                Typed::new(ratio(count, next()), Type::Double)
            }
        }
    }
}

impl Binder<'_> {
    /// Resolves an aggregate function to those that the shards know.
    pub(super) fn parts_of(
        &mut self,
        name: AggregateName,
        call: AggregateCall,
    ) -> Result<(Vec<Part>, Making), SqlError> {
        match name {
            AggregateName::Statistic(name, statistic) if statistic.is_of_pairs() => {
                self.statistic_of_pairs(name, statistic, call)
            }
            AggregateName::Statistic(_, statistic) => self.statistic_of_one(name, statistic, call),
            AggregateName::Bits(op) => {
                let (list, ty) = self.list_of(name, call)?;
                let ty = ty.expect("it was checked");
                Ok((vec![(list, Some(ty))], Making::Call(Pure::Bits(op), ty)))
            }
            AggregateName::JsonAgg(_) | AggregateName::JsonObjectAgg(_) => {
                let (list, ty) = self.list_of(name, call)?;
                Ok((vec![(list, ty)], Making::Json(name, ty)))
            }
            _ => Ok((vec![self.aggregate_of(name, call)?], Making::Itself)),
        }
    }

    fn statistic_of_one(
        &mut self,
        name: AggregateName,
        statistic: Statistic,
        call: AggregateCall,
    ) -> Result<(Vec<Part>, Making), SqlError> {
        let result = |ty: Type| match ty.is_float() {
            true => Type::Double,
            false => Type::Numeric,
        };
        if !call.distinct {
            let count = AggregateName::Of(AggregateKind::Count);
            let (count, ty) = self.aggregate_of(count, call)?;
            let (Some(arg), Some(ty)) = (&count.arg, ty.filter(|ty| ty.is_number())) else {
                return Err(no_aggregate(name, &[ty]));
            };
            // The parts must be about the same numbers.
            if !arg.has(Expr::is_random) {
                let mut special = None;
                let n = match ty.is_float() {
                    true => {
                        let n = cast(arg.clone(), ty, Type::Double);
                        let is_special = float(Float::IsSpecial, &n);
                        special =
                            Some(part(AggregateKind::Max, is_special, Type::Bool, Type::Bool));
                        float(Float::Exact, &n)
                    }
                    false => cast(arg.clone(), ty, Type::Numeric),
                };
                let mut parts = vec![(count, Some(ty)), sum(n.clone()), sum(product(&n, &n))];
                parts.extend(special);
                let making = Making::Call(Pure::OfSums(statistic), result(ty));
                return Ok((parts, making));
            }
        }
        let (list, ty) = self.list_of(name, call)?;
        let making = Making::Call(Pure::OfList(statistic), result(ty.expect("it was checked")));
        Ok((vec![(list, ty)], making))
    }

    fn statistic_of_pairs(
        &mut self,
        name: &'static str,
        statistic: Statistic,
        call: AggregateCall,
    ) -> Result<(Vec<Part>, Making), SqlError> {
        let mut args = Vec::new();
        for arg in call.args {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = arg else {
                return Err(no_function_of(name, &[]));
            };
            args.push(self.bind(e)?);
        }
        let types: Vec<_> = args.iter().map(|e| e.ty).collect();
        let is_number = |ty: &Option<Type>| ty.is_none_or(Type::is_number);
        let Ok([y, x]) = <[Typed; 2]>::try_from(args) else {
            return Err(no_function_of(name, &types));
        };
        if !types.iter().all(is_number) {
            return Err(no_function_of(name, &types));
        }
        if call.distinct || !call.order.is_empty() {
            let what = format!("DISTINCT or ORDER BY in {name}");
            return Err(SqlError::unsupported(what));
        }
        let y = self.convert(y, Type::Double, false)?;
        let x = self.convert(x, Type::Double, false)?;
        if y.has(Expr::is_random) || x.has(Expr::is_random) {
            let what = format!("a random number in {name}");
            return Err(SqlError::unsupported(what));
        }
        let is_there = |e: &Expr| Expr::Not(Expr::IsNull(e.clone().into()).into());
        let mut counts = Expr::And(is_there(&y).into(), is_there(&x).into());
        if let Some(filter) = call.filter {
            let filter = self.bind_condition(filter, "FILTER")?;
            // Each part would have its own.
            if filter.has(Expr::is_random) {
                let what = format!("a random number in the FILTER of {name}");
                return Err(SqlError::unsupported(what));
            }
            counts = Expr::And(filter.into(), counts.into());
        }
        let where_both = |e: Expr| {
            let null = Expr::Const(Value::Null).into();
            Expr::Case(vec![(counts.clone(), e)], null)
        };
        let count = part(
            AggregateKind::Count,
            where_both(y.clone()),
            Type::Double,
            Type::Int8,
        );
        if statistic == Statistic::Pairs {
            return Ok((vec![count], Making::Itself));
        }
        let special = [&y, &x].map(|e| float(Float::Special, e));
        let (y, x) = (float(Float::Exact, &y), float(Float::Exact, &x));
        let mut parts = vec![count];
        let sums = [
            y.clone(),
            x.clone(),
            product(&y, &y),
            product(&x, &x),
            product(&y, &x),
        ];
        parts.extend(sums.map(|e| sum(where_both(e))));
        // Each number has its own, because an infinite `y` doesn't matter to `regr_avgx`.
        // The smallest and the largest one say which there are. A window can move on with these, but not with a sum.
        for e in special.map(where_both) {
            parts.extend(
                [AggregateKind::Min, AggregateKind::Max]
                    .map(|kind| part(kind, e.clone(), Type::Double, Type::Double)),
            );
        }
        Ok((parts, Making::Call(Pure::OfSums(statistic), Type::Double)))
    }

    /// Resolves a function with `WITHIN GROUP`, such as `percentile_cont(0.5) WITHIN GROUP (ORDER BY amount)`.
    pub(super) fn bind_ordered(
        &mut self,
        function: &ast::Function,
        args: &[FunctionArg],
    ) -> Result<Typed, SqlError> {
        let name = function_name(&function.name).unwrap_or_default();
        let unsupported = || SqlError::unsupported(format!("the call {function}"));
        let ordered = Ordered::named(&name).ok_or_else(unsupported)?;
        if function.over.is_some() {
            let message = format!("OVER is not supported for ordered-set aggregate {name}");
            return Err(SqlError::new(code::UNSUPPORTED, message));
        }
        let mut direct = Vec::new();
        for arg in args {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = arg else {
                return Err(unsupported());
            };
            // It is the same for the whole group, so it may only use what that has.
            direct.push(self.bind(e)?);
        }
        let types: Vec<_> = direct.iter().map(|e| e.ty).collect();
        let [by] = &function.within_group[..] else {
            return Err(unsupported());
        };
        if direct.len() != usize::from(ordered != Ordered::Mode) {
            return Err(no_function_of(ordered.name(), &types));
        }
        let place = match direct.pop() {
            None => None,
            Some(place) => {
                let of_many = place.ty.is_some_and(|ty| ty.element().is_some());
                let ty = if of_many {
                    array_of(Type::Double)?
                } else {
                    Type::Double
                };
                let place = match (of_many, place.ty) {
                    (true, _) => self.cast(place, ty)?,
                    _ => self.convert(place, ty, false)?,
                };
                Some((place, of_many))
            }
        };
        let arg = FunctionArg::Unnamed(FunctionArgExpr::Expr(by.expr.clone()));
        let call = AggregateCall {
            args: &[arg],
            distinct: false,
            order: std::slice::from_ref(by),
            filter: function.filter.as_deref(),
        };
        let list = self.bind_aggregate(AggregateName::Ordered(ordered), call)?;
        let element = list.ty.and_then(Type::element).unwrap_or(Type::Text);
        let (mut args, mut ty) = (vec![list.expr], element);
        if let Some((place, of_many)) = place {
            args.push(place);
            if of_many {
                ty = array_of(element)?;
            }
        }
        let call = Expr::Call(Function::Pure(Pure::Ordered(ordered)), args);
        Ok(Typed::new(call, ty))
    }
}

pub(super) fn no_function_of(name: &str, types: &[Option<Type>]) -> SqlError {
    let types: Vec<_> = types.iter().map(|ty| type_name(*ty)).collect();
    let message = format!("function {name}({}) does not exist", types.join(", "));
    SqlError::new(code::NO_FUNCTION, message)
}

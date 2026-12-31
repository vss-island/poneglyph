//! Resolves window functions, such as `sum(amount) OVER (PARTITION BY account ORDER BY day)`.

use super::statistics::{Making, no_function_of};
use super::*;

/// In the expressions of a query, the columns from this one on are the results of its window functions.
pub(crate) const FIRST_WINDOW: usize = usize::MAX / 2;

/// A call of a window function. `E` is how it finds the values that it needs from a row.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct WindowCall<E> {
    pub function: WindowFunction,
    pub args: Vec<E>,
    /// The type of the result.
    pub ty: Type,
    pub window: Window<E>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WindowFunction {
    RowNumber,
    Rank,
    DenseRank,
    /// The argument is the number of parts.
    Ntile,
    /// The arguments of these two are the value, how many rows away it is, and what to return if there is no such row.
    Lag,
    Lead,
    FirstValue,
    LastValue,
    /// The arguments are the value and the number of the row in the frame.
    NthValue,
    /// Without an argument, it counts the rows.
    Aggregate(AggregateKind),
}

/// What is in the parentheses after `OVER`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Window<E> {
    pub partition: Vec<E>,
    pub order: Vec<WindowOrder<E>>,
    pub frame: Frame<E>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct WindowOrder<E> {
    pub by: E,
    pub descending: bool,
    pub nulls_first: bool,
}

/// Which rows around the current one a function sees.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Frame<E> {
    pub units: Units,
    pub start: Bound<E>,
    pub end: Bound<E>,
}

/// What a frame counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Units {
    Rows,
    /// How far the value of `ORDER BY` is away.
    Range,
    /// Rows that are the same for `ORDER BY` count once.
    Groups,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Bound<E> {
    /// The first row of the partition.
    First,
    Preceding(E),
    /// Except for `ROWS`, that includes all rows that are the same for `ORDER BY`.
    Current,
    Following(E),
    /// The last row of the partition.
    Last,
}

impl<E> Bound<E> {
    fn value(&self) -> Option<&E> {
        match self {
            Self::Preceding(e) | Self::Following(e) => Some(e),
            Self::First | Self::Current | Self::Last => None,
        }
    }

    fn map<T>(self, f: &mut impl FnMut(E) -> T) -> Bound<T> {
        match self {
            Self::First => Bound::First,
            Self::Preceding(e) => Bound::Preceding(f(e)),
            Self::Current => Bound::Current,
            Self::Following(e) => Bound::Following(f(e)),
            Self::Last => Bound::Last,
        }
    }
}

impl<E> WindowCall<E> {
    /// Changes everything that it needs from a row.
    pub fn map<T>(self, f: &mut impl FnMut(E) -> T) -> WindowCall<T> {
        let window = self.window;
        let order = window.order.into_iter();
        WindowCall {
            function: self.function,
            args: self.args.into_iter().map(&mut *f).collect(),
            ty: self.ty,
            window: Window {
                partition: window.partition.into_iter().map(&mut *f).collect(),
                order: order
                    .map(|o| WindowOrder {
                        by: f(o.by),
                        descending: o.descending,
                        nulls_first: o.nulls_first,
                    })
                    .collect(),
                frame: Frame {
                    units: window.frame.units,
                    start: window.frame.start.map(f),
                    end: window.frame.end.map(f),
                },
            },
        }
    }
}

impl WindowCall<Typed> {
    /// Whether one can stand for the other.
    fn is_identical(&self, other: &Self) -> bool {
        let exprs = |call: &Self| {
            let mut exprs = Vec::new();
            call.clone().map(&mut |e| exprs.push(e));
            exprs
        };
        let (a, b) = (exprs(self), exprs(other));
        self == other
            && a.iter().zip(&b).all(|(a, b)| a.is_identical(b))
            && !a.iter().any(|e| e.expr.has(Expr::is_random))
    }
}

/// The functions that only exist with `OVER`.
fn window_function(name: &str) -> Option<WindowFunction> {
    Some(match name {
        "row_number" => WindowFunction::RowNumber,
        "rank" => WindowFunction::Rank,
        "dense_rank" => WindowFunction::DenseRank,
        "ntile" => WindowFunction::Ntile,
        "lag" => WindowFunction::Lag,
        "lead" => WindowFunction::Lead,
        "first_value" => WindowFunction::FirstValue,
        "last_value" => WindowFunction::LastValue,
        "nth_value" => WindowFunction::NthValue,
        _ => return None,
    })
}

pub(super) fn is_window_function(name: &str) -> bool {
    window_function(name).is_some() || matches!(name, "percent_rank" | "cume_dist")
}

/// If a function is made of several others, each would have random numbers of its own, and so other rows.
fn check_fixed(window: &Window<Typed>, name: &str) -> Result<(), SqlError> {
    let order = window.order.iter().map(|order| &order.by);
    if window
        .partition
        .iter()
        .chain(order)
        .chain(window.frame.start.value())
        .chain(window.frame.end.value())
        .any(|e| e.expr.has(Expr::is_random))
    {
        let what = format!("{name} with a random number in OVER");
        return Err(SqlError::unsupported(what));
    }
    Ok(())
}

/// Whether the order is descending, and whether nulls come first in it.
pub(crate) fn order_options(o: &ast::OrderByExpr) -> Result<(bool, bool), SqlError> {
    let descending = match &o.options.sort {
        None | Some(ast::OrderBySort::Asc) => false,
        Some(ast::OrderBySort::Desc) => true,
        Some(_) => return Err(SqlError::unsupported(o)),
    };
    if o.with_fill.is_some() {
        return Err(SqlError::unsupported(o));
    }
    Ok((descending, o.options.nulls_first.unwrap_or(descending)))
}

fn wrong_window(message: impl Into<String>) -> SqlError {
    SqlError::new(code::WINDOWING, message.into())
}

impl Binder<'_> {
    /// Learns what the `WINDOW` clause defines.
    pub fn name_windows(&mut self, windows: &[ast::NamedWindowDefinition]) -> Result<(), SqlError> {
        for ast::NamedWindowDefinition(name, window) in windows {
            let name = name_of(name);
            if self.named_windows.iter().any(|(known, _)| *known == name) {
                return Err(wrong_window(format!(
                    "window \"{name}\" is already defined"
                )));
            }
            let ast::NamedWindowExpr::WindowSpec(spec) = window else {
                return Err(SqlError::unsupported(format!("WINDOW {name} AS {window}")));
            };
            let spec = self.complete(spec)?;
            // There may be a mistake in it even if nobody uses it.
            self.bind_window(&spec)?;
            self.named_windows.push((name, spec));
        }
        Ok(())
    }

    fn named_window(&self, name: &Ident) -> Result<&ast::WindowSpec, SqlError> {
        let name = name_of(name);
        let mut known = self.named_windows.iter();
        let known = known.find(|(known, _)| *known == name);
        known.map(|(_, spec)| spec).ok_or_else(|| {
            let message = format!("window \"{name}\" does not exist");
            SqlError::new(code::NO_SETTING, message)
        })
    }

    /// Adds what a window takes from the one that it names.
    fn complete(&self, spec: &ast::WindowSpec) -> Result<ast::WindowSpec, SqlError> {
        let mut spec = spec.clone();
        let Some(name) = spec.window_name.take() else {
            return Ok(spec);
        };
        let base = self.named_window(&name)?;
        let name = name_of(&name);
        if !spec.partition_by.is_empty() {
            let message = format!("cannot override PARTITION BY clause of window \"{name}\"");
            return Err(wrong_window(message));
        }
        if !spec.order_by.is_empty() && !base.order_by.is_empty() {
            let message = format!("cannot override ORDER BY clause of window \"{name}\"");
            return Err(wrong_window(message));
        }
        if base.window_frame.is_some() {
            let message = format!("cannot copy window \"{name}\" because it has a frame clause");
            return Err(wrong_window(message));
        }
        spec.partition_by.clone_from(&base.partition_by);
        if spec.order_by.is_empty() {
            spec.order_by.clone_from(&base.order_by);
        }
        Ok(spec)
    }

    pub(super) fn bind_window_function(
        &mut self,
        call: &ast::Function,
        over: &ast::WindowType,
        args: AggregateCall,
    ) -> Result<Typed, SqlError> {
        if self.is_searching {
            // Whatever comes of it is not used. GROUP BY can't have it.
            return Err(wrong_window("a window function in GROUP BY"));
        }
        let Some(mut found) = self.windows.take() else {
            return Err(wrong_window("window functions are not allowed here"));
        };
        let sets = self.sets.take();
        let bound = self.bind_window_call(call, over, args);
        self.sets = sets;
        let bound = bound.map(|(calls, making)| {
            let parts = calls.into_iter().map(|call| {
                let known = found.iter().position(|c| c.is_identical(&call));
                let ty = call.ty;
                let index = known.unwrap_or_else(|| {
                    found.push(call);
                    found.len() - 1
                });
                Typed::new(Expr::Column(FIRST_WINDOW + index), ty)
            });
            making.make(parts.collect())
        });
        self.windows = Some(found);
        bound
    }

    fn bind_window_call(
        &mut self,
        call: &ast::Function,
        over: &ast::WindowType,
        in_call: AggregateCall,
    ) -> Result<(Vec<WindowCall<Typed>>, Making), SqlError> {
        let name = function_name(&call.name).unwrap_or_default();
        let aggregate = aggregate_name(&call.name);
        if matches!(&*name, "percent_rank" | "cume_dist") {
            return self.bind_share(&name, over, in_call);
        }
        let own = window_function(&name);
        if aggregate.is_none() && own.is_none() {
            let mut plain = call.clone();
            (plain.over, plain.filter) = (None, None);
            self.bind_function(&plain)?;
            let message = format!(
                "OVER specified, but {name} is not a window function nor an aggregate function"
            );
            return Err(SqlError::new(code::WRONG_OBJECT, message));
        }
        if in_call.distinct {
            return Err(SqlError::unsupported("DISTINCT for window functions"));
        }
        if !in_call.order.is_empty() {
            let what = "ORDER BY in the parentheses of a window function";
            return Err(SqlError::unsupported(what));
        }
        let mut calls = Vec::new();
        let mut making = Making::Itself;
        match (aggregate, own) {
            (Some(aggregate), _) => {
                let parts;
                (parts, making) = self.parts_of(aggregate, in_call)?;
                for (part, arg_ty) in parts {
                    if part.kind == AggregateKind::List {
                        return Err(SqlError::unsupported(format!("{name} with OVER")));
                    }
                    let args = part.arg.map(|expr| Typed::maybe(expr, arg_ty));
                    let function = WindowFunction::Aggregate(part.kind);
                    calls.push((function, args.into_iter().collect(), part.ty));
                }
            }
            (None, _) if in_call.filter.is_some() => {
                let what = "FILTER for window functions that are not aggregate functions";
                return Err(SqlError::unsupported(what));
            }
            (None, function) => {
                let function = function.expect("it is one of both");
                let (args, ty) = self.bind_window_args(call, function, in_call.args)?;
                calls.push((function, args, ty));
            }
        }
        let window = self.window_over(over)?;
        if calls.len() > 1 {
            check_fixed(&window, &name)?;
        }
        let calls = calls.into_iter().map(|(function, args, ty)| WindowCall {
            function,
            args,
            ty,
            window: window.clone(),
        });
        Ok((calls.collect(), making))
    }

    fn window_over(&mut self, over: &ast::WindowType) -> Result<Window<Typed>, SqlError> {
        let spec = match over {
            ast::WindowType::NamedWindow(name) => self.named_window(name)?.clone(),
            ast::WindowType::WindowSpec(spec) => self.complete(spec)?,
        };
        self.bind_window(&spec)
    }

    /// Resolves `percent_rank` and `cume_dist`, which are made of a rank or a count and the count of all rows.
    fn bind_share(
        &mut self,
        name: &str,
        over: &ast::WindowType,
        call: AggregateCall,
    ) -> Result<(Vec<WindowCall<Typed>>, Making), SqlError> {
        if call.distinct || !call.order.is_empty() || call.filter.is_some() {
            return Err(SqlError::unsupported(format!(
                "DISTINCT, ORDER BY or FILTER for {name}"
            )));
        }
        if !call.args.is_empty() {
            return Err(no_function_of(name, &vec![None; call.args.len()]));
        }
        let window = self.window_over(over)?;
        check_fixed(&window, name)?;
        // The frame doesn't matter to them.
        let up_to = |function, end| {
            let mut window = window.clone();
            window.frame = Frame {
                units: Units::Range,
                start: Bound::First,
                end,
            };
            WindowCall {
                function,
                args: Vec::new(),
                ty: Type::Int8,
                window,
            }
        };
        let count = WindowFunction::Aggregate(AggregateKind::Count);
        let all = up_to(count, Bound::Last);
        Ok(match name {
            "percent_rank" => (
                vec![up_to(WindowFunction::Rank, Bound::Current), all],
                Making::PercentRank,
            ),
            _ => (vec![up_to(count, Bound::Current), all], Making::CumeDist),
        })
    }

    /// Also returns the type of the result.
    fn bind_window_args(
        &mut self,
        call: &ast::Function,
        function: WindowFunction,
        args: &[FunctionArg],
    ) -> Result<(Vec<Typed>, Type), SqlError> {
        let mut bound = Vec::new();
        for arg in args {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = arg else {
                return Err(SqlError::unsupported(format!("the call {call}")));
            };
            bound.push(self.bind(e)?);
        }
        let types: Vec<_> = bound.iter().map(|e| type_name(e.ty)).collect();
        let types = types.join(", ");
        let no_function = || {
            let message = format!("function {}({types}) does not exist", call.name);
            SqlError::new(code::NO_FUNCTION, message)
        };
        let counts = match function {
            WindowFunction::RowNumber | WindowFunction::Rank | WindowFunction::DenseRank => 0..=0,
            WindowFunction::Ntile | WindowFunction::FirstValue | WindowFunction::LastValue => 1..=1,
            WindowFunction::NthValue => 2..=2,
            WindowFunction::Lag | WindowFunction::Lead => 1..=3,
            WindowFunction::Aggregate(_) => unreachable!("the caller binds these"),
        };
        if !counts.contains(&bound.len()) {
            return Err(no_function());
        }
        let number = |binder: &mut Self, e: Typed| {
            let number = binder.convert(e, Type::Int4, false);
            number
                .map(|e| Typed::new(e, Type::Int4))
                .map_err(|e| match &*e.code {
                    code::TYPE_MISMATCH => no_function(),
                    _ => e,
                })
        };
        if function == WindowFunction::Ntile {
            let parts = number(self, bound.remove(0))?;
            return Ok((vec![parts], Type::Int4));
        }
        let mut bound = bound.into_iter();
        let Some(value) = bound.next() else {
            return Ok((Vec::new(), Type::Int8));
        };
        let away = bound.next().map(|e| number(self, e)).transpose()?;
        let list = std::iter::once(value).chain(bound).collect();
        let (list, ty) = self.unify(list, &call.name.to_string().to_uppercase())?;
        let mut args: Vec<_> = list.into_iter().map(|e| Typed::new(e, ty)).collect();
        if let Some(away) = away {
            args.insert(1, away);
        }
        Ok((args, ty))
    }

    /// `spec` must not name another window any more.
    fn bind_window(&mut self, spec: &ast::WindowSpec) -> Result<Window<Typed>, SqlError> {
        let mut partition = Vec::new();
        for e in &spec.partition_by {
            let (expr, ty) = self.bind_output(e)?;
            partition.push(Typed::new(expr, ty));
        }
        let mut order = Vec::new();
        for o in &spec.order_by {
            let (expr, ty) = self.bind_output(&o.expr)?;
            let (descending, nulls_first) = order_options(o)?;
            order.push(WindowOrder {
                by: Typed::new(expr, ty),
                descending,
                nulls_first,
            });
        }
        let frame = match &spec.window_frame {
            None => Frame {
                units: Units::Range,
                start: Bound::First,
                end: Bound::Current,
            },
            Some(frame) => self.bind_frame(frame, &order)?,
        };
        Ok(Window {
            partition,
            order,
            frame,
        })
    }

    fn bind_frame(
        &mut self,
        frame: &ast::WindowFrame,
        order: &[WindowOrder<Typed>],
    ) -> Result<Frame<Typed>, SqlError> {
        use ast::WindowFrameBound::{CurrentRow, Following, Preceding};
        let units = match frame.units {
            ast::WindowFrameUnits::Rows => Units::Rows,
            ast::WindowFrameUnits::Range => Units::Range,
            ast::WindowFrameUnits::Groups => Units::Groups,
        };
        let end = frame.end_bound.as_ref().unwrap_or(&CurrentRow);
        let problem = match (&frame.start_bound, end) {
            (Following(None), _) => "frame start cannot be UNBOUNDED FOLLOWING",
            (_, Preceding(None)) => "frame end cannot be UNBOUNDED PRECEDING",
            (CurrentRow, Preceding(_)) => {
                "frame starting from current row cannot have preceding rows"
            }
            (Following(_), CurrentRow) if frame.end_bound.is_none() => {
                "frame starting from following row cannot end with current row"
            }
            (Following(_), CurrentRow | Preceding(_)) => {
                "frame starting from following row cannot have preceding rows"
            }
            _ if units == Units::Groups && order.is_empty() => {
                "GROUPS mode requires an ORDER BY clause"
            }
            _ => "",
        };
        if !problem.is_empty() {
            return Err(wrong_window(problem));
        }
        let mut bound = |bound: &ast::WindowFrameBound| {
            Ok::<_, SqlError>(match bound {
                CurrentRow => Bound::Current,
                Preceding(None) => Bound::First,
                Following(None) => Bound::Last,
                Preceding(Some(e)) => Bound::Preceding(self.bind_distance(e, units, order)?),
                Following(Some(e)) => Bound::Following(self.bind_distance(e, units, order)?),
            })
        };
        Ok(Frame {
            units,
            start: bound(&frame.start_bound)?,
            end: bound(end)?,
        })
    }

    /// Resolves how far away a frame begins or ends.
    fn bind_distance(
        &mut self,
        e: &ast::Expr,
        units: Units,
        order: &[WindowOrder<Typed>],
    ) -> Result<Typed, SqlError> {
        let ty = match (units, order) {
            (Units::Rows | Units::Groups, _) => Type::Int8,
            (Units::Range, [order]) => match order.by.ty {
                Some(Type::Int2 | Type::Int4 | Type::Int8) => Type::Int8,
                Some(Type::Numeric) => Type::Numeric,
                Some(Type::Date | Type::Timestamp | Type::Timestamptz) => Type::Interval,
                ty => {
                    let ty = type_name(ty);
                    let what = format!("RANGE with a distance for values of type {ty}");
                    return Err(SqlError::unsupported(what));
                }
            },
            (Units::Range, _) => {
                return Err(wrong_window(
                    "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column",
                ));
            }
        };
        let name = format!("{units:?}").to_uppercase();
        let before = self.subqueries.len();
        let bound = self.bind(e)?;
        if !bound.expr.columns().is_empty() || self.has_dependent(before) {
            let message = format!("argument of {name} must not contain variables");
            return Err(SqlError::new(code::BAD_REFERENCE, message));
        }
        if let ([order], Type::Interval, Some(own)) = (order, ty, bound.ty)
            && !matches!(own, Type::Interval | Type::Time)
        {
            let what = format!(
                "RANGE with a distance of type {own} for values of type {}",
                type_name(order.by.ty)
            );
            return Err(SqlError::unsupported(what).hint("Use an interval, such as '1 day'."));
        }
        let rounds = units != Units::Range;
        Ok(Typed::new(self.convert(bound, ty, rounds)?, ty))
    }
}

//! Bound expression types — resolved, typed expressions ready for planning/execution.
//!
//! Every variant carries its pre-computed `result_type: LogicalType` so type
//! queries are O(1) field access. Variables are referenced by u32 index (not
//! string) for zero string comparison on the hot path.

use kyu_common::id::{PropertyId, TableId};
use kyu_parser::ast::{BinaryOp, ComparisonOp, StringOp, UnaryOp};
use kyu_types::{LogicalType, TypedValue};
use smol_str::SmolStr;

/// Unique function identifier for O(1) registry lookup after resolution.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FunctionId(pub u32);

/// A resolved, typed expression. All names are resolved to IDs,
/// all types are pre-computed. Consumed by the planner and executor.
#[derive(Clone, Debug)]
pub enum BoundExpression {
    Literal {
        value: TypedValue,
        result_type: LogicalType,
    },
    Variable {
        index: u32,
        result_type: LogicalType,
    },
    Property {
        object: Box<BoundExpression>,
        property_id: PropertyId,
        property_name: SmolStr,
        result_type: LogicalType,
    },
    Parameter {
        name: SmolStr,
        index: u32,
        result_type: LogicalType,
    },
    UnaryOp {
        op: UnaryOp,
        operand: Box<BoundExpression>,
        result_type: LogicalType,
    },
    BinaryOp {
        op: BinaryOp,
        left: Box<BoundExpression>,
        right: Box<BoundExpression>,
        result_type: LogicalType,
    },
    Comparison {
        op: ComparisonOp,
        left: Box<BoundExpression>,
        right: Box<BoundExpression>,
    },
    IsNull {
        expr: Box<BoundExpression>,
        negated: bool,
    },
    InList {
        expr: Box<BoundExpression>,
        list: Vec<BoundExpression>,
        negated: bool,
        /// `list` is one expression whose value is the list of members, as in `x IN $names`
        /// or `x IN n.tags`; otherwise it holds the items of a list literal.
        whole: bool,
    },
    FunctionCall {
        function_id: FunctionId,
        function_name: SmolStr,
        args: Vec<BoundExpression>,
        distinct: bool,
        result_type: LogicalType,
    },
    CountStar,
    Case {
        operand: Option<Box<BoundExpression>>,
        whens: Vec<(BoundExpression, BoundExpression)>,
        else_expr: Option<Box<BoundExpression>>,
        result_type: LogicalType,
    },
    ListLiteral {
        elements: Vec<BoundExpression>,
        result_type: LogicalType,
    },
    MapLiteral {
        entries: Vec<(BoundExpression, BoundExpression)>,
        result_type: LogicalType,
    },
    Subscript {
        expr: Box<BoundExpression>,
        index: Box<BoundExpression>,
        result_type: LogicalType,
    },
    Slice {
        expr: Box<BoundExpression>,
        from: Option<Box<BoundExpression>>,
        to: Option<Box<BoundExpression>>,
        result_type: LogicalType,
    },
    StringOp {
        op: StringOp,
        left: Box<BoundExpression>,
        right: Box<BoundExpression>,
    },
    Cast {
        expr: Box<BoundExpression>,
        target_type: LogicalType,
    },
    HasLabel {
        expr: Box<BoundExpression>,
        table_ids: Vec<TableId>,
    },
}

impl BoundExpression {
    /// Get the pre-computed result type of this expression.
    pub fn result_type(&self) -> &LogicalType {
        match self {
            Self::Literal { result_type, .. }
            | Self::Variable { result_type, .. }
            | Self::Property { result_type, .. }
            | Self::Parameter { result_type, .. }
            | Self::UnaryOp { result_type, .. }
            | Self::BinaryOp { result_type, .. }
            | Self::FunctionCall { result_type, .. }
            | Self::Case { result_type, .. }
            | Self::ListLiteral { result_type, .. }
            | Self::MapLiteral { result_type, .. }
            | Self::Subscript { result_type, .. }
            | Self::Slice { result_type, .. } => result_type,

            Self::Comparison { .. }
            | Self::IsNull { .. }
            | Self::InList { .. }
            | Self::StringOp { .. }
            | Self::HasLabel { .. } => &LogicalType::Bool,

            Self::CountStar => &LogicalType::Int64,

            Self::Cast { target_type, .. } => target_type,
        }
    }

    /// Whether this expression is a constant (literal or constant-folded).
    pub fn is_constant(&self) -> bool {
        matches!(self, Self::Literal { .. })
    }

    /// Whether this expression is an aggregate function call or COUNT(*).
    pub fn is_aggregate(&self) -> bool {
        matches!(
            self,
            Self::CountStar | Self::FunctionCall { distinct: true, .. }
        )
    }

    /// Copy this expression, replacing each subexpression for which `f` returns `Some`.
    ///
    /// `f` sees a node before its children, and the children of a replaced node are not visited.
    pub fn rewrite(&self, f: &mut dyn FnMut(&BoundExpression) -> Option<BoundExpression>) -> Self {
        if let Some(replaced) = f(self) {
            return replaced;
        }
        let mut sub = |e: &BoundExpression| Box::new(e.rewrite(f));
        match self {
            Self::Literal { .. }
            | Self::Variable { .. }
            | Self::Parameter { .. }
            | Self::CountStar => self.clone(),
            Self::Property {
                object,
                property_id,
                property_name,
                result_type,
            } => Self::Property {
                object: sub(object),
                property_id: *property_id,
                property_name: property_name.clone(),
                result_type: result_type.clone(),
            },
            Self::UnaryOp {
                op,
                operand,
                result_type,
            } => Self::UnaryOp {
                op: *op,
                operand: sub(operand),
                result_type: result_type.clone(),
            },
            Self::BinaryOp {
                op,
                left,
                right,
                result_type,
            } => Self::BinaryOp {
                op: *op,
                left: sub(left),
                right: sub(right),
                result_type: result_type.clone(),
            },
            Self::Comparison { op, left, right } => Self::Comparison {
                op: *op,
                left: sub(left),
                right: sub(right),
            },
            Self::IsNull { expr, negated } => Self::IsNull {
                expr: sub(expr),
                negated: *negated,
            },
            Self::InList {
                expr,
                list,
                negated,
                whole,
            } => Self::InList {
                expr: sub(expr),
                list: list.iter().map(|e| *sub(e)).collect(),
                negated: *negated,
                whole: *whole,
            },
            Self::FunctionCall {
                function_id,
                function_name,
                args,
                distinct,
                result_type,
            } => Self::FunctionCall {
                function_id: *function_id,
                function_name: function_name.clone(),
                args: args.iter().map(|e| *sub(e)).collect(),
                distinct: *distinct,
                result_type: result_type.clone(),
            },
            Self::Case {
                operand,
                whens,
                else_expr,
                result_type,
            } => Self::Case {
                operand: operand.as_deref().map(&mut sub),
                whens: whens.iter().map(|(w, t)| (*sub(w), *sub(t))).collect(),
                else_expr: else_expr.as_deref().map(&mut sub),
                result_type: result_type.clone(),
            },
            Self::ListLiteral {
                elements,
                result_type,
            } => Self::ListLiteral {
                elements: elements.iter().map(|e| *sub(e)).collect(),
                result_type: result_type.clone(),
            },
            Self::MapLiteral {
                entries,
                result_type,
            } => Self::MapLiteral {
                entries: entries.iter().map(|(k, v)| (*sub(k), *sub(v))).collect(),
                result_type: result_type.clone(),
            },
            Self::Subscript {
                expr,
                index,
                result_type,
            } => Self::Subscript {
                expr: sub(expr),
                index: sub(index),
                result_type: result_type.clone(),
            },
            Self::Slice {
                expr,
                from,
                to,
                result_type,
            } => Self::Slice {
                expr: sub(expr),
                from: from.as_deref().map(&mut sub),
                to: to.as_deref().map(&mut sub),
                result_type: result_type.clone(),
            },
            Self::StringOp { op, left, right } => Self::StringOp {
                op: *op,
                left: sub(left),
                right: sub(right),
            },
            Self::Cast { expr, target_type } => Self::Cast {
                expr: sub(expr),
                target_type: target_type.clone(),
            },
            Self::HasLabel { expr, table_ids } => Self::HasLabel {
                expr: sub(expr),
                table_ids: table_ids.clone(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lit_int(v: i64) -> BoundExpression {
        BoundExpression::Literal {
            value: TypedValue::Int64(v),
            result_type: LogicalType::Int64,
        }
    }

    fn lit_str(s: &str) -> BoundExpression {
        BoundExpression::Literal {
            value: TypedValue::String(SmolStr::new(s)),
            result_type: LogicalType::String,
        }
    }

    fn lit_bool(v: bool) -> BoundExpression {
        BoundExpression::Literal {
            value: TypedValue::Bool(v),
            result_type: LogicalType::Bool,
        }
    }

    #[test]
    fn literal_result_type() {
        assert_eq!(lit_int(42).result_type(), &LogicalType::Int64);
        assert_eq!(lit_str("hello").result_type(), &LogicalType::String);
        assert_eq!(lit_bool(true).result_type(), &LogicalType::Bool);
    }

    #[test]
    fn variable_result_type() {
        let var = BoundExpression::Variable {
            index: 0,
            result_type: LogicalType::Node,
        };
        assert_eq!(var.result_type(), &LogicalType::Node);
    }

    #[test]
    fn comparison_always_bool() {
        let cmp = BoundExpression::Comparison {
            op: ComparisonOp::Gt,
            left: Box::new(lit_int(1)),
            right: Box::new(lit_int(2)),
        };
        assert_eq!(cmp.result_type(), &LogicalType::Bool);
    }

    #[test]
    fn is_null_always_bool() {
        let expr = BoundExpression::IsNull {
            expr: Box::new(lit_int(1)),
            negated: false,
        };
        assert_eq!(expr.result_type(), &LogicalType::Bool);
    }

    #[test]
    fn string_op_always_bool() {
        let expr = BoundExpression::StringOp {
            op: StringOp::StartsWith,
            left: Box::new(lit_str("hello")),
            right: Box::new(lit_str("he")),
        };
        assert_eq!(expr.result_type(), &LogicalType::Bool);
    }

    #[test]
    fn count_star_always_int64() {
        assert_eq!(
            BoundExpression::CountStar.result_type(),
            &LogicalType::Int64
        );
    }

    #[test]
    fn cast_result_type() {
        let expr = BoundExpression::Cast {
            expr: Box::new(lit_int(42)),
            target_type: LogicalType::Double,
        };
        assert_eq!(expr.result_type(), &LogicalType::Double);
    }

    #[test]
    fn is_constant() {
        assert!(lit_int(1).is_constant());
        assert!(
            !BoundExpression::Variable {
                index: 0,
                result_type: LogicalType::Int64,
            }
            .is_constant()
        );
    }

    #[test]
    fn has_label_always_bool() {
        let expr = BoundExpression::HasLabel {
            expr: Box::new(BoundExpression::Variable {
                index: 0,
                result_type: LogicalType::Node,
            }),
            table_ids: vec![TableId(1)],
        };
        assert_eq!(expr.result_type(), &LogicalType::Bool);
    }

    #[test]
    fn function_call_result_type() {
        let expr = BoundExpression::FunctionCall {
            function_id: FunctionId(0),
            function_name: SmolStr::new("abs"),
            args: vec![lit_int(-5)],
            distinct: false,
            result_type: LogicalType::Int64,
        };
        assert_eq!(expr.result_type(), &LogicalType::Int64);
    }
}

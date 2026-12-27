//! Plan builder — transforms `BoundStatement` into a `LogicalPlan` tree.
//!
//! Single-pass walk over the bound statement, producing scan, join, filter,
//! projection, aggregate, and other logical operators.

use kyu_binder::*;
use kyu_catalog::CatalogContent;
use kyu_common::id::TableId;
use kyu_common::{KyuError, KyuResult};
use kyu_expression::BoundExpression;
use kyu_parser::ast::{BinaryOp, ComparisonOp};
use kyu_types::LogicalType;
use smol_str::SmolStr;

use crate::logical_plan::*;

// Known aggregate function names.
const AGGREGATE_FUNCTIONS: &[&str] = &["count", "sum", "avg", "min", "max", "collect"];

/// Build a logical plan from a bound statement.
pub fn build_plan(stmt: &BoundStatement, catalog: &CatalogContent) -> KyuResult<LogicalPlan> {
    match stmt {
        BoundStatement::Query(query) => build_query(query, catalog),
        _ => Err(KyuError::NotImplemented(
            "only query statements are supported in the planner".into(),
        )),
    }
}

/// Build a logical plan directly from a bound query (avoids BoundStatement wrapping/cloning).
pub fn build_query_plan(query: &BoundQuery, catalog: &CatalogContent) -> KyuResult<LogicalPlan> {
    build_query(query, catalog)
}

fn build_query(query: &BoundQuery, catalog: &CatalogContent) -> KyuResult<LogicalPlan> {
    let mut plan = None;
    let mut carried = Columns::default();

    for part in &query.parts {
        let (part_plan, next) = build_query_part(part, plan, &carried, catalog)?;
        plan = Some(part_plan);
        carried = next;
    }

    let mut result = plan.unwrap_or(LogicalPlan::Empty(LogicalEmpty { num_columns: 0 }));

    // Handle UNION ALL chains.
    if !query.union_all.is_empty() {
        let mut children = vec![result];
        for (all, sub_query) in &query.union_all {
            let sub_plan = build_query(sub_query, catalog)?;
            children.push(sub_plan);
            // Note: *all indicates UNION ALL (true) vs UNION (false).
            // For now we only handle UNION ALL; UNION adds DISTINCT.
            if !all {
                // Wrap in Distinct.
                let union_plan = LogicalPlan::Union(Box::new(LogicalUnion {
                    children,
                    all: false,
                }));
                return Ok(LogicalPlan::Distinct(Box::new(LogicalDistinct {
                    child: union_plan,
                })));
            }
        }
        result = LogicalPlan::Union(Box::new(LogicalUnion {
            children,
            all: true,
        }));
    }

    Ok(result)
}

/// Plan one query part. `carried` locates the variables of the previous part's WITH in `input`.
/// Returns the plan and, for WITH, where the variables it defines are in the plan's output.
fn build_query_part(
    part: &BoundQueryPart,
    input: Option<LogicalPlan>,
    carried: &Columns,
    catalog: &CatalogContent,
) -> KyuResult<(LogicalPlan, Columns)> {
    // Start with input from previous part (WITH chaining) or nothing.
    let mut plan = input;

    // Process reading clauses.
    for clause in &part.reading_clauses {
        let clause_plan = match clause {
            BoundReadingClause::Match(m) => build_match(m, plan.clone(), catalog)?,
            BoundReadingClause::Unwind(u) => {
                let child = plan
                    .clone()
                    .unwrap_or(LogicalPlan::Empty(LogicalEmpty { num_columns: 0 }));
                LogicalPlan::Unwind(Box::new(LogicalUnwind {
                    child,
                    expression: u.expression.clone(),
                    variable_index: u.variable_index,
                    element_type: u.element_type.clone(),
                    alias: SmolStr::new(format!("_unwind_{}", u.variable_index)),
                }))
            }
        };
        plan = Some(clause_plan);
    }

    // Process updating clauses.
    for clause in &part.updating_clauses {
        let child = plan
            .clone()
            .unwrap_or(LogicalPlan::Empty(LogicalEmpty { num_columns: 0 }));
        plan = Some(build_updating(child, clause)?);
    }

    // Resolve variables and their properties to the columns that hold them.
    let columns = if let Some(ref p) = plan {
        build_columns(p, carried)
    } else {
        Columns::default()
    };

    // Process projection (RETURN or WITH).
    let mut next = Columns::default();
    if let Some(ref proj) = part.projection {
        let child = plan.unwrap_or(LogicalPlan::Empty(LogicalEmpty { num_columns: 0 }));
        let child = resolve_plan_columns(child, &columns);
        let (mut projected, columns) = build_projection(child, proj, &columns, part)?;
        if let Some(filter) = &part.projection_filter {
            projected = LogicalPlan::Filter(Box::new(LogicalFilter {
                child: projected,
                predicate: resolve_columns(filter, &columns),
            }));
        }
        plan = Some(projected);
        next = columns;
    }

    Ok((
        plan.unwrap_or(LogicalPlan::Empty(LogicalEmpty { num_columns: 0 })),
        next,
    ))
}

fn build_match(
    match_clause: &BoundMatchClause,
    input: Option<LogicalPlan>,
    catalog: &CatalogContent,
) -> KyuResult<LogicalPlan> {
    let mut plan: Option<LogicalPlan> = input;

    for pattern in &match_clause.patterns {
        let pattern_plan = build_pattern(pattern, catalog)?;
        plan = Some(match plan {
            None => pattern_plan,
            Some(existing) => {
                // Multiple patterns or input from previous clause: cross product.
                LogicalPlan::CrossProduct(Box::new(LogicalCrossProduct {
                    left: existing,
                    right: pattern_plan,
                }))
            }
        });
    }

    // Apply WHERE clause as a Filter.
    if let Some(ref predicate) = match_clause.where_clause {
        let child = plan.unwrap_or(LogicalPlan::Empty(LogicalEmpty { num_columns: 0 }));
        plan = Some(LogicalPlan::Filter(Box::new(LogicalFilter {
            child,
            predicate: predicate.clone(),
        })));
    }

    Ok(plan.unwrap_or(LogicalPlan::Empty(LogicalEmpty { num_columns: 0 })))
}

fn build_pattern(pattern: &BoundPattern, catalog: &CatalogContent) -> KyuResult<LogicalPlan> {
    let mut plan: Option<LogicalPlan> = None;
    let mut last_node_var: Option<u32> = None;
    let mut last_node_table_id: Option<TableId> = None;
    // Track the total number of columns accumulated in the current plan.
    let mut total_cols: u32 = 0;
    // Track the PK column index of the last node (relative to its scan output).
    let mut last_node_pk_col: u32 = 0;
    // Track the absolute column index of _dst from the last relationship scan.
    let mut last_rel_dst_abs: u32 = 0;

    let elements = &pattern.elements;
    let mut i = 0;

    while i < elements.len() {
        match &elements[i] {
            BoundPatternElement::Node(node) => {
                let columns = build_node_columns(node, catalog);
                let node_num_cols = columns.len() as u32;
                let node_pk_col = lookup_primary_key_col(node.table_id, catalog);
                let scan = LogicalPlan::ScanNode(LogicalScanNode {
                    table_id: node.table_id,
                    variable_index: node.variable_index,
                    output_columns: columns.clone(),
                });
                // Apply inline property filters (e.g., {id: 'x'}) before joining.
                let scan = wrap_with_property_filter(scan, node, catalog);

                plan = Some(match plan {
                    None => {
                        total_cols = node_num_cols;
                        scan
                    }
                    Some(existing) => {
                        // Join with previous relationship: rel._dst = node.pk
                        // Build key: _dst column (absolute index in build output).
                        let build_key_idx = last_rel_dst_abs;
                        // Probe key: node's PK column (relative to probe scan output).
                        let probe_key_idx = node_pk_col;

                        let join = LogicalPlan::HashJoin(Box::new(LogicalHashJoin {
                            build: existing,
                            probe: scan,
                            build_keys: vec![BoundExpression::Variable {
                                index: build_key_idx,
                                result_type: LogicalType::InternalId,
                            }],
                            probe_keys: vec![BoundExpression::Variable {
                                index: probe_key_idx,
                                result_type: LogicalType::InternalId,
                            }],
                        }));
                        total_cols += node_num_cols;
                        join
                    }
                });

                last_node_var = node.variable_index;
                last_node_table_id = Some(node.table_id);
                last_node_pk_col = node_pk_col;
                i += 1;
            }
            BoundPatternElement::Relationship(rel) if rel.range.is_some() => {
                // Variable-length path: build a RecursiveJoin that handles
                // BFS traversal and joins with the destination node table.
                let (min_hops, max_hops) = {
                    let (lo, hi) = rel.range.unwrap();
                    (lo.unwrap_or(1), hi.unwrap_or(30))
                };

                // Look up source node primary key column index.
                let src_key_col =
                    lookup_primary_key_col(last_node_table_id.unwrap_or(TableId(0)), catalog);

                // Peek at the next element — should be the dest node.
                let dest_node = if i + 1 < elements.len() {
                    if let BoundPatternElement::Node(node) = &elements[i + 1] {
                        Some(node)
                    } else {
                        None
                    }
                } else {
                    None
                };

                let dest_table_id = dest_node
                    .map(|n| n.table_id)
                    .unwrap_or(last_node_table_id.unwrap_or(TableId(0)));
                let dest_key_col = lookup_primary_key_col(dest_table_id, catalog);

                // Build output columns: source columns + dest node columns.
                let child_plan =
                    plan.unwrap_or(LogicalPlan::Empty(LogicalEmpty { num_columns: 0 }));
                let mut output_columns = child_plan.output_schema();
                let dest_columns = if let Some(node) = dest_node {
                    build_node_columns(node, catalog)
                } else {
                    Vec::new()
                };
                output_columns.extend(dest_columns.clone());
                let dest_variable_index = dest_node.and_then(|n| n.variable_index);

                total_cols = output_columns.len() as u32;
                plan = Some(LogicalPlan::RecursiveJoin(Box::new(LogicalRecursiveJoin {
                    child: child_plan,
                    rel_table_id: rel.table_id,
                    direction: rel.direction,
                    min_hops,
                    max_hops,
                    src_key_col,
                    dest_table_id,
                    dest_key_col,
                    dest_variable_index,
                    dest_columns,
                    output_columns,
                })));

                i += 1; // skip the relationship
                if let Some(node) = dest_node {
                    last_node_var = node.variable_index;
                    last_node_table_id = Some(node.table_id);
                    last_node_pk_col = lookup_primary_key_col(node.table_id, catalog);
                    i += 1; // skip the dest node we consumed
                }
            }
            BoundPatternElement::Relationship(rel) => {
                let columns = build_rel_columns(rel, catalog);
                let rel_num_cols = columns.len() as u32;
                let scan = LogicalPlan::ScanRel(LogicalScanRel {
                    table_id: rel.table_id,
                    variable_index: rel.variable_index,
                    direction: rel.direction,
                    bound_node_var: last_node_var.unwrap_or(0),
                    output_columns: columns,
                });

                // The rel scan emits [_src, _dst, ...props], named variable or not.
                let local_src = 0u32;
                let local_dst = local_src + 1;

                // For reverse edges (<-[:REL]-), swap join columns:
                // the preceding node matches _dst, the following node matches _src.
                let is_reverse = rel.direction == kyu_parser::ast::Direction::Left;
                let join_col = if is_reverse { local_dst } else { local_src };
                let next_col = if is_reverse { local_src } else { local_dst };

                plan = Some(match plan {
                    None => {
                        total_cols = rel_num_cols;
                        last_rel_dst_abs = next_col;
                        LogicalPlan::ScanRel(LogicalScanRel {
                            table_id: rel.table_id,
                            variable_index: rel.variable_index,
                            direction: rel.direction,
                            bound_node_var: 0,
                            output_columns: build_rel_columns(rel, catalog),
                        })
                    }
                    Some(existing) => {
                        // Join previous node with this relationship.
                        // Forward: node.pk = rel._src; Reverse: node.pk = rel._dst.
                        let build_key_idx = total_cols
                            - node_column_count(last_node_table_id.unwrap_or(TableId(0)), catalog)
                            + last_node_pk_col;
                        let probe_join_idx = join_col;

                        // After this join, the combined output is [build_cols..., rel_cols...].
                        // The "next node" column position depends on direction.
                        last_rel_dst_abs = total_cols + next_col;
                        total_cols += rel_num_cols;

                        LogicalPlan::HashJoin(Box::new(LogicalHashJoin {
                            build: existing,
                            probe: scan,
                            build_keys: vec![BoundExpression::Variable {
                                index: build_key_idx,
                                result_type: LogicalType::InternalId,
                            }],
                            probe_keys: vec![BoundExpression::Variable {
                                index: probe_join_idx,
                                result_type: LogicalType::InternalId,
                            }],
                        }))
                    }
                });
                i += 1;
            }
        }
    }

    Ok(plan.unwrap_or(LogicalPlan::Empty(LogicalEmpty { num_columns: 0 })))
}

/// Look up the primary key column index for a node table.
fn lookup_primary_key_col(table_id: TableId, catalog: &CatalogContent) -> u32 {
    if let Some(kyu_catalog::CatalogEntry::NodeTable(nt)) = catalog.find_by_id(table_id) {
        nt.primary_key_idx as u32
    } else {
        0
    }
}

/// Number of columns a node table scan produces.
fn node_column_count(table_id: TableId, catalog: &CatalogContent) -> u32 {
    catalog
        .find_by_id(table_id)
        .map(|e| e.properties().len() as u32)
        .unwrap_or(0)
}

fn build_node_columns(
    node: &BoundNodePattern,
    catalog: &CatalogContent,
) -> Vec<(SmolStr, LogicalType)> {
    let mut columns = Vec::new();

    // Property columns from the catalog (in catalog order = physical column order).
    // Note: no synthetic _var column — the physical scan produces only property columns.
    if let Some(entry) = catalog.find_by_id(node.table_id) {
        for prop in entry.properties() {
            columns.push((prop.name.clone(), prop.data_type.clone()));
        }
    }

    columns
}

/// Wrap a scan plan in a Filter if the node has inline property predicates.
///
/// Builds `col_0 = val_0 AND col_1 = val_1 AND ...` from `node.properties`,
/// where each column index is the PropertyId's position in catalog order.
fn wrap_with_property_filter(
    plan: LogicalPlan,
    node: &BoundNodePattern,
    catalog: &CatalogContent,
) -> LogicalPlan {
    if node.properties.is_empty() {
        return plan;
    }

    let props_catalog = match catalog.find_by_id(node.table_id) {
        Some(entry) => entry.properties(),
        None => return plan,
    };

    let mut predicates: Vec<BoundExpression> = Vec::new();

    for (prop_id, value_expr) in &node.properties {
        // Find the column index by matching PropertyId in catalog order.
        if let Some(col_idx) = props_catalog.iter().position(|p| p.id == *prop_id) {
            let col_type = props_catalog[col_idx].data_type.clone();
            predicates.push(BoundExpression::Comparison {
                op: ComparisonOp::Eq,
                left: Box::new(BoundExpression::Variable {
                    index: col_idx as u32,
                    result_type: col_type,
                }),
                right: Box::new(value_expr.clone()),
            });
        }
    }

    if predicates.is_empty() {
        return plan;
    }

    // AND all predicates together.
    let predicate = predicates
        .into_iter()
        .reduce(|acc, next| BoundExpression::BinaryOp {
            op: BinaryOp::And,
            left: Box::new(acc),
            right: Box::new(next),
            result_type: LogicalType::Bool,
        })
        .unwrap();

    LogicalPlan::Filter(Box::new(LogicalFilter {
        child: plan,
        predicate,
    }))
}

fn build_rel_columns(
    rel: &BoundRelPattern,
    catalog: &CatalogContent,
) -> Vec<(SmolStr, LogicalType)> {
    let mut columns = Vec::new();

    // No synthetic variable column, as for nodes: the physical scan of the rel table produces
    // only its src, dst and property columns, and a named variable reaches its properties
    // through the property map.

    // src and dst columns for join purposes.
    columns.push((SmolStr::new("_src"), LogicalType::InternalId));
    columns.push((SmolStr::new("_dst"), LogicalType::InternalId));

    // Property columns.
    if let Some(entry) = catalog.find_by_id(rel.table_id) {
        for prop in entry.properties() {
            columns.push((prop.name.clone(), prop.data_type.clone()));
        }
    }

    columns
}

fn build_updating(child: LogicalPlan, clause: &BoundUpdatingClause) -> KyuResult<LogicalPlan> {
    match clause {
        BoundUpdatingClause::Create(patterns) => {
            let mut plan = child;
            for pattern in patterns {
                for element in &pattern.elements {
                    match element {
                        BoundPatternElement::Node(node) => {
                            plan = LogicalPlan::CreateNode(Box::new(LogicalCreate {
                                child: plan,
                                table_id: node.table_id,
                                is_node: true,
                                properties: node.properties.clone(),
                                variable_index: node.variable_index,
                            }));
                        }
                        BoundPatternElement::Relationship(rel) => {
                            plan = LogicalPlan::CreateNode(Box::new(LogicalCreate {
                                child: plan,
                                table_id: rel.table_id,
                                is_node: false,
                                properties: rel.properties.clone(),
                                variable_index: rel.variable_index,
                            }));
                        }
                    }
                }
            }
            Ok(plan)
        }
        BoundUpdatingClause::Set(items) => {
            let set_items = items
                .iter()
                .map(|item| LogicalSetItem {
                    object: item.object.clone(),
                    property_id: item.property_id,
                    value: item.value.clone(),
                })
                .collect();
            Ok(LogicalPlan::SetProperty(Box::new(LogicalSet {
                child,
                items: set_items,
            })))
        }
        BoundUpdatingClause::Delete(del) => Ok(LogicalPlan::Delete(Box::new(LogicalDelete {
            child,
            expressions: del.expressions.clone(),
            detach: del.detach,
        }))),
    }
}

fn build_projection(
    child: LogicalPlan,
    proj: &BoundProjection,
    columns: &Columns,
    part: &BoundQueryPart,
) -> KyuResult<(LogicalPlan, Columns)> {
    // Separate aggregates from non-aggregates.
    let has_aggregates = proj
        .items
        .iter()
        .any(|item| contains_aggregate(&item.expression));

    let resolve = |e: &BoundExpression| resolve_columns(e, columns);
    let mut plan = child;
    // The resolved expression of each output column, which sort keys are matched against.
    let mut outputs: Vec<BoundExpression> = Vec::new();
    let mut aliases: Vec<SmolStr> = Vec::new();
    // Where the variables a WITH defines are in the output.
    let mut next = Columns::default();

    if has_aggregates {
        let mut group_by = Vec::new();
        let mut group_by_aliases = Vec::new();
        let mut aggregates = Vec::new();
        let mut kinds = Vec::with_capacity(proj.items.len());

        for item in &proj.items {
            let resolved = resolve(&item.expression);
            if contains_aggregate(&item.expression) {
                kinds.push((true, aggregates.len()));
                aggregates.push(extract_aggregate(&resolved, &item.alias));
            } else {
                // Non-aggregate expression is an implicit group-by key.
                kinds.push((false, group_by.len()));
                group_by.push(resolved.clone());
                group_by_aliases.push(item.alias.clone());
            }
            outputs.push(resolved);
            aliases.push(item.alias.clone());
        }

        // The aggregate emits its keys, then its aggregates. A projection puts the columns back
        // in the order of the items when the two differ.
        let keys = group_by.len();
        let positions: Vec<u32> = kinds
            .iter()
            .map(|&(aggregate, i)| if aggregate { keys + i } else { i } as u32)
            .collect();
        plan = LogicalPlan::Aggregate(Box::new(LogicalAggregate {
            child: plan,
            group_by,
            aggregates,
            group_by_aliases,
        }));
        if positions.iter().enumerate().any(|(i, &p)| p != i as u32) {
            plan = LogicalPlan::Projection(Box::new(LogicalProjection {
                child: plan,
                expressions: positions
                    .iter()
                    .zip(&outputs)
                    .map(|(&index, e)| BoundExpression::Variable {
                        index,
                        result_type: e.result_type().clone(),
                    })
                    .collect(),
                aliases: aliases.clone(),
            }));
        }
        for (i, &variable) in part.projected_variables.iter().enumerate() {
            next.vars.insert(variable, i as u32);
        }
    } else {
        let schema = plan.output_schema();
        for (i, item) in proj.items.iter().enumerate() {
            let variable = part.projected_variables.get(i).copied();
            // WITH passes a node or relationship variable on as all of its property columns.
            let properties = match (&item.expression, variable) {
                (BoundExpression::Variable { index, .. }, Some(_)) => {
                    let mut properties: Vec<_> = columns
                        .props
                        .iter()
                        .filter(|((owner, _), _)| owner == index)
                        .map(|((_, name), &column)| (column, name.clone()))
                        .collect();
                    properties.sort();
                    properties
                }
                _ => Vec::new(),
            };
            if let (Some(variable), false) = (variable, properties.is_empty()) {
                for (column, name) in properties {
                    next.props
                        .insert((variable, name.clone()), outputs.len() as u32);
                    outputs.push(BoundExpression::Variable {
                        index: column,
                        result_type: schema[column as usize].1.clone(),
                    });
                    aliases.push(SmolStr::new(format!("{}.{name}", item.alias)));
                }
                continue;
            }
            if let Some(variable) = variable {
                next.vars.insert(variable, outputs.len() as u32);
            }
            outputs.push(resolve(&item.expression));
            aliases.push(item.alias.clone());
        }
        plan = LogicalPlan::Projection(Box::new(LogicalProjection {
            child: plan,
            expressions: outputs.clone(),
            aliases: aliases.clone(),
        }));
    }

    // Apply DISTINCT.
    if proj.distinct {
        plan = LogicalPlan::Distinct(Box::new(LogicalDistinct { child: plan }));
    }

    // Apply ORDER BY. A key the projection emits is read from its column. Any other key is
    // projected as an extra column for the sort, and dropped after it.
    if !proj.order_by.is_empty() {
        let width = outputs.len();
        let emitted: Vec<String> = outputs.iter().map(|e| format!("{e:?}")).collect();
        let mut hidden = Vec::new();
        let mut order_by = Vec::with_capacity(proj.order_by.len());
        for (e, ord) in &proj.order_by {
            let key = resolve(e);
            let index = match emitted.iter().position(|o| *o == format!("{key:?}")) {
                Some(index) => index,
                None if has_aggregates || proj.distinct => {
                    return Err(KyuError::Binder(format!(
                        "ORDER BY after {} can only use the projected expressions",
                        if has_aggregates {
                            "an aggregation"
                        } else {
                            "DISTINCT"
                        }
                    )));
                }
                None => {
                    hidden.push(key.clone());
                    width + hidden.len() - 1
                }
            };
            order_by.push((
                BoundExpression::Variable {
                    index: index as u32,
                    result_type: key.result_type().clone(),
                },
                *ord,
            ));
        }
        if !hidden.is_empty()
            && let LogicalPlan::Projection(p) = &mut plan
        {
            for (i, key) in hidden.into_iter().enumerate() {
                p.expressions.push(key);
                p.aliases.push(SmolStr::new(format!("_order{i}")));
            }
        }
        let sorted_wider =
            matches!(&plan, LogicalPlan::Projection(p) if p.expressions.len() > width);
        plan = LogicalPlan::OrderBy(Box::new(LogicalOrderBy {
            child: plan,
            order_by,
        }));
        if sorted_wider {
            plan = LogicalPlan::Projection(Box::new(LogicalProjection {
                child: plan,
                expressions: outputs
                    .iter()
                    .enumerate()
                    .map(|(i, e)| BoundExpression::Variable {
                        index: i as u32,
                        result_type: e.result_type().clone(),
                    })
                    .collect(),
                aliases,
            }));
        }
    }

    // Apply SKIP and LIMIT.
    let skip = proj.skip.as_ref().and_then(eval_constant_u64);
    let limit = proj.limit.as_ref().and_then(eval_constant_u64);
    if skip.is_some() || limit.is_some() {
        plan = LogicalPlan::Limit(Box::new(LogicalLimit {
            child: plan,
            skip,
            limit,
        }));
    }

    Ok((plan, next))
}

/// Check if an expression contains an aggregate function call or COUNT(*).
fn contains_aggregate(expr: &BoundExpression) -> bool {
    match expr {
        BoundExpression::CountStar => true,
        BoundExpression::FunctionCall { function_name, .. } => {
            AGGREGATE_FUNCTIONS.contains(&function_name.to_lowercase().as_str())
        }
        _ => false,
    }
}

/// Extract an AggregateSpec from an aggregate expression.
fn extract_aggregate(expr: &BoundExpression, alias: &SmolStr) -> AggregateSpec {
    match expr {
        BoundExpression::CountStar => AggregateSpec {
            function_name: SmolStr::new("count"),
            resolved_func: AggFunc::Count,
            arg: None,
            distinct: false,
            result_type: LogicalType::Int64,
            alias: alias.clone(),
        },
        BoundExpression::FunctionCall {
            function_name,
            args,
            distinct,
            result_type,
            ..
        } => AggregateSpec {
            function_name: function_name.clone(),
            resolved_func: AggFunc::from_name(function_name).unwrap_or(AggFunc::Count),
            arg: args.first().cloned(),
            distinct: *distinct,
            result_type: result_type.clone(),
            alias: alias.clone(),
        },
        _ => AggregateSpec {
            function_name: SmolStr::new("unknown"),
            resolved_func: AggFunc::Count,
            arg: Some(expr.clone()),
            distinct: false,
            result_type: expr.result_type().clone(),
            alias: alias.clone(),
        },
    }
}

/// Try to evaluate a constant expression as a u64 (for SKIP/LIMIT).
fn eval_constant_u64(expr: &BoundExpression) -> Option<u64> {
    if let Ok(val) = kyu_expression::evaluate_constant(expr) {
        match val {
            kyu_types::TypedValue::Int64(v) if v >= 0 => Some(v as u64),
            kyu_types::TypedValue::Int32(v) if v >= 0 => Some(v as u64),
            _ => None,
        }
    } else {
        None
    }
}

// ---------------------------------------------------------------------------
// Property resolution — resolve Property expressions to Variable column refs
// ---------------------------------------------------------------------------

use std::collections::HashMap;

/// Where a query part's variables are among the columns of its plan.
#[derive(Clone, Debug, Default)]
struct Columns {
    /// (variable index, property name) → column, for node and relationship variables.
    props: HashMap<(u32, SmolStr), u32>,
    /// Variable index → column, for variables that hold one value.
    vars: HashMap<u32, u32>,
}

impl Columns {
    fn is_empty(&self) -> bool {
        self.props.is_empty() && self.vars.is_empty()
    }
}

/// Locate the variables of a plan tree. `carried` locates them in the output of the previous
/// query part, which the tree holds once.
fn build_columns(plan: &LogicalPlan, carried: &Columns) -> Columns {
    let mut columns = Columns::default();
    let mut offset = 0u32;
    collect_columns(plan, carried, &mut columns, &mut offset);
    columns
}

fn collect_columns(plan: &LogicalPlan, carried: &Columns, columns: &mut Columns, offset: &mut u32) {
    match plan {
        LogicalPlan::ScanNode(scan) => {
            if let Some(var_idx) = scan.variable_index {
                for (i, (name, _)) in scan.output_columns.iter().enumerate() {
                    columns
                        .props
                        .insert((var_idx, name.clone()), *offset + i as u32);
                }
            }
            *offset += scan.output_columns.len() as u32;
        }
        LogicalPlan::ScanRel(scan) => {
            if let Some(var_idx) = scan.variable_index {
                for (i, (name, _)) in scan.output_columns.iter().enumerate() {
                    columns
                        .props
                        .insert((var_idx, name.clone()), *offset + i as u32);
                }
            }
            *offset += scan.output_columns.len() as u32;
        }
        LogicalPlan::CrossProduct(cp) => {
            collect_columns(&cp.left, carried, columns, offset);
            collect_columns(&cp.right, carried, columns, offset);
        }
        LogicalPlan::HashJoin(j) => {
            collect_columns(&j.build, carried, columns, offset);
            collect_columns(&j.probe, carried, columns, offset);
        }
        LogicalPlan::Filter(f) => {
            collect_columns(&f.child, carried, columns, offset);
        }
        LogicalPlan::Unwind(u) => {
            collect_columns(&u.child, carried, columns, offset);
            // Unwind adds one column (the unwound variable).
            columns.vars.insert(u.variable_index, *offset);
            *offset += 1;
        }
        LogicalPlan::RecursiveJoin(rj) => {
            // Map child (source node) properties.
            collect_columns(&rj.child, carried, columns, offset);
            // Map dest node properties starting at current offset.
            if let Some(var_idx) = rj.dest_variable_index {
                for (i, (name, _)) in rj.dest_columns.iter().enumerate() {
                    columns
                        .props
                        .insert((var_idx, name.clone()), *offset + i as u32);
                }
            }
            *offset += rj.dest_columns.len() as u32;
        }
        LogicalPlan::Projection(_)
        | LogicalPlan::Aggregate(_)
        | LogicalPlan::OrderBy(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Distinct(_) => {
            for (key, column) in &carried.props {
                columns.props.insert(key.clone(), *offset + column);
            }
            for (variable, column) in &carried.vars {
                columns.vars.insert(*variable, *offset + column);
            }
            *offset += plan.output_schema().len() as u32;
        }
        _ => {}
    }
}

/// Whether `plan` is the output of a query part: its projection, aggregate, sort, limit or
/// distinct, or the filter of a WITH over one of those.
fn is_part_output(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Projection(_)
        | LogicalPlan::Aggregate(_)
        | LogicalPlan::OrderBy(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Distinct(_) => true,
        LogicalPlan::Filter(f) => is_part_output(&f.child),
        _ => false,
    }
}

/// Resolve the properties of node and relationship variables to the columns that hold them.
pub fn resolve_properties(
    expr: &BoundExpression,
    map: &HashMap<(u32, SmolStr), u32>,
) -> BoundExpression {
    expr.rewrite(&mut |e| resolve_property(e, map))
}

fn resolve_property(
    expr: &BoundExpression,
    map: &HashMap<(u32, SmolStr), u32>,
) -> Option<BoundExpression> {
    let BoundExpression::Property {
        object,
        property_name,
        result_type,
        ..
    } = expr
    else {
        return None;
    };
    let BoundExpression::Variable { index, .. } = object.as_ref() else {
        return None;
    };
    map.get(&(*index, property_name.clone()))
        .map(|&column| BoundExpression::Variable {
            index: column,
            result_type: result_type.clone(),
        })
}

/// Resolve variables, and the properties of node and relationship variables, to their columns.
fn resolve_columns(expr: &BoundExpression, columns: &Columns) -> BoundExpression {
    expr.rewrite(&mut |e| {
        if let Some(resolved) = resolve_property(e, &columns.props) {
            return Some(resolved);
        }
        match e {
            BoundExpression::Variable { index, result_type } => {
                columns
                    .vars
                    .get(index)
                    .map(|&column| BoundExpression::Variable {
                        index: column,
                        result_type: result_type.clone(),
                    })
            }
            _ => None,
        }
    })
}

/// Resolve the expressions of the plan tree built for this query part. The output of the previous
/// part is resolved already.
fn resolve_plan_columns(plan: LogicalPlan, map: &Columns) -> LogicalPlan {
    if map.is_empty() || is_part_output(&plan) {
        return plan;
    }
    match plan {
        LogicalPlan::Filter(f) => LogicalPlan::Filter(Box::new(LogicalFilter {
            child: resolve_plan_columns(f.child, map),
            predicate: resolve_columns(&f.predicate, map),
        })),
        LogicalPlan::CrossProduct(cp) => LogicalPlan::CrossProduct(Box::new(LogicalCrossProduct {
            left: resolve_plan_columns(cp.left, map),
            right: resolve_plan_columns(cp.right, map),
        })),
        LogicalPlan::HashJoin(j) => LogicalPlan::HashJoin(Box::new(LogicalHashJoin {
            build: resolve_plan_columns(j.build, map),
            probe: resolve_plan_columns(j.probe, map),
            build_keys: j
                .build_keys
                .iter()
                .map(|e| resolve_columns(e, map))
                .collect(),
            probe_keys: j
                .probe_keys
                .iter()
                .map(|e| resolve_columns(e, map))
                .collect(),
        })),
        LogicalPlan::RecursiveJoin(rj) => {
            LogicalPlan::RecursiveJoin(Box::new(LogicalRecursiveJoin {
                child: resolve_plan_columns(rj.child, map),
                ..*rj
            }))
        }
        LogicalPlan::Unwind(u) => LogicalPlan::Unwind(Box::new(LogicalUnwind {
            expression: resolve_columns(&u.expression, map),
            child: resolve_plan_columns(u.child, map),
            ..*u
        })),
        // Leaf nodes, and the output of the previous part, pass through
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kyu_binder::Binder;
    use kyu_catalog::{NodeTableEntry, Property, RelTableEntry};
    use kyu_common::id::{PropertyId, TableId};
    use kyu_expression::FunctionRegistry;

    fn make_catalog() -> CatalogContent {
        let mut catalog = CatalogContent::new();
        catalog
            .add_node_table(NodeTableEntry {
                table_id: TableId(0),
                name: SmolStr::new("Person"),
                properties: vec![
                    Property::new(PropertyId(0), "name", LogicalType::String, true),
                    Property::new(PropertyId(1), "age", LogicalType::Int64, false),
                ],
                primary_key_idx: 0,
                num_rows: 0,
                comment: None,
            })
            .unwrap();
        catalog
            .add_rel_table(RelTableEntry {
                table_id: TableId(1),
                name: SmolStr::new("KNOWS"),
                from_table_id: TableId(0),
                to_table_id: TableId(0),
                properties: vec![Property::new(
                    PropertyId(2),
                    "since",
                    LogicalType::Int64,
                    false,
                )],
                num_rows: 0,
                comment: None,
            })
            .unwrap();
        catalog
    }

    fn plan_query(cypher: &str, catalog: &CatalogContent) -> KyuResult<LogicalPlan> {
        let result = kyu_parser::parse(cypher);
        let stmt = result
            .ast
            .ok_or_else(|| KyuError::Binder(format!("parse failed: {:?}", result.errors)))?;
        let mut binder = Binder::new(catalog.clone(), FunctionRegistry::with_builtins());
        let bound = binder.bind(&stmt)?;
        build_plan(&bound, catalog)
    }

    #[test]
    fn plan_standalone_return() {
        let catalog = make_catalog();
        let plan = plan_query("RETURN 1 AS x", &catalog).unwrap();
        assert!(matches!(plan, LogicalPlan::Projection(_)));
    }

    #[test]
    fn plan_standalone_return_multiple() {
        let catalog = make_catalog();
        let plan = plan_query("RETURN 1 AS x, 'hello' AS y", &catalog).unwrap();
        if let LogicalPlan::Projection(p) = &plan {
            assert_eq!(p.expressions.len(), 2);
            assert_eq!(p.aliases.len(), 2);
        } else {
            panic!("expected Projection");
        }
    }

    #[test]
    fn plan_match_return() {
        let catalog = make_catalog();
        let plan = plan_query("MATCH (p:Person) RETURN p.name", &catalog).unwrap();
        // Should be Projection(ScanNode)
        assert!(matches!(plan, LogicalPlan::Projection(_)));
        if let LogicalPlan::Projection(p) = &plan {
            assert!(matches!(p.child, LogicalPlan::ScanNode(_)));
        }
    }

    #[test]
    fn plan_match_where_return() {
        let catalog = make_catalog();
        let plan = plan_query("MATCH (p:Person) WHERE p.age > 30 RETURN p.name", &catalog).unwrap();
        // Should be Projection(Filter(ScanNode))
        assert!(matches!(plan, LogicalPlan::Projection(_)));
        if let LogicalPlan::Projection(p) = &plan {
            assert!(matches!(p.child, LogicalPlan::Filter(_)));
        }
    }

    #[test]
    fn plan_match_relationship() {
        let catalog = make_catalog();
        let plan = plan_query(
            "MATCH (a:Person)-[k:KNOWS]->(b:Person) RETURN a.name, b.name",
            &catalog,
        )
        .unwrap();
        // Should have joins in the tree.
        assert!(matches!(plan, LogicalPlan::Projection(_)));
    }

    #[test]
    fn plan_count_star() {
        let catalog = make_catalog();
        let plan = plan_query("MATCH (p:Person) RETURN count(*) AS cnt", &catalog).unwrap();
        // Should be Aggregate(ScanNode)
        assert!(matches!(plan, LogicalPlan::Aggregate(_)));
        if let LogicalPlan::Aggregate(a) = &plan {
            assert_eq!(a.aggregates.len(), 1);
            assert_eq!(a.aggregates[0].function_name.as_str(), "count");
            assert!(a.group_by.is_empty());
        }
    }

    #[test]
    fn plan_group_by_aggregate() {
        let catalog = make_catalog();
        let plan = plan_query("MATCH (p:Person) RETURN p.name, count(*) AS cnt", &catalog).unwrap();
        assert!(matches!(plan, LogicalPlan::Aggregate(_)));
        if let LogicalPlan::Aggregate(a) = &plan {
            assert_eq!(a.group_by.len(), 1);
            assert_eq!(a.aggregates.len(), 1);
        }
    }

    #[test]
    fn plan_order_by_limit() {
        let catalog = make_catalog();
        let plan = plan_query(
            "MATCH (p:Person) RETURN p.name ORDER BY p.name LIMIT 5",
            &catalog,
        )
        .unwrap();
        // Should be Limit(OrderBy(Projection(ScanNode)))
        assert!(matches!(plan, LogicalPlan::Limit(_)));
        if let LogicalPlan::Limit(l) = &plan {
            assert_eq!(l.limit, Some(5));
            assert!(matches!(l.child, LogicalPlan::OrderBy(_)));
        }
    }

    #[test]
    fn plan_distinct() {
        let catalog = make_catalog();
        let plan = plan_query("MATCH (p:Person) RETURN DISTINCT p.name", &catalog).unwrap();
        // Distinct should wrap the projection.
        assert!(matches!(plan, LogicalPlan::Distinct(_)));
    }

    #[test]
    fn plan_unwind() {
        let catalog = make_catalog();
        let plan = plan_query("UNWIND [1, 2, 3] AS x RETURN x", &catalog).unwrap();
        // Should be Projection(Unwind(Empty))
        assert!(matches!(plan, LogicalPlan::Projection(_)));
        if let LogicalPlan::Projection(p) = &plan {
            assert!(matches!(p.child, LogicalPlan::Unwind(_)));
        }
    }

    #[test]
    fn plan_with_chaining() {
        let catalog = make_catalog();
        let plan =
            plan_query("MATCH (p:Person) WITH p.name AS name RETURN name", &catalog).unwrap();
        // The result should be a Projection.
        assert!(matches!(plan, LogicalPlan::Projection(_)));
    }

    #[test]
    fn plan_skip_limit() {
        let catalog = make_catalog();
        let plan = plan_query("MATCH (p:Person) RETURN p.name SKIP 1 LIMIT 2", &catalog).unwrap();
        assert!(matches!(plan, LogicalPlan::Limit(_)));
        if let LogicalPlan::Limit(l) = &plan {
            assert_eq!(l.skip, Some(1));
            assert_eq!(l.limit, Some(2));
        }
    }

    #[test]
    fn plan_sum_aggregate() {
        let catalog = make_catalog();
        let plan = plan_query("MATCH (p:Person) RETURN sum(p.age) AS total", &catalog).unwrap();
        assert!(matches!(plan, LogicalPlan::Aggregate(_)));
        if let LogicalPlan::Aggregate(a) = &plan {
            assert_eq!(a.aggregates.len(), 1);
            assert_eq!(a.aggregates[0].function_name.as_str(), "sum");
            assert!(a.aggregates[0].arg.is_some());
        }
    }

    #[test]
    fn plan_create() {
        let catalog = make_catalog();
        let plan = plan_query("CREATE (p:Person {name: 'Alice'})", &catalog).unwrap();
        assert!(matches!(plan, LogicalPlan::CreateNode(_)));
    }

    #[test]
    fn plan_return_arithmetic() {
        let catalog = make_catalog();
        let plan = plan_query("RETURN 1 + 2 AS sum", &catalog).unwrap();
        assert!(matches!(plan, LogicalPlan::Projection(_)));
        if let LogicalPlan::Projection(p) = &plan {
            assert_eq!(p.aliases[0].as_str(), "sum");
        }
    }

    #[test]
    fn contains_aggregate_countstar() {
        assert!(contains_aggregate(&BoundExpression::CountStar));
    }

    #[test]
    fn contains_aggregate_literal_false() {
        assert!(!contains_aggregate(&BoundExpression::Literal {
            value: kyu_types::TypedValue::Int64(1),
            result_type: LogicalType::Int64,
        }));
    }

    #[test]
    fn contains_aggregate_function_call() {
        assert!(contains_aggregate(&BoundExpression::FunctionCall {
            function_id: kyu_expression::FunctionId(0),
            function_name: SmolStr::new("count"),
            args: vec![],
            distinct: false,
            result_type: LogicalType::Int64,
        }));
    }
}

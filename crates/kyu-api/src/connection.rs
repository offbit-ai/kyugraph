//! Connection — executes Cypher queries and DDL against a Database.

use std::sync::{Arc, RwLock};

use std::collections::HashMap;

use std::time::Instant;

use kyu_binder::{
    BindContext, Binder, BoundMatchClause, BoundNodePattern, BoundPatternElement, BoundQuery,
    BoundReadingClause, BoundStatement, BoundUpdatingClause,
};
use kyu_catalog::{Catalog, NodeTableEntry, Property, RelTableEntry};
use kyu_common::id::TableId;
use kyu_common::{KyuError, KyuResult};
use kyu_delta::{DeltaBatch, DeltaStats, GraphDelta};
use kyu_executor::{ExecutionContext, QueryResult, Storage, execute};
use kyu_expression::{FunctionRegistry, evaluate, evaluate_constant};
use kyu_planner::{build_query_plan, optimize, resolve_properties};
use kyu_transaction::{Checkpointer, TransactionManager, TransactionType, Wal};
use kyu_types::{LogicalType, TypedValue};
use smol_str::SmolStr;

use crate::storage::NodeGroupStorage;

/// A connection to a KyuGraph database.
///
/// Connections share catalog and storage via `Arc`. Each query gets a
/// consistent catalog snapshot for binding and planning; DDL mutates
/// both catalog and storage atomically. Every query is wrapped in a
/// transaction for crash safety and isolation.
pub struct Connection {
    catalog: Arc<Catalog>,
    storage: Arc<RwLock<NodeGroupStorage>>,
    txn_mgr: Arc<TransactionManager>,
    wal: Arc<Wal>,
    checkpointer: Arc<Checkpointer>,
    extensions: Arc<Vec<Box<dyn kyu_extension::Extension>>>,
    #[cfg(feature = "jit")]
    jit_cache: Arc<kyu_executor::jit::ExpressionCache>,
}

impl Connection {
    pub(crate) fn new(
        catalog: Arc<Catalog>,
        storage: Arc<RwLock<NodeGroupStorage>>,
        txn_mgr: Arc<TransactionManager>,
        wal: Arc<Wal>,
        checkpointer: Arc<Checkpointer>,
        extensions: Arc<Vec<Box<dyn kyu_extension::Extension>>>,
        #[cfg(feature = "jit")] jit_cache: Arc<kyu_executor::jit::ExpressionCache>,
    ) -> Self {
        Self {
            catalog,
            storage,
            txn_mgr,
            wal,
            checkpointer,
            extensions,
            #[cfg(feature = "jit")]
            jit_cache,
        }
    }

    /// Execute a Cypher statement, returning a QueryResult.
    ///
    /// Each statement is wrapped in a transaction: read-only queries get a
    /// `ReadOnly` transaction, write queries get a `Write` transaction.
    /// The transaction is committed on success and rolled back on error.
    pub fn query(&self, cypher: &str) -> KyuResult<QueryResult> {
        self.query_internal(cypher, BindContext::empty())
    }

    /// Execute a Cypher statement with parameter bindings for `$param` placeholders.
    ///
    /// Parameters are resolved to literal values at bind time, before planning
    /// and execution. This is the preferred way to pass dynamic values safely.
    ///
    /// ```ignore
    /// use std::collections::HashMap;
    /// use kyu_types::TypedValue;
    ///
    /// let mut params = HashMap::new();
    /// params.insert("min_age".to_string(), TypedValue::Int64(25));
    /// let result = conn.query_with_params(
    ///     "MATCH (p:Person) WHERE p.age > $min_age RETURN p.name",
    ///     params,
    /// ).unwrap();
    /// ```
    pub fn query_with_params(
        &self,
        cypher: &str,
        params: HashMap<String, TypedValue>,
    ) -> KyuResult<QueryResult> {
        let ctx = BindContext {
            params: params
                .into_iter()
                .map(|(k, v)| (SmolStr::new(k), v))
                .collect(),
            env: HashMap::new(),
        };
        self.query_internal(cypher, ctx)
    }

    /// Full VM-style execution with both `$param` bindings and `env()` values.
    ///
    /// The Cypher evaluator is treated like a virtual machine: it accepts a
    /// query string plus two context maps that are resolved before planning:
    ///
    /// - `params`: `$param` placeholders → `TypedValue`
    /// - `env`: `env('KEY')` lookups → `TypedValue`
    ///
    /// ```ignore
    /// use std::collections::HashMap;
    /// use kyu_types::TypedValue;
    ///
    /// let mut params = HashMap::new();
    /// params.insert("name".to_string(), TypedValue::String("Alice".into()));
    /// let mut env = HashMap::new();
    /// env.insert("PREFIX".to_string(), TypedValue::String("graph_".into()));
    /// let result = conn.execute(
    ///     "MATCH (p:Person) WHERE p.name = $name RETURN p.name",
    ///     params,
    ///     env,
    /// ).unwrap();
    /// ```
    pub fn execute(
        &self,
        cypher: &str,
        params: HashMap<String, TypedValue>,
        env: HashMap<String, TypedValue>,
    ) -> KyuResult<QueryResult> {
        let ctx = BindContext {
            params: params
                .into_iter()
                .map(|(k, v)| (SmolStr::new(k), v))
                .collect(),
            env: env.into_iter().map(|(k, v)| (SmolStr::new(k), v)).collect(),
        };
        self.query_internal(cypher, ctx)
    }

    fn query_internal(&self, cypher: &str, ctx: BindContext) -> KyuResult<QueryResult> {
        // Fast path: CHECKPOINT command.
        if cypher.trim().eq_ignore_ascii_case("CHECKPOINT")
            || cypher.trim().eq_ignore_ascii_case("CHECKPOINT;")
        {
            self.checkpointer
                .checkpoint()
                .map_err(|e| KyuError::Transaction(format!("checkpoint failed: {e}")))?;
            return Ok(QueryResult::new(vec![], vec![]));
        }

        // Fast path: CALL ext.proc(...) routing to extensions.
        if let Some(result) = self.try_call_extension(cypher)? {
            return Ok(result);
        }

        // 1. Parse
        let parse_result = kyu_parser::parse(cypher);
        let stmt = parse_result
            .ast
            .ok_or_else(|| KyuError::Parser(format!("{:?}", parse_result.errors)))?;

        // 2. Bind (against a catalog snapshot)
        let catalog_snapshot = self.catalog.read();
        let mut binder =
            Binder::new(catalog_snapshot, FunctionRegistry::with_builtins()).with_context(ctx);
        let bound = binder.bind(&stmt)?;

        // 3. Determine if this is a write operation and/or DDL.
        let is_ddl = matches!(
            &bound,
            BoundStatement::CreateNodeTable(_)
                | BoundStatement::CreateRelTable(_)
                | BoundStatement::Drop(_)
        );
        let is_write = match &bound {
            BoundStatement::Query(q) => self.is_standalone_dml(q) || self.has_match_mutations(q),
            BoundStatement::CopyFrom(_) | BoundStatement::LoadFrom(_) => true,
            _ => is_ddl,
        };

        // 4. Begin transaction.
        let txn_type = if is_write {
            TransactionType::Write
        } else {
            TransactionType::ReadOnly
        };
        let mut txn = self
            .txn_mgr
            .begin(txn_type)
            .map_err(|e| KyuError::Transaction(e.to_string()))?;

        // 5. Execute within the transaction.
        let result = self.execute_bound(bound);

        // 6. Commit on success, rollback on error.
        match &result {
            Ok(_) => {
                // For DDL, snapshot the catalog to WAL for crash recovery.
                if is_ddl {
                    let snapshot = self.catalog.read().serialize_json();
                    txn.log_catalog_snapshot(snapshot.into_bytes());
                }
                self.txn_mgr
                    .commit(&mut txn, &self.wal, |_, _| {})
                    .map_err(|e| KyuError::Transaction(e.to_string()))?;
                // Auto-checkpoint after write commits if WAL exceeds threshold.
                if is_write {
                    let _ = self.checkpointer.try_checkpoint();
                }
            }
            Err(_) => {
                let _ = self.txn_mgr.rollback(&mut txn, |_| {});
            }
        }

        result
    }

    /// Route a bound statement to the appropriate executor.
    fn execute_bound(&self, bound: BoundStatement) -> KyuResult<QueryResult> {
        match bound {
            BoundStatement::Query(query) => {
                if self.is_standalone_dml(&query) {
                    return self.exec_dml(&query);
                }
                if self.has_match_mutations(&query) {
                    return self.exec_match_dml(&query);
                }
                let catalog_snapshot = self.catalog.read();
                let plan = build_query_plan(&query, &catalog_snapshot)?;
                let plan = optimize(plan, &catalog_snapshot);
                let storage_guard = self.storage.read().unwrap();
                #[cfg(feature = "jit")]
                let ctx = ExecutionContext::with_jit_cache(
                    catalog_snapshot,
                    &*storage_guard,
                    Arc::clone(&self.jit_cache),
                );
                #[cfg(not(feature = "jit"))]
                let ctx = ExecutionContext::new(catalog_snapshot, &*storage_guard);
                execute(&plan, &query.output_schema, &ctx)
            }
            BoundStatement::CreateNodeTable(create) => self.exec_create_node_table(&create),
            BoundStatement::CreateRelTable(create) => self.exec_create_rel_table(&create),
            BoundStatement::Drop(drop) => self.exec_drop(&drop),
            BoundStatement::CopyFrom(copy) => self.exec_copy_from(&copy),
            BoundStatement::LoadFrom(load) => self.exec_load_from(&load),
            _ => Err(KyuError::NotImplemented(
                "statement type not yet supported".into(),
            )),
        }
    }

    // ---- DML execution ----

    /// Returns true if the query has no reading clauses (standalone CREATE, CREATE...RETURN).
    fn is_standalone_dml(&self, query: &BoundQuery) -> bool {
        query
            .parts
            .iter()
            .all(|part| part.reading_clauses.is_empty() && !part.updating_clauses.is_empty())
    }

    /// Execute a standalone DML statement (CREATE nodes/rels, with optional RETURN).
    fn exec_dml(&self, query: &BoundQuery) -> KyuResult<QueryResult> {
        let catalog_snapshot = self.catalog.read();

        for part in &query.parts {
            // Track created nodes for potential RETURN projection.
            let mut created_nodes: Vec<(Option<u32>, TableId, Vec<TypedValue>)> = Vec::new();

            for clause in &part.updating_clauses {
                match clause {
                    BoundUpdatingClause::Create(patterns) => {
                        for pattern in patterns {
                            for element in &pattern.elements {
                                match element {
                                    BoundPatternElement::Node(node) => {
                                        let values =
                                            self.exec_create_node(node, &catalog_snapshot)?;
                                        created_nodes.push((
                                            node.variable_index,
                                            node.table_id,
                                            values,
                                        ));
                                    }
                                    BoundPatternElement::Relationship(_rel) => {
                                        return Err(KyuError::NotImplemented(
                                            "CREATE relationship not yet supported".into(),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                    BoundUpdatingClause::Set(_) => {
                        return Err(KyuError::NotImplemented(
                            "standalone SET without MATCH".into(),
                        ));
                    }
                    BoundUpdatingClause::Delete(_) => {
                        return Err(KyuError::NotImplemented(
                            "standalone DELETE without MATCH".into(),
                        ));
                    }
                }
            }

            // Handle RETURN projection if present.
            if let Some(ref proj) = part.projection {
                let mut prop_map: HashMap<(u32, SmolStr), u32> = HashMap::new();
                let mut combined_values: Vec<TypedValue> = Vec::new();
                let mut offset = 0u32;

                for (var_idx, table_id, values) in &created_nodes {
                    if let Some(entry) = catalog_snapshot.find_by_id(*table_id) {
                        if let Some(vi) = var_idx {
                            for (i, prop) in entry.properties().iter().enumerate() {
                                prop_map.insert((*vi, prop.name.clone()), offset + i as u32);
                            }
                        }
                        offset += entry.properties().len() as u32;
                    }
                    combined_values.extend(values.iter().cloned());
                }

                let col_names: Vec<SmolStr> =
                    proj.items.iter().map(|item| item.alias.clone()).collect();
                let col_types: Vec<LogicalType> = proj
                    .items
                    .iter()
                    .map(|item| item.expression.result_type().clone())
                    .collect();

                let mut row: Vec<TypedValue> = Vec::with_capacity(proj.items.len());
                for item in &proj.items {
                    let resolved = resolve_properties(&item.expression, &prop_map);
                    let value = evaluate(&resolved, combined_values.as_slice())?;
                    row.push(value);
                }

                let mut result = QueryResult::new(col_names, col_types);
                result.push_row(row);
                return Ok(result);
            }
        }

        Ok(QueryResult::new(vec![], vec![]))
    }

    /// Insert a single node row into storage based on a CREATE pattern.
    /// Returns the created values in catalog property order.
    fn exec_create_node(
        &self,
        node: &BoundNodePattern,
        catalog: &kyu_catalog::CatalogContent,
    ) -> KyuResult<Vec<TypedValue>> {
        let entry = catalog
            .find_by_id(node.table_id)
            .ok_or_else(|| KyuError::Catalog(format!("table {:?} not found", node.table_id)))?;
        let properties = entry.properties();

        let mut values = Vec::with_capacity(properties.len());
        for prop in properties {
            let value = if let Some((_pid, expr)) =
                node.properties.iter().find(|(pid, _)| *pid == prop.id)
            {
                evaluate_constant(expr)?
            } else {
                TypedValue::Null
            };
            values.push(value);
        }

        self.storage
            .write()
            .unwrap()
            .insert_row(node.table_id, &values)?;

        Ok(values)
    }

    /// Returns true if the query has both MATCH (reading) and SET/DELETE (updating) clauses.
    fn has_match_mutations(&self, query: &BoundQuery) -> bool {
        query
            .parts
            .iter()
            .any(|part| !part.reading_clauses.is_empty() && !part.updating_clauses.is_empty())
    }

    /// Execute MATCH...SET/DELETE/CREATE: scan, filter, then mutate.
    ///
    /// Supports multiple chained MATCH clauses (e.g. MATCH (a:X) WHERE ...
    /// MATCH (b:Y) WHERE ... CREATE (a)-[:REL]->(b)).
    fn exec_match_dml(&self, query: &BoundQuery) -> KyuResult<QueryResult> {
        let catalog_snapshot = self.catalog.read();

        for part in &query.parts {
            // Collect all MATCH clauses in this part.
            let match_clauses: Vec<&BoundMatchClause> = part
                .reading_clauses
                .iter()
                .filter_map(|c| match c {
                    BoundReadingClause::Match(m) => Some(m),
                    _ => None,
                })
                .collect();

            if match_clauses.is_empty() {
                return Err(KyuError::NotImplemented(
                    "MATCH...mutation requires at least one MATCH clause".into(),
                ));
            }

            // Build combined result: for each MATCH clause, scan + filter
            // and store matched rows indexed by variable_index.
            // Each "binding" maps variable_index → row values.
            let mut bindings: Vec<HashMap<u32, Vec<TypedValue>>> = vec![HashMap::new()];
            let mut prop_map: HashMap<(u32, SmolStr), u32> = HashMap::new();
            let mut global_offset = 0u32;

            for mc in &match_clauses {
                // Extract ALL node patterns from all patterns in this clause.
                // Supports both separate MATCH clauses and comma-separated
                // patterns: MATCH (a), (b) or MATCH (a) MATCH (b).
                let nodes: Vec<&BoundNodePattern> = mc
                    .patterns
                    .iter()
                    .flat_map(|p| p.elements.iter())
                    .filter_map(|e| match e {
                        BoundPatternElement::Node(n) => Some(n),
                        _ => None,
                    })
                    .collect();

                if nodes.is_empty() {
                    return Err(KyuError::NotImplemented(
                        "MATCH clause must contain at least one node pattern".into(),
                    ));
                }

                // Register properties for ALL nodes first (needed for WHERE).
                for node in &nodes {
                    let entry = catalog_snapshot.find_by_id(node.table_id).ok_or_else(|| {
                        KyuError::Catalog(format!("table {:?} not found", node.table_id))
                    })?;
                    if let Some(vi) = node.variable_index {
                        for (i, p) in entry.properties().iter().enumerate() {
                            prop_map.insert((vi, p.name.clone()), global_offset + i as u32);
                        }
                    }
                    global_offset += entry.properties().len() as u32;
                }

                // Scan + inline-filter + cross-product for each node pattern.
                for node in &nodes {
                    let table_id = node.table_id;
                    let var_idx = node.variable_index;
                    let entry = catalog_snapshot.find_by_id(table_id).unwrap();
                    let properties = entry.properties();
                    let rows = self.storage.read().unwrap().scan_rows(table_id)?;

                    // Cross-product with existing bindings, applying inline
                    // property filters (e.g., {id: 'vendor-aaa'}).
                    let mut new_bindings = Vec::new();
                    for existing in &bindings {
                        'row: for (_row_idx, row_values) in &rows {
                            // Check inline property predicates.
                            for (prop_id, expected_expr) in &node.properties {
                                if let Some(ci) = properties.iter().position(|p| p.id == *prop_id)
                                    && let Ok(expected) = evaluate_constant(expected_expr)
                                    && row_values[ci] != expected
                                {
                                    continue 'row;
                                }
                            }

                            let mut binding = existing.clone();
                            if let Some(vi) = var_idx {
                                binding.insert(vi, row_values.clone());
                            }
                            new_bindings.push(binding);
                        }
                    }
                    bindings = new_bindings;
                }

                // Apply WHERE clause after all nodes in this clause are matched.
                if let Some(ref where_expr) = mc.where_clause {
                    let resolved_where = resolve_properties(where_expr, &prop_map);
                    let mut filtered = Vec::new();
                    for binding in &bindings {
                        let mut combined = Vec::new();
                        let mut entries: Vec<(u32, &Vec<TypedValue>)> =
                            binding.iter().map(|(&k, v)| (k, v)).collect();
                        entries.sort_by_key(|(k, _)| *k);
                        for (_, vals) in &entries {
                            combined.extend(vals.iter().cloned());
                        }
                        let result = evaluate(&resolved_where, combined.as_slice())?;
                        if result == TypedValue::Bool(true) {
                            filtered.push(binding.clone());
                        }
                    }
                    bindings = filtered;
                }
            }

            // Now process updating clauses for each binding.
            let mut set_mutations: Vec<(TableId, u64, usize, TypedValue)> = Vec::new();
            let mut delete_rows: Vec<(TableId, u64)> = Vec::new();
            let mut rel_inserts: Vec<(TableId, Vec<TypedValue>)> = Vec::new();

            for binding in &bindings {
                // Build combined flat tuple for expression evaluation.
                let mut combined = Vec::new();
                let mut entries: Vec<(u32, &Vec<TypedValue>)> =
                    binding.iter().map(|(&k, v)| (k, v)).collect();
                entries.sort_by_key(|(k, _)| *k);
                for (_, vals) in &entries {
                    combined.extend(vals.iter().cloned());
                }

                for clause in &part.updating_clauses {
                    match clause {
                        BoundUpdatingClause::Set(items) => {
                            // For SET, we need the first MATCH clause's table.
                            let (table_id, _) = self.extract_match_node(match_clauses[0])?;
                            let entry = catalog_snapshot.find_by_id(table_id).unwrap();
                            let properties = entry.properties();
                            let rows = self.storage.read().unwrap().scan_rows(table_id)?;
                            // Find the matching row by PK comparison.
                            let first_var =
                                match_clauses[0].patterns[0].elements.iter().find_map(|e| {
                                    if let BoundPatternElement::Node(n) = e {
                                        n.variable_index
                                    } else {
                                        None
                                    }
                                });
                            if let Some(vi) = first_var
                                && let Some(var_vals) = binding.get(&vi)
                            {
                                for (row_idx, row_values) in &rows {
                                    if row_values == var_vals {
                                        for item in items {
                                            let resolved_value =
                                                resolve_properties(&item.value, &prop_map);
                                            let new_value =
                                                evaluate(&resolved_value, combined.as_slice())?;
                                            let col_idx = properties
                                                .iter()
                                                .position(|p| p.id == item.property_id)
                                                .ok_or_else(|| {
                                                    KyuError::Storage(format!(
                                                        "property {:?} not found",
                                                        item.property_id
                                                    ))
                                                })?;
                                            set_mutations
                                                .push((table_id, *row_idx, col_idx, new_value));
                                        }
                                        break;
                                    }
                                }
                            }
                        }
                        BoundUpdatingClause::Delete(_) => {
                            let (table_id, _) = self.extract_match_node(match_clauses[0])?;
                            let rows = self.storage.read().unwrap().scan_rows(table_id)?;
                            let first_var =
                                match_clauses[0].patterns[0].elements.iter().find_map(|e| {
                                    if let BoundPatternElement::Node(n) = e {
                                        n.variable_index
                                    } else {
                                        None
                                    }
                                });
                            if let Some(vi) = first_var
                                && let Some(var_vals) = binding.get(&vi)
                            {
                                for (row_idx, row_values) in &rows {
                                    if row_values == var_vals {
                                        delete_rows.push((table_id, *row_idx));
                                        break;
                                    }
                                }
                            }
                        }
                        BoundUpdatingClause::Create(patterns) => {
                            for pattern in patterns {
                                self.exec_create_in_binding(
                                    pattern,
                                    binding,
                                    &catalog_snapshot,
                                    &mut rel_inserts,
                                )?;
                            }
                        }
                    }
                }
            }

            // Phase 2: Write — apply mutations.
            let mut storage = self.storage.write().unwrap();
            for (table_id, row_idx, col_idx, value) in &set_mutations {
                storage.update_cell(*table_id, *row_idx, *col_idx, value)?;
            }
            for (table_id, row_idx) in &delete_rows {
                storage.delete_row(*table_id, *row_idx)?;
            }
            for (table_id, values) in &rel_inserts {
                storage.insert_row(*table_id, values)?;
            }
        }

        Ok(QueryResult::new(vec![], vec![]))
    }

    /// Execute CREATE patterns within a binding (matched variable → row values).
    /// Handles relationship creation: extracts src/dst PK from bound variables.
    fn exec_create_in_binding(
        &self,
        pattern: &kyu_binder::BoundPattern,
        binding: &HashMap<u32, Vec<TypedValue>>,
        catalog: &kyu_catalog::CatalogContent,
        rel_inserts: &mut Vec<(TableId, Vec<TypedValue>)>,
    ) -> KyuResult<()> {
        let elements = &pattern.elements;
        let mut i = 0;
        while i < elements.len() {
            match &elements[i] {
                BoundPatternElement::Node(_node) => {
                    // Node in CREATE within MATCH context is a reference to an
                    // already-matched variable — no new node creation needed.
                    i += 1;
                }
                BoundPatternElement::Relationship(rel) => {
                    // Expect: Node(src), Rel, Node(dst)
                    let src_var = if i > 0 {
                        if let BoundPatternElement::Node(n) = &elements[i - 1] {
                            n.variable_index
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    let dst_var = if i + 1 < elements.len() {
                        if let BoundPatternElement::Node(n) = &elements[i + 1] {
                            n.variable_index
                        } else {
                            None
                        }
                    } else {
                        None
                    };

                    let src_vi = src_var.ok_or_else(|| {
                        KyuError::Runtime("CREATE rel: cannot resolve source node".into())
                    })?;
                    let dst_vi = dst_var.ok_or_else(|| {
                        KyuError::Runtime("CREATE rel: cannot resolve destination node".into())
                    })?;

                    let src_vals = binding.get(&src_vi).ok_or_else(|| {
                        KyuError::Runtime(format!(
                            "CREATE rel: source var {src_vi} not in bindings"
                        ))
                    })?;
                    let dst_vals = binding.get(&dst_vi).ok_or_else(|| {
                        KyuError::Runtime(format!("CREATE rel: dest var {dst_vi} not in bindings"))
                    })?;

                    // Look up the rel table entry to find src/dst node tables.
                    let rel_entry = catalog
                        .find_by_id(rel.table_id)
                        .and_then(|e| e.as_rel_table())
                        .ok_or_else(|| {
                            KyuError::Catalog(format!("rel table {:?} not found", rel.table_id))
                        })?;

                    let src_node_entry = catalog
                        .find_by_id(rel_entry.from_table_id)
                        .and_then(|e| e.as_node_table())
                        .ok_or_else(|| KyuError::Catalog("source node table not found".into()))?;
                    let dst_node_entry = catalog
                        .find_by_id(rel_entry.to_table_id)
                        .and_then(|e| e.as_node_table())
                        .ok_or_else(|| KyuError::Catalog("dest node table not found".into()))?;

                    // Extract primary key values from matched rows.
                    let src_pk = src_vals[src_node_entry.primary_key_idx].clone();
                    let dst_pk = dst_vals[dst_node_entry.primary_key_idx].clone();

                    // Build rel row: [src_pk, dst_pk, ...user_properties]
                    let mut values = vec![src_pk, dst_pk];
                    let rel_properties = rel_entry.properties.as_slice();
                    for prop in rel_properties {
                        let value = if let Some((_pid, expr)) =
                            rel.properties.iter().find(|(pid, _)| *pid == prop.id)
                        {
                            evaluate_constant(expr)?
                        } else {
                            TypedValue::Null
                        };
                        values.push(value);
                    }

                    rel_inserts.push((rel.table_id, values));
                    i += 1;
                }
            }
        }
        Ok(())
    }

    /// Extract the single node table_id and variable_index from a MATCH clause.
    fn extract_match_node(
        &self,
        match_clause: &BoundMatchClause,
    ) -> KyuResult<(TableId, Option<u32>)> {
        for pattern in &match_clause.patterns {
            for element in &pattern.elements {
                if let BoundPatternElement::Node(node) = element {
                    return Ok((node.table_id, node.variable_index));
                }
            }
        }
        Err(KyuError::NotImplemented(
            "MATCH clause must contain at least one node pattern".into(),
        ))
    }

    // ---- Delta Fast Path ----

    /// Apply a batch of conflict-free, idempotent upserts that bypass OCC.
    ///
    /// All deltas in the batch commit atomically via a single WAL append.
    /// Semantics are "last write wins" — safe only when upsert semantics
    /// are acceptable (ingestion pipelines, agentic code graphs, document
    /// processing).
    pub fn apply_delta(&self, batch: DeltaBatch) -> KyuResult<DeltaStats> {
        let start = Instant::now();
        let mut stats = DeltaStats {
            total_deltas: batch.len() as u64,
            ..DeltaStats::default()
        };

        // Begin a write transaction for WAL serialization.
        let mut txn = self
            .txn_mgr
            .begin(TransactionType::Write)
            .map_err(|e| KyuError::Transaction(e.to_string()))?;

        let catalog = self.catalog.read();
        let mut storage = self.storage.write().unwrap();

        for delta in batch.iter() {
            match delta {
                GraphDelta::UpsertNode {
                    key,
                    labels: _,
                    props,
                } => {
                    let entry = catalog.find_by_name(key.label.as_str()).ok_or_else(|| {
                        KyuError::Catalog(format!("node table '{}' not found", key.label))
                    })?;
                    let node_entry = entry.as_node_table().ok_or_else(|| {
                        KyuError::Catalog(format!("'{}' is not a node table", key.label))
                    })?;
                    let table_id = node_entry.table_id;
                    let pk_col_idx = node_entry.primary_key_idx;
                    let pk_type = &node_entry.properties[pk_col_idx].data_type;
                    let pk_value = parse_primary_key(key.primary_key.as_str(), pk_type)?;

                    let existing = find_row_by_pk(&storage, table_id, pk_col_idx, &pk_value)?;

                    if let Some(row_idx) = existing {
                        // UPDATE: merge properties (unmentioned props unchanged).
                        for (prop_name, value) in props {
                            if let Some(col_idx) =
                                find_property_index(node_entry, prop_name.as_str())
                            {
                                storage.update_cell(table_id, row_idx, col_idx, value)?;
                            }
                        }
                        stats.nodes_updated += 1;
                    } else {
                        // INSERT: build full row with PK + props, nulls for absent columns.
                        let values = build_node_row(node_entry, &pk_value, props);
                        storage.insert_row(table_id, &values)?;
                        stats.nodes_created += 1;
                    }
                }

                GraphDelta::UpsertEdge {
                    src,
                    rel_type,
                    dst,
                    props,
                } => {
                    let entry = catalog.find_by_name(rel_type.as_str()).ok_or_else(|| {
                        KyuError::Catalog(format!("rel table '{}' not found", rel_type))
                    })?;
                    let rel_entry = entry.as_rel_table().ok_or_else(|| {
                        KyuError::Catalog(format!("'{}' is not a rel table", rel_type))
                    })?;
                    let rel_table_id = rel_entry.table_id;

                    // Resolve src/dst primary key types from their node tables.
                    let src_node = catalog
                        .find_by_name(src.label.as_str())
                        .and_then(|e| e.as_node_table())
                        .ok_or_else(|| {
                            KyuError::Catalog(format!("node table '{}' not found", src.label))
                        })?;
                    let dst_node = catalog
                        .find_by_name(dst.label.as_str())
                        .and_then(|e| e.as_node_table())
                        .ok_or_else(|| {
                            KyuError::Catalog(format!("node table '{}' not found", dst.label))
                        })?;

                    let src_pk_type = &src_node.properties[src_node.primary_key_idx].data_type;
                    let dst_pk_type = &dst_node.properties[dst_node.primary_key_idx].data_type;
                    let src_pk = parse_primary_key(src.primary_key.as_str(), src_pk_type)?;
                    let dst_pk = parse_primary_key(dst.primary_key.as_str(), dst_pk_type)?;

                    // Rel table storage schema: [src_key, dst_key, ...user_props]
                    let existing = find_edge_row(&storage, rel_table_id, &src_pk, &dst_pk)?;

                    if let Some(row_idx) = existing {
                        // UPDATE: merge edge properties (offset by 2 for src/dst key cols).
                        for (prop_name, value) in props {
                            if let Some(prop_idx) =
                                find_rel_property_index(rel_entry, prop_name.as_str())
                            {
                                let col_idx = prop_idx + 2; // skip src_key, dst_key columns
                                storage.update_cell(rel_table_id, row_idx, col_idx, value)?;
                            }
                        }
                        stats.edges_updated += 1;
                    } else {
                        // INSERT: [src_pk, dst_pk, ...props]
                        let values = build_edge_row(rel_entry, &src_pk, &dst_pk, props);
                        storage.insert_row(rel_table_id, &values)?;
                        stats.edges_created += 1;
                    }
                }

                GraphDelta::DeleteNode { key } => {
                    let entry = catalog
                        .find_by_name(key.label.as_str())
                        .and_then(|e| e.as_node_table())
                        .ok_or_else(|| {
                            KyuError::Catalog(format!("node table '{}' not found", key.label))
                        })?;
                    let table_id = entry.table_id;
                    let pk_col_idx = entry.primary_key_idx;
                    let pk_type = &entry.properties[pk_col_idx].data_type;
                    let pk_value = parse_primary_key(key.primary_key.as_str(), pk_type)?;

                    if let Some(row_idx) =
                        find_row_by_pk(&storage, table_id, pk_col_idx, &pk_value)?
                    {
                        storage.delete_row(table_id, row_idx)?;
                        stats.nodes_deleted += 1;
                    }
                }

                GraphDelta::DeleteEdge { src, rel_type, dst } => {
                    let rel_entry = catalog
                        .find_by_name(rel_type.as_str())
                        .and_then(|e| e.as_rel_table())
                        .ok_or_else(|| {
                            KyuError::Catalog(format!("rel table '{}' not found", rel_type))
                        })?;
                    let rel_table_id = rel_entry.table_id;

                    let src_node = catalog
                        .find_by_name(src.label.as_str())
                        .and_then(|e| e.as_node_table())
                        .ok_or_else(|| {
                            KyuError::Catalog(format!("node table '{}' not found", src.label))
                        })?;
                    let dst_node = catalog
                        .find_by_name(dst.label.as_str())
                        .and_then(|e| e.as_node_table())
                        .ok_or_else(|| {
                            KyuError::Catalog(format!("node table '{}' not found", dst.label))
                        })?;

                    let src_pk = parse_primary_key(
                        src.primary_key.as_str(),
                        &src_node.properties[src_node.primary_key_idx].data_type,
                    )?;
                    let dst_pk = parse_primary_key(
                        dst.primary_key.as_str(),
                        &dst_node.properties[dst_node.primary_key_idx].data_type,
                    )?;

                    if let Some(row_idx) = find_edge_row(&storage, rel_table_id, &src_pk, &dst_pk)?
                    {
                        storage.delete_row(rel_table_id, row_idx)?;
                        stats.edges_deleted += 1;
                    }
                }
            }
        }

        drop(storage);
        drop(catalog);

        // Commit WAL record.
        self.txn_mgr
            .commit(&mut txn, &self.wal, |_, _| {})
            .map_err(|e| KyuError::Transaction(e.to_string()))?;
        let _ = self.checkpointer.try_checkpoint();

        stats.elapsed_micros = start.elapsed().as_micros() as u64;
        Ok(stats)
    }

    // ---- Extension CALL routing ----

    /// Try to parse and route a `CALL ext.proc(args...)` statement to a registered extension.
    /// Returns `None` if the statement is not a CALL.
    fn try_call_extension(&self, cypher: &str) -> KyuResult<Option<QueryResult>> {
        let trimmed = cypher.trim();
        if !trimmed.to_uppercase().starts_with("CALL ") {
            return Ok(None);
        }

        // Parse: CALL <ext>.<proc>(<arg1>, <arg2>, ...)
        let rest = trimmed[5..].trim();
        let dot_pos = rest.find('.').ok_or_else(|| {
            KyuError::Binder("CALL requires <extension>.<procedure>(...) syntax".into())
        })?;
        let ext_name = &rest[..dot_pos];
        let after_dot = &rest[dot_pos + 1..];

        let paren_pos = after_dot.find('(').ok_or_else(|| {
            KyuError::Binder("CALL requires <extension>.<procedure>(...) syntax".into())
        })?;
        let proc_name = &after_dot[..paren_pos];
        let args_str = after_dot[paren_pos + 1..].trim_end_matches([')', ';']);

        let args: Vec<String> = if args_str.trim().is_empty() {
            Vec::new()
        } else {
            args_str
                .split(',')
                .map(|s| s.trim().trim_matches('\'').to_string())
                .collect()
        };

        // Find matching extension.
        let ext = self
            .extensions
            .iter()
            .find(|e| e.name() == ext_name)
            .ok_or_else(|| KyuError::Binder(format!("unknown extension '{ext_name}'")))?;

        // Build adjacency only if the extension needs it (e.g., graph algorithms).
        let adjacency = if ext.needs_graph() {
            self.build_graph_adjacency()
        } else {
            std::collections::HashMap::new()
        };

        // Execute.
        let rows = ext
            .execute(proc_name, &args, &adjacency)
            .map_err(|e| KyuError::Runtime(format!("extension error: {e}")))?;

        // Get procedure signature to determine column names and types.
        let proc_sig = ext
            .procedures()
            .into_iter()
            .find(|p| p.name == proc_name)
            .ok_or_else(|| {
                KyuError::Binder(format!(
                    "unknown procedure '{proc_name}' in extension '{ext_name}'"
                ))
            })?;

        let col_names: Vec<SmolStr> = proc_sig
            .columns
            .iter()
            .map(|c| SmolStr::new(&c.name))
            .collect();
        let col_types: Vec<LogicalType> = proc_sig
            .columns
            .iter()
            .map(|c| c.data_type.clone())
            .collect();

        let mut result = QueryResult::new(col_names, col_types);
        for proc_row in rows {
            result.push_row(proc_row);
        }

        Ok(Some(result))
    }

    /// Build a complete graph adjacency map from all relationship tables.
    ///
    /// Uses typed slice accessors on FlatVector columns for direct i64 buffer
    /// access, avoiding per-element get_value() dispatch and TypedValue construction.
    fn build_graph_adjacency(&self) -> std::collections::HashMap<i64, Vec<(i64, f64)>> {
        use kyu_executor::value_vector::ValueVector;

        let mut adjacency: std::collections::HashMap<i64, Vec<(i64, f64)>> =
            std::collections::HashMap::new();
        let catalog = self.catalog.read();
        let storage = self.storage.read().unwrap();

        for rel in catalog.rel_tables() {
            let table_id = rel.table_id;
            for chunk in storage.scan_table(table_id) {
                let n = chunk.num_rows();
                if n == 0 {
                    continue;
                }

                let src_col = chunk.column(0);
                let dst_col = chunk.column(1);

                // Fast path: both columns are FlatVector Int64 with identity selection.
                if chunk.selection().is_identity()
                    && let (ValueVector::Flat(src_flat), ValueVector::Flat(dst_flat)) =
                        (src_col, dst_col)
                {
                    let src_slice = src_flat.data_as_i64_slice();
                    let dst_slice = dst_flat.data_as_i64_slice();
                    let src_nm = src_flat.null_mask();
                    let dst_nm = dst_flat.null_mask();
                    for i in 0..n {
                        if !src_nm.is_null(i as u64) && !dst_nm.is_null(i as u64) {
                            adjacency
                                .entry(src_slice[i])
                                .or_default()
                                .push((dst_slice[i], 1.0));
                        }
                    }
                    continue;
                }

                // Fallback: per-element extraction.
                for row_idx in 0..n {
                    let src = chunk.get_value(row_idx, 0);
                    let dst = chunk.get_value(row_idx, 1);
                    if let (TypedValue::Int64(s), TypedValue::Int64(d)) = (src, dst) {
                        adjacency.entry(s).or_default().push((d, 1.0));
                    }
                }
            }
        }

        adjacency
    }

    // ---- DDL execution ----

    fn exec_create_node_table(
        &self,
        create: &kyu_binder::BoundCreateNodeTable,
    ) -> KyuResult<QueryResult> {
        let mut catalog = self.catalog.begin_write();

        let table_id = catalog.alloc_table_id();
        let properties: Vec<Property> = create
            .columns
            .iter()
            .map(|col| {
                let prop_id = catalog.alloc_property_id();
                Property::new(
                    prop_id,
                    col.name.clone(),
                    col.data_type.clone(),
                    col.property_id.0 as usize == create.primary_key_idx,
                )
            })
            .collect();

        let schema: Vec<LogicalType> = create.columns.iter().map(|c| c.data_type.clone()).collect();

        match catalog.add_node_table(NodeTableEntry {
            table_id,
            name: create.name.clone(),
            properties,
            primary_key_idx: create.primary_key_idx,
            num_rows: 0,
            comment: None,
        }) {
            Ok(()) => {
                self.catalog.commit_write(catalog);
                self.storage.write().unwrap().create_table(table_id, schema);
            }
            Err(e) if create.if_not_exists && e.to_string().contains("already exists") => {
                // Silently ignore — table already exists and IF NOT EXISTS was specified.
            }
            Err(e) => return Err(e),
        }

        Ok(QueryResult::new(vec![], vec![]))
    }

    fn exec_create_rel_table(
        &self,
        create: &kyu_binder::BoundCreateRelTable,
    ) -> KyuResult<QueryResult> {
        let mut catalog = self.catalog.begin_write();

        let table_id = catalog.alloc_table_id();
        let properties: Vec<Property> = create
            .columns
            .iter()
            .map(|col| {
                let prop_id = catalog.alloc_property_id();
                Property::new(prop_id, col.name.clone(), col.data_type.clone(), false)
            })
            .collect();

        // Storage schema: src_key_type, dst_key_type, then user properties.
        let from_key_type = catalog
            .find_by_id(create.from_table_id)
            .and_then(|e| e.as_node_table())
            .map(|n| n.primary_key_property().data_type.clone())
            .unwrap_or(LogicalType::Int64);
        let to_key_type = catalog
            .find_by_id(create.to_table_id)
            .and_then(|e| e.as_node_table())
            .map(|n| n.primary_key_property().data_type.clone())
            .unwrap_or(LogicalType::Int64);
        let mut schema = vec![from_key_type, to_key_type];
        schema.extend(create.columns.iter().map(|c| c.data_type.clone()));

        match catalog.add_rel_table(RelTableEntry {
            table_id,
            name: create.name.clone(),
            from_table_id: create.from_table_id,
            to_table_id: create.to_table_id,
            properties,
            num_rows: 0,
            comment: None,
        }) {
            Ok(()) => {
                self.catalog.commit_write(catalog);
                self.storage.write().unwrap().create_table(table_id, schema);
            }
            Err(e) if create.if_not_exists && e.to_string().contains("already exists") => {
                // Silently ignore — table already exists and IF NOT EXISTS was specified.
            }
            Err(e) => return Err(e),
        }

        Ok(QueryResult::new(vec![], vec![]))
    }

    fn exec_drop(&self, drop: &kyu_binder::BoundDrop) -> KyuResult<QueryResult> {
        let mut catalog = self.catalog.begin_write();
        catalog
            .remove_by_id(drop.table_id)
            .ok_or_else(|| KyuError::Catalog(format!("table '{}' not found", drop.name)))?;
        self.catalog.commit_write(catalog);

        self.storage.write().unwrap().drop_table(drop.table_id);

        Ok(QueryResult::new(vec![], vec![]))
    }

    // ---- COPY FROM ----

    #[cfg(not(feature = "imports"))]
    fn exec_copy_from(&self, _: &kyu_binder::BoundCopyFrom) -> KyuResult<QueryResult> {
        Err(KyuError::NotImplemented(
            "file ingestion requires the imports feature".into(),
        ))
    }

    #[cfg(feature = "imports")]
    fn exec_copy_from(&self, copy: &kyu_binder::BoundCopyFrom) -> KyuResult<QueryResult> {
        // Evaluate source expression to get file path.
        let path_val = evaluate_constant(&copy.source)?;
        let path = match &path_val {
            TypedValue::String(s) => s.as_str().to_string(),
            _ => {
                return Err(KyuError::Copy(
                    "COPY FROM source must be a string path".into(),
                ));
            }
        };

        // Get the table schema from catalog.
        let catalog_snapshot = self.catalog.read();
        let entry = catalog_snapshot
            .find_by_id(copy.table_id)
            .ok_or_else(|| KyuError::Catalog(format!("table {:?} not found", copy.table_id)))?;
        let properties = entry.properties();
        let schema: Vec<LogicalType> = properties.iter().map(|p| p.data_type.clone()).collect();
        drop(catalog_snapshot);

        // Open reader (auto-detects format by extension: .csv, .parquet, .arrow, .ipc).
        let reader = kyu_copy::open_reader(&path, &schema)?;

        let mut storage = self.storage.write().unwrap();
        for row_result in reader {
            let values = row_result?;
            storage.insert_row(copy.table_id, &values)?;
        }

        Ok(QueryResult::new(vec![], vec![]))
    }

    // ---- LOAD FROM (RDF import) ----

    #[cfg(not(feature = "imports"))]
    fn exec_load_from(&self, _: &kyu_binder::BoundLoadFrom) -> KyuResult<QueryResult> {
        Err(KyuError::NotImplemented(
            "file ingestion requires the imports feature".into(),
        ))
    }

    #[cfg(feature = "imports")]
    fn exec_load_from(&self, load: &kyu_binder::BoundLoadFrom) -> KyuResult<QueryResult> {
        let path_val = evaluate_constant(&load.source)?;
        let path = match &path_val {
            TypedValue::String(s) => s.as_str().to_string(),
            _ => {
                return Err(KyuError::Copy(
                    "LOAD FROM source must be a string path".into(),
                ));
            }
        };

        let triples = ext_rdf::parse_triples(&path)?;
        let schema = ext_rdf::infer_schema(&triples)?;

        // Track (table_name → TableId) for rel-table foreign references.
        let mut node_table_ids: HashMap<String, TableId> = HashMap::new();

        // Create node tables (silently skip if already exists).
        for node_table in &schema.node_tables {
            // Check if table already exists — reuse its ID.
            {
                let catalog = self.catalog.begin_write();
                if let Some(existing) = catalog.find_by_name(&node_table.name) {
                    node_table_ids.insert(node_table.name.clone(), existing.table_id());
                    continue;
                }
            }

            let mut catalog = self.catalog.begin_write();
            let table_id = catalog.alloc_table_id();

            // uri column (primary key) + user properties.
            let mut storage_schema = vec![LogicalType::String];
            let uri_prop_id = catalog.alloc_property_id();
            let mut properties = vec![Property::new(
                uri_prop_id,
                SmolStr::new("uri"),
                LogicalType::String,
                true,
            )];

            for (prop_name, logical_type) in &node_table.properties {
                let prop_id = catalog.alloc_property_id();
                properties.push(Property::new(
                    prop_id,
                    SmolStr::new(prop_name),
                    logical_type.clone(),
                    false,
                ));
                storage_schema.push(logical_type.clone());
            }

            catalog.add_node_table(NodeTableEntry {
                table_id,
                name: SmolStr::new(&node_table.name),
                properties,
                primary_key_idx: 0,
                num_rows: 0,
                comment: None,
            })?;

            self.catalog.commit_write(catalog);
            self.storage
                .write()
                .unwrap()
                .create_table(table_id, storage_schema);

            node_table_ids.insert(node_table.name.clone(), table_id);
        }

        // Insert node rows.
        {
            let mut storage = self.storage.write().unwrap();
            for node_table in &schema.node_tables {
                let table_id = node_table_ids[&node_table.name];
                for (uri, prop_values) in &node_table.rows {
                    let mut row = vec![TypedValue::String(SmolStr::new(uri))];
                    row.extend_from_slice(prop_values);
                    storage.insert_row(table_id, &row)?;
                }
            }
        }

        // Create rel tables and insert edges (silently skip if already exists).
        for rel_table in &schema.rel_tables {
            let from_id = match node_table_ids.get(&rel_table.from_table) {
                Some(id) => *id,
                None => continue, // skip if source table wasn't created
            };
            let to_id = match node_table_ids.get(&rel_table.to_table) {
                Some(id) => *id,
                None => continue,
            };

            // Check if rel table already exists — reuse its ID for row insertion.
            let table_id;
            {
                let catalog = self.catalog.begin_write();
                if let Some(existing) = catalog.find_by_name(&rel_table.name) {
                    table_id = existing.table_id();
                } else {
                    drop(catalog);

                    let mut catalog = self.catalog.begin_write();
                    table_id = catalog.alloc_table_id();

                    catalog.add_rel_table(RelTableEntry {
                        table_id,
                        name: SmolStr::new(&rel_table.name),
                        from_table_id: from_id,
                        to_table_id: to_id,
                        properties: vec![],
                        num_rows: 0,
                        comment: None,
                    })?;

                    self.catalog.commit_write(catalog);

                    // Storage schema: [src_uri:String, dst_uri:String].
                    self.storage
                        .write()
                        .unwrap()
                        .create_table(table_id, vec![LogicalType::String, LogicalType::String]);
                }
            }

            let mut storage = self.storage.write().unwrap();
            for (src_uri, dst_uri) in &rel_table.edges {
                let row = vec![
                    TypedValue::String(SmolStr::new(src_uri)),
                    TypedValue::String(SmolStr::new(dst_uri)),
                ];
                storage.insert_row(table_id, &row)?;
            }
        }

        Ok(QueryResult::new(vec![], vec![]))
    }
}

// ---- Delta helpers (module-level, used by Connection::apply_delta) ----

/// Parse a string primary key into the correct TypedValue for the given column type.
fn parse_primary_key(value: &str, ty: &LogicalType) -> KyuResult<TypedValue> {
    match ty {
        LogicalType::Int8 => value
            .parse::<i8>()
            .map(TypedValue::Int8)
            .map_err(|e| KyuError::Delta(format!("cannot parse PK '{value}' as INT8: {e}"))),
        LogicalType::Int16 => value
            .parse::<i16>()
            .map(TypedValue::Int16)
            .map_err(|e| KyuError::Delta(format!("cannot parse PK '{value}' as INT16: {e}"))),
        LogicalType::Int32 => value
            .parse::<i32>()
            .map(TypedValue::Int32)
            .map_err(|e| KyuError::Delta(format!("cannot parse PK '{value}' as INT32: {e}"))),
        LogicalType::Int64 | LogicalType::Serial => value
            .parse::<i64>()
            .map(TypedValue::Int64)
            .map_err(|e| KyuError::Delta(format!("cannot parse PK '{value}' as INT64: {e}"))),
        LogicalType::String => Ok(TypedValue::String(SmolStr::new(value))),
        _ => Err(KyuError::Delta(format!(
            "unsupported primary key type '{}' for delta upsert",
            ty.type_name()
        ))),
    }
}

/// Find the global row index of the first live row matching a primary key value.
fn find_row_by_pk(
    storage: &crate::storage::NodeGroupStorage,
    table_id: TableId,
    pk_col_idx: usize,
    pk_value: &TypedValue,
) -> KyuResult<Option<u64>> {
    let rows = storage.scan_rows(table_id)?;
    for (row_idx, row_values) in &rows {
        if row_values.get(pk_col_idx) == Some(pk_value) {
            return Ok(Some(*row_idx));
        }
    }
    Ok(None)
}

/// Find the global row index of an edge row matching src and dst primary keys.
/// Rel table storage schema: [src_key, dst_key, ...user_props].
fn find_edge_row(
    storage: &crate::storage::NodeGroupStorage,
    rel_table_id: TableId,
    src_pk: &TypedValue,
    dst_pk: &TypedValue,
) -> KyuResult<Option<u64>> {
    let rows = storage.scan_rows(rel_table_id)?;
    for (row_idx, row_values) in &rows {
        if row_values.first() == Some(src_pk) && row_values.get(1) == Some(dst_pk) {
            return Ok(Some(*row_idx));
        }
    }
    Ok(None)
}

/// Find a property's column index in a node table entry by name.
fn find_property_index(entry: &NodeTableEntry, name: &str) -> Option<usize> {
    let lower = name.to_lowercase();
    entry
        .properties
        .iter()
        .position(|p| p.name.to_lowercase() == lower)
}

/// Find a property's index in a rel table entry by name (0-based within user properties).
fn find_rel_property_index(entry: &RelTableEntry, name: &str) -> Option<usize> {
    let lower = name.to_lowercase();
    entry
        .properties
        .iter()
        .position(|p| p.name.to_lowercase() == lower)
}

/// Build a full node row from delta properties. Columns not in `props` default to Null.
fn build_node_row(
    entry: &NodeTableEntry,
    pk_value: &TypedValue,
    props: &hashbrown::HashMap<SmolStr, TypedValue>,
) -> Vec<TypedValue> {
    entry
        .properties
        .iter()
        .enumerate()
        .map(|(i, prop)| {
            if i == entry.primary_key_idx {
                pk_value.clone()
            } else if let Some(val) = props.get(&prop.name) {
                val.clone()
            } else {
                TypedValue::Null
            }
        })
        .collect()
}

/// Build a full edge row: [src_pk, dst_pk, ...user_props].
fn build_edge_row(
    entry: &RelTableEntry,
    src_pk: &TypedValue,
    dst_pk: &TypedValue,
    props: &hashbrown::HashMap<SmolStr, TypedValue>,
) -> Vec<TypedValue> {
    let mut row = vec![src_pk.clone(), dst_pk.clone()];
    for prop in &entry.properties {
        if let Some(val) = props.get(&prop.name) {
            row.push(val.clone());
        } else {
            row.push(TypedValue::Null);
        }
    }
    row
}

#[cfg(test)]
mod tests {
    use crate::database::Database;
    use kyu_types::TypedValue;
    use smol_str::SmolStr;
    #[test]
    #[cfg(feature = "jit")]
    fn query_promotes_filter_and_projection_into_shared_jit_cache() {
        use kyu_common::id::TableId;
        use kyu_executor::jit::expr_hash;
        use kyu_expression::BoundExpression;
        use kyu_parser::ast::{BinaryOp, ComparisonOp};
        use kyu_types::LogicalType;
        use std::time::{Duration, Instant};

        let db = Database::in_memory();
        let conn = db.connect();
        let other = db.connect();
        assert!(std::sync::Arc::ptr_eq(&conn.jit_cache, &other.jit_cache));
        conn.query("CREATE NODE TABLE Sample (id INT64, PRIMARY KEY (id))")
            .unwrap();
        {
            let mut storage = db.storage().write().unwrap();
            for id in 1..=100_002 {
                storage
                    .insert_row(TableId(0), &[TypedValue::Int64(id)])
                    .unwrap();
            }
        }
        let variable = || BoundExpression::Variable {
            index: 0,
            result_type: LogicalType::Int64,
        };
        let literal = |value| BoundExpression::Literal {
            value: TypedValue::Int64(value),
            result_type: LogicalType::Int64,
        };
        let filter = BoundExpression::Comparison {
            op: ComparisonOp::Gt,
            left: Box::new(variable()),
            right: Box::new(literal(0)),
        };
        let projection = BoundExpression::BinaryOp {
            op: BinaryOp::Mul,
            left: Box::new(variable()),
            right: Box::new(literal(2)),
            result_type: LogicalType::Int64,
        };
        let query = "MATCH (s:Sample) WHERE s.id > 0 RETURN s.id * 2";
        let result = conn.query(query).unwrap();
        assert_eq!(result.num_rows(), 100_002);
        for (index, row) in result.iter_rows().enumerate() {
            assert_eq!(row, &[TypedValue::Int64((index as i64 + 1) * 2)]);
        }
        // Compilation is asynchronous; wait for both artifacts instead of
        // assuming a scheduler will finish before the first query returns.
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if conn.jit_cache.get_filter(expr_hash(&filter)).is_some()
                && conn
                    .jit_cache
                    .get_projection(expr_hash(&projection))
                    .is_some()
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "query never populated its JIT cache"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let replay = other.query(query).unwrap();
        assert_eq!(replay.num_rows(), result.num_rows());
        assert!(replay.iter_rows().eq(result.iter_rows()));
    }

    #[test]
    fn create_database_and_connect() {
        let db = Database::in_memory();
        let _conn = db.connect();
        assert_eq!(db.catalog().num_tables(), 0);
    }

    #[test]
    fn return_literal() {
        let db = Database::in_memory();
        let conn = db.connect();
        let result = conn.query("RETURN 1 AS x").unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.row(0), vec![TypedValue::Int64(1)]);
    }

    #[test]
    fn return_arithmetic() {
        let db = Database::in_memory();
        let conn = db.connect();
        let result = conn.query("RETURN 2 + 3 AS sum").unwrap();
        assert_eq!(result.row(0), vec![TypedValue::Int64(5)]);
    }

    #[test]
    fn create_node_table() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, PRIMARY KEY (id))")
            .unwrap();

        assert_eq!(db.catalog().num_tables(), 1);
        let snapshot = db.catalog().read();
        let entry = snapshot.find_by_name("Person").unwrap();
        assert!(entry.is_node_table());
        assert_eq!(entry.properties().len(), 2);

        assert!(db.storage().read().unwrap().has_table(entry.table_id()));
    }

    #[test]
    fn create_and_query_empty_table() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, PRIMARY KEY (id))")
            .unwrap();
        let result = conn.query("MATCH (p:Person) RETURN p.name").unwrap();
        assert_eq!(result.num_rows(), 0);
    }

    #[test]
    fn create_rel_table() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE REL TABLE KNOWS (FROM Person TO Person, since INT64)")
            .unwrap();

        assert_eq!(db.catalog().num_tables(), 2);
        let snapshot = db.catalog().read();
        let entry = snapshot.find_by_name("KNOWS").unwrap();
        assert!(entry.is_rel_table());
    }

    #[test]
    fn drop_table() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, PRIMARY KEY (id))")
            .unwrap();
        assert_eq!(db.catalog().num_tables(), 1);

        conn.query("DROP TABLE Person").unwrap();
        assert_eq!(db.catalog().num_tables(), 0);
    }

    #[test]
    fn create_duplicate_error() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, PRIMARY KEY (id))")
            .unwrap();
        let result = conn.query("CREATE NODE TABLE Person (id INT64, PRIMARY KEY (id))");
        assert!(result.is_err());
    }

    #[test]
    fn parse_error_propagated() {
        let db = Database::in_memory();
        let conn = db.connect();
        let result = conn.query("THIS IS NOT VALID CYPHER !!!");
        assert!(result.is_err());
    }

    #[test]
    fn multiple_connections_share_state() {
        let db = Database::in_memory();
        let conn1 = db.connect();
        let conn2 = db.connect();

        conn1
            .query("CREATE NODE TABLE Person (id INT64, PRIMARY KEY (id))")
            .unwrap();

        // conn2 should see the table created by conn1.
        assert_eq!(db.catalog().num_tables(), 1);
        let result = conn2.query("MATCH (p:Person) RETURN p.id").unwrap();
        assert_eq!(result.num_rows(), 0);
    }

    #[test]
    fn create_node_via_cypher() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, PRIMARY KEY (id))")
            .unwrap();

        conn.query("CREATE (n:Person {id: 1, name: 'Alice'})")
            .unwrap();

        let result = conn.query("MATCH (p:Person) RETURN p.name").unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.row(0)[0], TypedValue::String(SmolStr::new("Alice")));
    }

    #[test]
    fn create_multiple_nodes() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, PRIMARY KEY (id))")
            .unwrap();

        conn.query("CREATE (a:Person {id: 1, name: 'Alice'}), (b:Person {id: 2, name: 'Bob'})")
            .unwrap();

        let result = conn.query("MATCH (p:Person) RETURN p.name").unwrap();
        assert_eq!(result.num_rows(), 2);
    }

    #[test]
    fn create_node_partial_properties() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, PRIMARY KEY (id))")
            .unwrap();

        // name not specified — should be NULL
        conn.query("CREATE (n:Person {id: 1})").unwrap();

        let result = conn.query("MATCH (p:Person) RETURN p.id, p.name").unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.row(0)[0], TypedValue::Int64(1));
        assert_eq!(result.row(0)[1], TypedValue::Null);
    }

    #[test]
    fn create_and_return() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, PRIMARY KEY (id))")
            .unwrap();

        let result = conn
            .query("CREATE (n:Person {id: 1, name: 'Alice'}) RETURN n.name, n.id")
            .unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.row(0)[0], TypedValue::String(SmolStr::new("Alice")));
        assert_eq!(result.row(0)[1], TypedValue::Int64(1));
    }

    #[test]
    fn match_set_property() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, age INT64, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE (n:Person {id: 1, name: 'Alice', age: 25})")
            .unwrap();

        conn.query("MATCH (p:Person) WHERE p.name = 'Alice' SET p.age = 31")
            .unwrap();

        let result = conn.query("MATCH (p:Person) RETURN p.age").unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.row(0)[0], TypedValue::Int64(31));
    }

    #[test]
    fn match_set_with_where() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, age INT64, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE (a:Person {id: 1, name: 'Alice', age: 25})")
            .unwrap();
        conn.query("CREATE (b:Person {id: 2, name: 'Bob', age: 30})")
            .unwrap();

        // Only update Alice's age.
        conn.query("MATCH (p:Person) WHERE p.id = 1 SET p.age = 26")
            .unwrap();

        let result = conn.query("MATCH (p:Person) RETURN p.name, p.age").unwrap();
        assert_eq!(result.num_rows(), 2);
        // Find Alice's row and Bob's row.
        let alice_row = result
            .iter_rows()
            .find(|r| r[0] == TypedValue::String(SmolStr::new("Alice")))
            .unwrap();
        let bob_row = result
            .iter_rows()
            .find(|r| r[0] == TypedValue::String(SmolStr::new("Bob")))
            .unwrap();
        assert_eq!(alice_row[1], TypedValue::Int64(26)); // updated
        assert_eq!(bob_row[1], TypedValue::Int64(30)); // unchanged
    }

    #[test]
    fn match_set_all_rows() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, active INT64, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE (a:Person {id: 1, active: 0})").unwrap();
        conn.query("CREATE (b:Person {id: 2, active: 0})").unwrap();

        // SET without WHERE — affects all rows.
        conn.query("MATCH (p:Person) SET p.active = 1").unwrap();

        let result = conn.query("MATCH (p:Person) RETURN p.active").unwrap();
        assert_eq!(result.num_rows(), 2);
        assert_eq!(result.row(0)[0], TypedValue::Int64(1));
        assert_eq!(result.row(1)[0], TypedValue::Int64(1));
    }

    #[test]
    fn match_delete() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE (a:Person {id: 1, name: 'Alice'})")
            .unwrap();
        conn.query("CREATE (b:Person {id: 2, name: 'Bob'})")
            .unwrap();

        conn.query("MATCH (p:Person) WHERE p.name = 'Alice' DELETE p")
            .unwrap();

        let result = conn.query("MATCH (p:Person) RETURN p.name").unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.row(0)[0], TypedValue::String(SmolStr::new("Bob")));
    }

    #[test]
    fn match_delete_all() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE (a:Person {id: 1})").unwrap();
        conn.query("CREATE (b:Person {id: 2})").unwrap();

        conn.query("MATCH (p:Person) DELETE p").unwrap();

        let result = conn.query("MATCH (p:Person) RETURN p.id").unwrap();
        assert_eq!(result.num_rows(), 0);
    }

    #[test]
    fn storage_roundtrip_insert_scan() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, PRIMARY KEY (id))")
            .unwrap();

        // Get table ID from catalog.
        let snapshot = db.catalog().read();
        let table_id = snapshot.find_by_name("Person").unwrap().table_id();
        drop(snapshot);

        // Insert directly via storage API (DML via Cypher deferred).
        db.storage()
            .write()
            .unwrap()
            .insert_row(
                table_id,
                &[
                    TypedValue::Int64(1),
                    TypedValue::String(SmolStr::new("Alice")),
                ],
            )
            .unwrap();

        // Query reads from real NodeGroup/ColumnChunk storage.
        let result = conn.query("MATCH (p:Person) RETURN p.name").unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.row(0)[0], TypedValue::String(SmolStr::new("Alice")));
    }

    #[test]
    fn storage_roundtrip_multiple_rows() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, age INT64, PRIMARY KEY (id))")
            .unwrap();

        let snapshot = db.catalog().read();
        let table_id = snapshot.find_by_name("Person").unwrap().table_id();
        drop(snapshot);

        let mut storage = db.storage().write().unwrap();
        storage
            .insert_row(
                table_id,
                &[
                    TypedValue::Int64(1),
                    TypedValue::String(SmolStr::new("Alice")),
                    TypedValue::Int64(25),
                ],
            )
            .unwrap();
        storage
            .insert_row(
                table_id,
                &[
                    TypedValue::Int64(2),
                    TypedValue::String(SmolStr::new("Bob")),
                    TypedValue::Int64(30),
                ],
            )
            .unwrap();
        drop(storage);

        let result = conn.query("MATCH (p:Person) RETURN p.name, p.age").unwrap();
        assert_eq!(result.num_rows(), 2);
    }

    #[test]
    #[cfg(feature = "imports")]
    fn copy_from_csv() {
        use std::io::Write;

        let dir = std::env::temp_dir().join("kyu_test_csv");
        let _ = std::fs::create_dir_all(&dir);
        let csv_path = dir.join("persons.csv");
        {
            let mut f = std::fs::File::create(&csv_path).unwrap();
            writeln!(f, "id,name").unwrap();
            writeln!(f, "1,Alice").unwrap();
            writeln!(f, "2,Bob").unwrap();
            writeln!(f, "3,Charlie").unwrap();
        }

        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, PRIMARY KEY (id))")
            .unwrap();
        conn.query(&format!("COPY Person FROM '{}'", csv_path.display()))
            .unwrap();

        let result = conn.query("MATCH (p:Person) RETURN p.id, p.name").unwrap();
        assert_eq!(result.num_rows(), 3);

        // Clean up.
        let _ = std::fs::remove_file(&csv_path);
    }

    #[test]
    #[cfg(feature = "imports")]
    fn copy_from_csv_multiple_types() {
        use std::io::Write;

        let dir = std::env::temp_dir().join("kyu_test_csv");
        let _ = std::fs::create_dir_all(&dir);
        let csv_path = dir.join("typed.csv");
        {
            let mut f = std::fs::File::create(&csv_path).unwrap();
            writeln!(f, "id,name,score,active").unwrap();
            writeln!(f, "1,Alice,95.5,true").unwrap();
            writeln!(f, "2,Bob,87.3,false").unwrap();
        }

        let db = Database::in_memory();
        let conn = db.connect();
        conn.query(
            "CREATE NODE TABLE Student (id INT64, name STRING, score DOUBLE, active BOOL, PRIMARY KEY (id))",
        )
        .unwrap();
        conn.query(&format!("COPY Student FROM '{}'", csv_path.display()))
            .unwrap();

        let result = conn
            .query("MATCH (s:Student) RETURN s.name, s.score, s.active")
            .unwrap();
        assert_eq!(result.num_rows(), 2);
        assert_eq!(result.row(0)[0], TypedValue::String(SmolStr::new("Alice")));
        assert_eq!(result.row(0)[1], TypedValue::Double(95.5));
        assert_eq!(result.row(0)[2], TypedValue::Bool(true));

        let _ = std::fs::remove_file(&csv_path);
    }

    #[test]
    #[cfg(feature = "imports")]
    fn copy_from_parquet() {
        use arrow::array::{Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use std::sync::Arc;

        let dir = std::env::temp_dir().join("kyu_test_parquet_copy");
        let _ = std::fs::create_dir_all(&dir);
        let parquet_path = dir.join("persons.parquet");
        {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8, false),
            ]));
            let ids = Int64Array::from(vec![1, 2, 3]);
            let names = StringArray::from(vec!["Alice", "Bob", "Charlie"]);
            let batch =
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids), Arc::new(names)])
                    .unwrap();
            let file = std::fs::File::create(&parquet_path).unwrap();
            let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }

        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, PRIMARY KEY (id))")
            .unwrap();
        conn.query(&format!("COPY Person FROM '{}'", parquet_path.display()))
            .unwrap();

        let result = conn.query("MATCH (p:Person) RETURN p.id, p.name").unwrap();
        assert_eq!(result.num_rows(), 3);
        assert_eq!(result.row(0)[0], TypedValue::Int64(1));
        assert_eq!(result.row(0)[1], TypedValue::String(SmolStr::new("Alice")));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn call_extension_pagerank() {
        let mut db = Database::in_memory();
        db.register_extension(Box::new(ext_algo::AlgoExtension));
        let conn = db.connect();

        // Create graph: 1->2->3->1 (cycle).
        conn.query("CREATE NODE TABLE Person (id INT64, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE REL TABLE KNOWS (FROM Person TO Person)")
            .unwrap();
        conn.query("CREATE (n:Person {id: 1})").unwrap();
        conn.query("CREATE (n:Person {id: 2})").unwrap();
        conn.query("CREATE (n:Person {id: 3})").unwrap();

        // Insert relationships directly.
        let snapshot = db.catalog().read();
        let rel_table_id = snapshot.find_by_name("KNOWS").unwrap().table_id();
        drop(snapshot);
        {
            let mut storage = db.storage().write().unwrap();
            storage
                .insert_row(rel_table_id, &[TypedValue::Int64(1), TypedValue::Int64(2)])
                .unwrap();
            storage
                .insert_row(rel_table_id, &[TypedValue::Int64(2), TypedValue::Int64(3)])
                .unwrap();
            storage
                .insert_row(rel_table_id, &[TypedValue::Int64(3), TypedValue::Int64(1)])
                .unwrap();
        }

        let result = conn
            .query("CALL algo.pageRank(0.85, 20, 0.000001)")
            .unwrap();
        assert_eq!(result.num_rows(), 3);
        assert_eq!(result.column_names.len(), 2);
        // All ranks should be positive.
        for row in result.iter_rows() {
            if let TypedValue::Double(rank) = &row[1] {
                assert!(*rank > 0.0);
            }
        }
    }

    #[test]
    fn call_extension_wcc() {
        let mut db = Database::in_memory();
        db.register_extension(Box::new(ext_algo::AlgoExtension));
        let conn = db.connect();

        conn.query("CREATE NODE TABLE Person (id INT64, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE REL TABLE KNOWS (FROM Person TO Person)")
            .unwrap();
        conn.query("CREATE (n:Person {id: 1})").unwrap();
        conn.query("CREATE (n:Person {id: 2})").unwrap();
        conn.query("CREATE (n:Person {id: 10})").unwrap();
        conn.query("CREATE (n:Person {id: 11})").unwrap();

        let snapshot = db.catalog().read();
        let rel_table_id = snapshot.find_by_name("KNOWS").unwrap().table_id();
        drop(snapshot);
        {
            let mut storage = db.storage().write().unwrap();
            storage
                .insert_row(rel_table_id, &[TypedValue::Int64(1), TypedValue::Int64(2)])
                .unwrap();
            storage
                .insert_row(
                    rel_table_id,
                    &[TypedValue::Int64(10), TypedValue::Int64(11)],
                )
                .unwrap();
        }

        let result = conn.query("CALL algo.wcc()").unwrap();
        assert_eq!(result.num_rows(), 4);
    }

    #[test]
    fn call_extension_betweenness() {
        let mut db = Database::in_memory();
        db.register_extension(Box::new(ext_algo::AlgoExtension));
        let conn = db.connect();

        conn.query("CREATE NODE TABLE Person (id INT64, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE REL TABLE KNOWS (FROM Person TO Person)")
            .unwrap();
        conn.query("CREATE (n:Person {id: 1})").unwrap();
        conn.query("CREATE (n:Person {id: 2})").unwrap();
        conn.query("CREATE (n:Person {id: 3})").unwrap();

        let snapshot = db.catalog().read();
        let rel_table_id = snapshot.find_by_name("KNOWS").unwrap().table_id();
        drop(snapshot);
        {
            let mut storage = db.storage().write().unwrap();
            storage
                .insert_row(rel_table_id, &[TypedValue::Int64(1), TypedValue::Int64(2)])
                .unwrap();
            storage
                .insert_row(rel_table_id, &[TypedValue::Int64(2), TypedValue::Int64(3)])
                .unwrap();
        }

        let result = conn.query("CALL algo.betweenness()").unwrap();
        assert_eq!(result.num_rows(), 3);
    }

    #[test]
    fn call_unknown_extension() {
        let db = Database::in_memory();
        let conn = db.connect();
        let result = conn.query("CALL nonexistent.proc()");
        assert!(result.is_err());
    }

    #[test]
    fn persistence_survives_restart() {
        let dir = std::env::temp_dir().join("kyu_test_persist_e2e");
        let _ = std::fs::remove_dir_all(&dir);

        // Phase 1: Create schema and insert data, then drop the database.
        {
            let db = Database::open(&dir).unwrap();
            let conn = db.connect();
            conn.query("CREATE NODE TABLE Person (id INT64, name STRING, PRIMARY KEY (id))")
                .unwrap();
            conn.query("CREATE (n:Person {id: 1, name: 'Alice'})")
                .unwrap();
            conn.query("CREATE (n:Person {id: 2, name: 'Bob'})")
                .unwrap();
            // Drop triggers checkpoint (Drop impl).
        }

        // Phase 2: Reopen and verify schema + data survived.
        {
            let db = Database::open(&dir).unwrap();
            let conn = db.connect();

            // Schema should be recovered.
            assert_eq!(db.catalog().num_tables(), 1);
            let snapshot = db.catalog().read();
            assert!(snapshot.find_by_name("Person").is_some());
            drop(snapshot);

            // Data should be recovered.
            let result = conn.query("MATCH (p:Person) RETURN p.id, p.name").unwrap();
            assert_eq!(result.num_rows(), 2);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistence_ddl_recovery_via_wal() {
        let dir = std::env::temp_dir().join("kyu_test_persist_ddl");
        let _ = std::fs::remove_dir_all(&dir);

        // Phase 1: Create schema. The checkpoint on Drop will flush everything.
        {
            let db = Database::open(&dir).unwrap();
            let conn = db.connect();
            conn.query("CREATE NODE TABLE Person (id INT64, PRIMARY KEY (id))")
                .unwrap();
            conn.query("CREATE NODE TABLE Organization (id INT64, name STRING, PRIMARY KEY (id))")
                .unwrap();
        }

        // Phase 2: Verify both tables survived.
        {
            let db = Database::open(&dir).unwrap();
            assert_eq!(db.catalog().num_tables(), 2);
            let snapshot = db.catalog().read();
            assert!(snapshot.find_by_name("Person").is_some());
            assert!(snapshot.find_by_name("Organization").is_some());
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistence_empty_database() {
        let dir = std::env::temp_dir().join("kyu_test_persist_empty_db");
        let _ = std::fs::remove_dir_all(&dir);

        // Open, do nothing, drop.
        {
            let _db = Database::open(&dir).unwrap();
        }

        // Reopen — should be empty.
        {
            let db = Database::open(&dir).unwrap();
            assert_eq!(db.catalog().num_tables(), 0);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ---- Parameterized query tests ----

    #[test]
    fn return_param() {
        let db = Database::in_memory();
        let conn = db.connect();
        let mut params = std::collections::HashMap::new();
        params.insert("x".to_string(), TypedValue::Int64(42));
        let result = conn.query_with_params("RETURN $x AS val", params).unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.row(0), vec![TypedValue::Int64(42)]);
    }

    #[test]
    fn parameterized_where() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, age INT64, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE (n:Person {id: 1, name: 'Alice', age: 30})")
            .unwrap();
        conn.query("CREATE (n:Person {id: 2, name: 'Bob', age: 20})")
            .unwrap();

        let mut params = std::collections::HashMap::new();
        params.insert("min_age".to_string(), TypedValue::Int64(25));
        let result = conn
            .query_with_params(
                "MATCH (p:Person) WHERE p.age > $min_age RETURN p.name",
                params,
            )
            .unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.row(0)[0], TypedValue::String(SmolStr::new("Alice")));
    }

    #[test]
    fn parameterized_create() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, PRIMARY KEY (id))")
            .unwrap();

        let mut params = std::collections::HashMap::new();
        params.insert("id".to_string(), TypedValue::Int64(1));
        params.insert(
            "name".to_string(),
            TypedValue::String(SmolStr::new("Alice")),
        );
        conn.query_with_params("CREATE (n:Person {id: $id, name: $name})", params)
            .unwrap();

        let result = conn.query("MATCH (p:Person) RETURN p.name").unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.row(0)[0], TypedValue::String(SmolStr::new("Alice")));
    }

    #[test]
    fn parameterized_set() {
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, age INT64, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE (n:Person {id: 1, age: 25})").unwrap();

        let mut params = std::collections::HashMap::new();
        params.insert("new_age".to_string(), TypedValue::Int64(31));
        conn.query_with_params(
            "MATCH (p:Person) WHERE p.id = 1 SET p.age = $new_age",
            params,
        )
        .unwrap();

        let result = conn.query("MATCH (p:Person) RETURN p.age").unwrap();
        assert_eq!(result.row(0)[0], TypedValue::Int64(31));
    }

    #[test]
    fn unresolved_param_error() {
        let db = Database::in_memory();
        let conn = db.connect();
        let result = conn.query("RETURN $missing AS val");
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("unresolved parameter")
        );
    }

    #[test]
    fn env_resolved() {
        let db = Database::in_memory();
        let conn = db.connect();
        let mut env = std::collections::HashMap::new();
        env.insert(
            "GREETING".to_string(),
            TypedValue::String(SmolStr::new("hello")),
        );
        let result = conn
            .execute(
                "RETURN env('GREETING') AS val",
                std::collections::HashMap::new(),
                env,
            )
            .unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.row(0)[0], TypedValue::String(SmolStr::new("hello")));
    }

    #[test]
    fn env_missing_returns_null() {
        let db = Database::in_memory();
        let conn = db.connect();
        let result = conn
            .execute(
                "RETURN env('MISSING') AS val",
                std::collections::HashMap::new(),
                std::collections::HashMap::new(),
            )
            .unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.row(0)[0], TypedValue::Null);
    }

    // ---- apply_delta tests ----

    #[test]
    fn list_columns_round_trip() {
        use crate::Connection;
        use kyu_delta::DeltaBatchBuilder;
        use std::collections::HashMap;

        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Npc (id STRING, tags STRING[], scores INT64[], weights DOUBLE[], flags BOOL[], PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE (:Npc {id: 'a', tags: ['guard', 'night'], scores: [1, 2], weights: [0.5], flags: [true]})")
            .unwrap();
        let list = |items: Vec<TypedValue>| TypedValue::List(items);
        conn.query_with_params(
            "CREATE (:Npc {id: $id, tags: $tags, scores: $scores})",
            HashMap::from([
                ("id".to_string(), TypedValue::String("b".into())),
                (
                    "tags".to_string(),
                    list(vec![TypedValue::String("trader".into())]),
                ),
                (
                    "scores".to_string(),
                    list(vec![
                        TypedValue::Int64(7),
                        TypedValue::Int64(8),
                        TypedValue::Int64(9),
                    ]),
                ),
            ]),
        )
        .unwrap();
        let batch = DeltaBatchBuilder::new("npcs", 1)
            .upsert_node(
                "Npc",
                "c",
                vec![],
                [(
                    "tags",
                    list(vec![
                        TypedValue::String("guard".into()),
                        TypedValue::String("trader".into()),
                    ]),
                )],
            )
            .build();
        conn.apply_delta(batch).unwrap();

        let rows = |conn: &Connection, query: &str| -> Vec<Vec<TypedValue>> {
            let result = conn.query(query).unwrap();
            result.iter_rows().map(|row| row.to_vec()).collect()
        };
        assert_eq!(
            rows(
                &conn,
                "MATCH (n:Npc) WHERE n.id = 'a' RETURN n.tags, n.scores, n.weights, n.flags"
            ),
            vec![vec![
                list(vec![
                    TypedValue::String("guard".into()),
                    TypedValue::String("night".into())
                ]),
                list(vec![TypedValue::Int64(1), TypedValue::Int64(2)]),
                list(vec![TypedValue::Double(0.5)]),
                list(vec![TypedValue::Bool(true)]),
            ]]
        );
        assert_eq!(
            rows(
                &conn,
                "MATCH (n:Npc) WHERE 'guard' IN n.tags RETURN n.id ORDER BY n.id"
            ),
            vec![
                vec![TypedValue::String("a".into())],
                vec![TypedValue::String("c".into())]
            ]
        );
        assert_eq!(
            rows(
                &conn,
                "MATCH (n:Npc) WHERE n.id = 'b' RETURN size(n.scores)"
            ),
            vec![vec![TypedValue::Int64(3)]]
        );
        conn.query("MATCH (n:Npc) WHERE n.id = 'a' SET n.tags = ['captain']")
            .unwrap();
        assert_eq!(
            rows(&conn, "MATCH (n:Npc) WHERE n.id = 'a' RETURN n.tags"),
            vec![vec![list(vec![TypedValue::String("captain".into())])]]
        );

        let restored =
            Database::from_snapshot(&db.snapshot(1_048_576).unwrap(), 1_048_576).unwrap();
        assert_eq!(
            rows(
                &restored.connect(),
                "MATCH (n:Npc) WHERE n.id = 'c' RETURN n.tags"
            ),
            vec![vec![list(vec![
                TypedValue::String("guard".into()),
                TypedValue::String("trader".into())
            ])]]
        );
    }

    #[test]
    fn list_columns_survive_restart() {
        let dir = std::env::temp_dir().join("kyu_test_persist_lists");
        let _ = std::fs::remove_dir_all(&dir);
        {
            let db = Database::open(&dir).unwrap();
            let conn = db.connect();
            conn.query("CREATE NODE TABLE Npc (id STRING, tags STRING[], PRIMARY KEY (id))")
                .unwrap();
            conn.query("CREATE (:Npc {id: 'a', tags: ['guard', 'night']})")
                .unwrap();
            conn.query("CREATE (:Npc {id: 'b', tags: []})").unwrap();
        }
        {
            let db = Database::open(&dir).unwrap();
            let result = db
                .connect()
                .query("MATCH (n:Npc) RETURN n.id, n.tags ORDER BY n.id")
                .unwrap();
            let rows: Vec<Vec<TypedValue>> = result.iter_rows().map(|row| row.to_vec()).collect();
            assert_eq!(
                rows,
                vec![
                    vec![
                        TypedValue::String("a".into()),
                        TypedValue::List(vec![
                            TypedValue::String("guard".into()),
                            TypedValue::String("night".into())
                        ]),
                    ],
                    vec![TypedValue::String("b".into()), TypedValue::List(vec![])],
                ]
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn delta_upsert_new_nodes() {
        use kyu_delta::DeltaBatchBuilder;

        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Function (name STRING, lines INT64, PRIMARY KEY (name))")
            .unwrap();

        let batch = DeltaBatchBuilder::new("file:main.rs", 1)
            .upsert_node(
                "Function",
                "main",
                vec![],
                [("lines", TypedValue::Int64(42))],
            )
            .upsert_node(
                "Function",
                "helper",
                vec![],
                [("lines", TypedValue::Int64(10))],
            )
            .build();

        let stats = conn.apply_delta(batch).unwrap();
        assert_eq!(stats.nodes_created, 2);
        assert_eq!(stats.nodes_updated, 0);

        let result = conn
            .query("MATCH (f:Function) RETURN f.name, f.lines")
            .unwrap();
        assert_eq!(result.num_rows(), 2);
    }

    #[test]
    fn delta_upsert_existing_node_merges() {
        use kyu_delta::DeltaBatchBuilder;

        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Function (name STRING, lines INT64, PRIMARY KEY (name))")
            .unwrap();

        // Create initial node.
        let batch1 = DeltaBatchBuilder::new("file:main.rs", 1)
            .upsert_node(
                "Function",
                "main",
                vec![],
                [("lines", TypedValue::Int64(42))],
            )
            .build();
        conn.apply_delta(batch1).unwrap();

        // Upsert same node with updated lines.
        let batch2 = DeltaBatchBuilder::new("file:main.rs", 2)
            .upsert_node(
                "Function",
                "main",
                vec![],
                [("lines", TypedValue::Int64(50))],
            )
            .build();
        let stats = conn.apply_delta(batch2).unwrap();
        assert_eq!(stats.nodes_created, 0);
        assert_eq!(stats.nodes_updated, 1);

        let result = conn
            .query("MATCH (f:Function) WHERE f.name = 'main' RETURN f.lines")
            .unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.row(0)[0], TypedValue::Int64(50));
    }

    #[test]
    fn delta_delete_node() {
        use kyu_delta::DeltaBatchBuilder;

        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE (n:Person {id: 1, name: 'Alice'})")
            .unwrap();
        conn.query("CREATE (n:Person {id: 2, name: 'Bob'})")
            .unwrap();

        let batch = DeltaBatchBuilder::new("cleanup", 1)
            .delete_node("Person", "1")
            .build();
        let stats = conn.apply_delta(batch).unwrap();
        assert_eq!(stats.nodes_deleted, 1);

        let result = conn.query("MATCH (p:Person) RETURN p.name").unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.row(0)[0], TypedValue::String(SmolStr::new("Bob")));
    }

    fn string_list(values: &[&str]) -> TypedValue {
        TypedValue::List(
            values
                .iter()
                .map(|v| TypedValue::String(SmolStr::new(*v)))
                .collect(),
        )
    }

    fn row_count(
        conn: &crate::connection::Connection,
        query: &str,
        params: Vec<(&str, TypedValue)>,
    ) -> usize {
        let params = params
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect();
        conn.query_with_params(query, params).unwrap().num_rows()
    }

    /// Person rows `a` and `b`, written by CREATE (`delta` false) or by a delta.
    fn people(delta: bool) -> (Database, crate::connection::Connection) {
        use kyu_delta::DeltaBatchBuilder;
        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id STRING, name STRING, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE REL TABLE KNOWS (FROM Person TO Person, since INT64)")
            .unwrap();
        if delta {
            let batch = DeltaBatchBuilder::new("t", 1)
                .upsert_node(
                    "Person",
                    "a",
                    vec![],
                    [("name", TypedValue::String(SmolStr::new("Ann")))],
                )
                .upsert_node(
                    "Person",
                    "b",
                    vec![],
                    [("name", TypedValue::String(SmolStr::new("Bob")))],
                )
                .upsert_edge(
                    "Person",
                    "a",
                    "KNOWS",
                    "Person",
                    "b",
                    [("since", TypedValue::Int64(2024))],
                )
                .build();
            conn.apply_delta(batch).unwrap();
        } else {
            conn.query("CREATE (n:Person {id: 'a', name: 'Ann'})")
                .unwrap();
            conn.query("CREATE (n:Person {id: 'b', name: 'Bob'})")
                .unwrap();
            conn.query("MATCH (a:Person), (b:Person) WHERE a.id = 'a' AND b.id = 'b' CREATE (a)-[:KNOWS {since: 2024}]->(b)").unwrap();
        }
        (db, conn)
    }

    #[test]
    fn list_parameter_membership() {
        for delta in [false, true] {
            let (_db, conn) = people(delta);
            let names = || vec![("names", string_list(&["Bob", "Zed"]))];
            assert_eq!(
                row_count(
                    &conn,
                    "MATCH (p:Person) WHERE p.name IN ['Bob', 'Zed'] RETURN p.id",
                    vec![]
                ),
                1,
                "literal list, delta {delta}"
            );
            assert_eq!(
                row_count(
                    &conn,
                    "MATCH (p:Person) WHERE p.name IN $names RETURN p.id",
                    names()
                ),
                1,
                "IN parameter, delta {delta}"
            );
            assert_eq!(
                row_count(
                    &conn,
                    "MATCH (p:Person) WHERE p.id IN $ids RETURN p.id",
                    vec![("ids", string_list(&["a", "b"]))]
                ),
                2,
                "IN on key, delta {delta}"
            );
            assert_eq!(
                row_count(
                    &conn,
                    "UNWIND $names AS wanted MATCH (p:Person) WHERE p.name = wanted RETURN p.id",
                    names()
                ),
                1,
                "UNWIND parameter, delta {delta}"
            );
        }
    }

    #[test]
    fn unwind_then_match_keeps_column_order() {
        let (_db, conn) = people(false);
        let params = vec![("names".to_string(), string_list(&["Bob"]))]
            .into_iter()
            .collect();
        let result = conn
            .query_with_params(
                "UNWIND $names AS wanted MATCH (p:Person) RETURN p.id, p.name, wanted",
                params,
            )
            .unwrap();
        let mut rows: Vec<Vec<TypedValue>> = result.iter_rows().map(|row| row.to_vec()).collect();
        rows.sort_by_key(|row| format!("{:?}", row[0]));
        let s = |v: &str| TypedValue::String(SmolStr::new(v));
        assert_eq!(
            rows,
            vec![
                vec![s("a"), s("Ann"), s("Bob")],
                vec![s("b"), s("Bob"), s("Bob")]
            ]
        );
    }

    #[test]
    fn named_relationship_variable() {
        for delta in [false, true] {
            let (_db, conn) = people(delta);
            assert_eq!(
                row_count(
                    &conn,
                    "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.id",
                    vec![]
                ),
                1,
                "unnamed, delta {delta}"
            );
            assert_eq!(
                row_count(
                    &conn,
                    "MATCH (a:Person)-[k:KNOWS]->(b:Person) RETURN b.id",
                    vec![]
                ),
                1,
                "named, delta {delta}"
            );
            let result = conn
                .query("MATCH (a:Person)-[k:KNOWS]->(b:Person) RETURN k.since")
                .unwrap();
            assert_eq!(result.num_rows(), 1, "edge property, delta {delta}");
            assert_eq!(
                result.row(0)[0],
                TypedValue::Int64(2024),
                "edge property value, delta {delta}"
            );
        }
    }

    #[test]
    fn delta_upsert_and_delete_edges() {
        use kyu_delta::DeltaBatchBuilder;

        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE REL TABLE KNOWS (FROM Person TO Person, since INT64)")
            .unwrap();
        conn.query("CREATE (n:Person {id: 1})").unwrap();
        conn.query("CREATE (n:Person {id: 2})").unwrap();

        // Create edge via delta.
        let batch = DeltaBatchBuilder::new("social", 1)
            .upsert_edge(
                "Person",
                "1",
                "KNOWS",
                "Person",
                "2",
                [("since", TypedValue::Int64(2024))],
            )
            .build();
        let stats = conn.apply_delta(batch).unwrap();
        assert_eq!(stats.edges_created, 1);

        // Verify edge exists.
        let storage = db.storage().read().unwrap();
        let catalog = db.catalog().read();
        let rel_table_id = catalog.find_by_name("KNOWS").unwrap().table_id();
        let rows = storage.scan_rows(rel_table_id).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1[0], TypedValue::Int64(1)); // src
        assert_eq!(rows[0].1[1], TypedValue::Int64(2)); // dst
        assert_eq!(rows[0].1[2], TypedValue::Int64(2024)); // since
        drop(storage);
        drop(catalog);

        // Update edge property.
        let batch2 = DeltaBatchBuilder::new("social", 2)
            .upsert_edge(
                "Person",
                "1",
                "KNOWS",
                "Person",
                "2",
                [("since", TypedValue::Int64(2025))],
            )
            .build();
        let stats2 = conn.apply_delta(batch2).unwrap();
        assert_eq!(stats2.edges_updated, 1);

        let storage = db.storage().read().unwrap();
        let rows = storage.scan_rows(rel_table_id).unwrap();
        assert_eq!(rows[0].1[2], TypedValue::Int64(2025));
        drop(storage);

        // Delete edge.
        let batch3 = DeltaBatchBuilder::new("social", 3)
            .delete_edge("Person", "1", "KNOWS", "Person", "2")
            .build();
        let stats3 = conn.apply_delta(batch3).unwrap();
        assert_eq!(stats3.edges_deleted, 1);

        let storage = db.storage().read().unwrap();
        let rows = storage.scan_rows(rel_table_id).unwrap();
        assert_eq!(rows.len(), 0);
    }

    #[test]
    fn delta_idempotent_replay() {
        use kyu_delta::DeltaBatchBuilder;

        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE File (path STRING, hash STRING, PRIMARY KEY (path))")
            .unwrap();

        let batch = DeltaBatchBuilder::new("watcher", 100)
            .upsert_node(
                "File",
                "src/main.rs",
                vec![],
                [("hash", TypedValue::String(SmolStr::new("abc123")))],
            )
            .build();

        // Apply once.
        let stats1 = conn.apply_delta(batch.clone()).unwrap();
        assert_eq!(stats1.nodes_created, 1);

        // Apply again — same batch is idempotent (update, not create).
        let stats2 = conn.apply_delta(batch).unwrap();
        assert_eq!(stats2.nodes_created, 0);
        assert_eq!(stats2.nodes_updated, 1);

        // Still only one row.
        let result = conn.query("MATCH (f:File) RETURN f.path").unwrap();
        assert_eq!(result.num_rows(), 1);
    }

    #[test]
    fn delta_stats_correct() {
        use kyu_delta::DeltaBatchBuilder;

        let db = Database::in_memory();
        let conn = db.connect();
        conn.query("CREATE NODE TABLE Person (id INT64, name STRING, PRIMARY KEY (id))")
            .unwrap();
        conn.query("CREATE REL TABLE KNOWS (FROM Person TO Person)")
            .unwrap();

        let batch = DeltaBatchBuilder::new("test", 1)
            .upsert_node(
                "Person",
                "1",
                vec![],
                [("name", TypedValue::String(SmolStr::new("Alice")))],
            )
            .upsert_node(
                "Person",
                "2",
                vec![],
                [("name", TypedValue::String(SmolStr::new("Bob")))],
            )
            .upsert_edge(
                "Person",
                "1",
                "KNOWS",
                "Person",
                "2",
                Vec::<(&str, TypedValue)>::new(),
            )
            .build();

        let stats = conn.apply_delta(batch).unwrap();
        assert_eq!(stats.nodes_created, 2);
        assert_eq!(stats.edges_created, 1);
        assert_eq!(stats.total_deltas, 3);
        assert!(stats.elapsed_micros > 0);
    }

    #[test]
    fn inline_property_filter_with_relationship() {
        let db = Database::in_memory();
        let conn = db.connect();

        // Schema
        conn.query("CREATE NODE TABLE Vendor(id STRING, name STRING, PRIMARY KEY(id))")
            .unwrap();
        conn.query("CREATE NODE TABLE Invoice(id STRING, num STRING, PRIMARY KEY(id))")
            .unwrap();
        conn.query("CREATE REL TABLE SUPPLIES(FROM Vendor TO Invoice, since STRING)")
            .unwrap();

        // Data: 2 vendors, 3 invoices
        conn.query("CREATE (v:Vendor {id: 'vendor-aaa', name: 'Alpha Corp'})")
            .unwrap();
        conn.query("CREATE (v:Vendor {id: 'vendor-bbb', name: 'Beta Services'})")
            .unwrap();
        conn.query("CREATE (i:Invoice {id: 'inv-001', num: 'RT-001'})")
            .unwrap();
        conn.query("CREATE (i:Invoice {id: 'inv-002', num: 'RT-002'})")
            .unwrap();
        conn.query("CREATE (i:Invoice {id: 'inv-003', num: 'RT-003'})")
            .unwrap();

        // Edges: vendor-aaa -> inv-001, inv-002; vendor-bbb -> inv-003
        conn.query("MATCH (v:Vendor) WHERE v.id = 'vendor-aaa' MATCH (i:Invoice) WHERE i.id = 'inv-001' CREATE (v)-[:SUPPLIES {since: '2024-03-01'}]->(i)").unwrap();
        conn.query("MATCH (v:Vendor) WHERE v.id = 'vendor-aaa' MATCH (i:Invoice) WHERE i.id = 'inv-002' CREATE (v)-[:SUPPLIES {since: '2024-04-01'}]->(i)").unwrap();
        conn.query("MATCH (v:Vendor) WHERE v.id = 'vendor-bbb' MATCH (i:Invoice) WHERE i.id = 'inv-003' CREATE (v)-[:SUPPLIES {since: '2024-05-01'}]->(i)").unwrap();

        // Query with inline property filter — should return only inv-001 and inv-002.
        let result = conn
            .query("MATCH (v:Vendor {id: 'vendor-aaa'})-[:SUPPLIES]->(i:Invoice) RETURN i.id")
            .unwrap();
        assert_eq!(
            result.num_rows(),
            2,
            "Expected 2 invoices for vendor-aaa, got {}",
            result.num_rows()
        );

        let mut ids: Vec<String> = (0..result.num_rows())
            .map(|i| match &result.row(i)[0] {
                TypedValue::String(s) => s.to_string(),
                other => panic!("expected String, got {:?}", other),
            })
            .collect();
        ids.sort();
        assert_eq!(ids, vec!["inv-001", "inv-002"]);
    }

    #[test]
    fn comma_separated_match_create_rel() {
        let db = Database::in_memory();
        let conn = db.connect();

        conn.query("CREATE NODE TABLE Person(id STRING, name STRING, PRIMARY KEY(id))")
            .unwrap();
        conn.query("CREATE REL TABLE KNOWS(FROM Person TO Person)")
            .unwrap();

        conn.query("CREATE (p:Person {id: 'a', name: 'Alice'})")
            .unwrap();
        conn.query("CREATE (p:Person {id: 'b', name: 'Bob'})")
            .unwrap();

        // Comma-separated MATCH + CREATE (single MATCH clause, two patterns).
        conn.query("MATCH (a:Person {id: 'a'}), (b:Person {id: 'b'}) CREATE (a)-[:KNOWS]->(b)")
            .unwrap();

        // Verify the edge was created using relationship traversal.
        let result = conn
            .query("MATCH (a:Person {id: 'a'})-[:KNOWS]->(b:Person) RETURN b.name")
            .unwrap();
        assert_eq!(result.num_rows(), 1);
    }

    #[test]
    fn reverse_edge_traversal() {
        let db = Database::in_memory();
        let conn = db.connect();

        conn.query("CREATE NODE TABLE Vendor(id STRING, name STRING, PRIMARY KEY(id))")
            .unwrap();
        conn.query("CREATE NODE TABLE Invoice(id STRING, num STRING, PRIMARY KEY(id))")
            .unwrap();
        conn.query("CREATE REL TABLE SUPPLIES(FROM Vendor TO Invoice)")
            .unwrap();

        conn.query("CREATE (v:Vendor {id: 'v1', name: 'Acme'})")
            .unwrap();
        conn.query("CREATE (i:Invoice {id: 'inv-1', num: 'A'})")
            .unwrap();
        conn.query("CREATE (i:Invoice {id: 'inv-2', num: 'B'})")
            .unwrap();

        // v1 supplies both invoices.
        conn.query("MATCH (v:Vendor) WHERE v.id = 'v1' MATCH (i:Invoice) WHERE i.id = 'inv-1' CREATE (v)-[:SUPPLIES]->(i)").unwrap();
        conn.query("MATCH (v:Vendor) WHERE v.id = 'v1' MATCH (i:Invoice) WHERE i.id = 'inv-2' CREATE (v)-[:SUPPLIES]->(i)").unwrap();

        // Forward: from vendor to invoices.
        let fwd = conn
            .query("MATCH (v:Vendor {id: 'v1'})-[:SUPPLIES]->(i:Invoice) RETURN i.id")
            .unwrap();
        assert_eq!(
            fwd.num_rows(),
            2,
            "forward traversal should return 2 invoices"
        );

        // Reverse: from invoice back to vendor.
        let rev = conn
            .query("MATCH (i:Invoice {id: 'inv-1'})<-[:SUPPLIES]-(v:Vendor) RETURN v.name")
            .unwrap();
        assert_eq!(
            rev.num_rows(),
            1,
            "reverse traversal should return 1 vendor"
        );

        // Multi-hop with reverse then forward:
        // Start at inv-2, go back to vendor, then forward to inv-1.
        let hop = conn
            .query("MATCH (i:Invoice {id: 'inv-2'})<-[:SUPPLIES]-(v:Vendor)-[:SUPPLIES]->(i2:Invoice) WHERE i2.id <> 'inv-2' RETURN i2.id")
            .unwrap();
        assert_eq!(
            hop.num_rows(),
            1,
            "multi-hop reverse+forward should return 1 invoice"
        );
    }

    /// The rows of `query`, with each value as text.
    fn texts(conn: &crate::connection::Connection, query: &str) -> Vec<Vec<String>> {
        let result = conn
            .query(query)
            .unwrap_or_else(|e| panic!("{query}: {e:?}"));
        result
            .iter_rows()
            .map(|row| {
                row.iter()
                    .map(|value| match value {
                        TypedValue::String(s) => s.to_string(),
                        TypedValue::Int64(i) => i.to_string(),
                        other => format!("{other:?}"),
                    })
                    .collect()
            })
            .collect()
    }

    fn table(rows: &[&[&str]]) -> Vec<Vec<String>> {
        rows.iter()
            .map(|row| row.iter().map(|s| s.to_string()).collect())
            .collect()
    }

    /// Persons a (Ann), b (Bob) and c (Amy).
    fn three_people(delta: bool) -> (Database, crate::connection::Connection) {
        let (db, conn) = people(delta);
        conn.query("CREATE (n:Person {id: 'c', name: 'Amy'})")
            .unwrap();
        (db, conn)
    }

    #[test]
    fn order_by_keys() {
        let (_db, conn) = three_people(false);
        let cases: &[(&str, &[&[&str]])] = &[
            (
                "MATCH (p:Person) RETURN p.id ORDER BY p.name",
                &[&["c"], &["a"], &["b"]],
            ),
            (
                "MATCH (p:Person) RETURN p.name AS n ORDER BY n DESC",
                &[&["Bob"], &["Ann"], &["Amy"]],
            ),
            (
                "MATCH (p:Person) RETURN p.id AS id, p.name AS name ORDER BY name",
                &[&["c", "Amy"], &["a", "Ann"], &["b", "Bob"]],
            ),
            (
                "MATCH (p:Person) RETURN p.id ORDER BY lower(p.name) DESC LIMIT 2",
                &[&["b"], &["a"]],
            ),
            (
                "MATCH (p:Person) RETURN DISTINCT p.name ORDER BY p.name",
                &[&["Amy"], &["Ann"], &["Bob"]],
            ),
            (
                "MATCH (p:Person) RETURN count(*) AS c, p.name ORDER BY c DESC, p.name",
                &[&["1", "Amy"], &["1", "Ann"], &["1", "Bob"]],
            ),
            (
                "MATCH (p:Person) UNWIND [2, 1] AS x RETURN p.id, x ORDER BY p.id, x LIMIT 3",
                &[&["a", "1"], &["a", "2"], &["b", "1"]],
            ),
            (
                "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.name ORDER BY b.name",
                &[&["Ann", "Bob"]],
            ),
            (
                "MATCH (p:Person) RETURN p.name, lower(p.name) ORDER BY p.name",
                &[&["Amy", "amy"], &["Ann", "ann"], &["Bob", "bob"]],
            ),
        ];
        for (query, rows) in cases {
            assert_eq!(texts(&conn, query), table(rows), "{query}");
        }
        for query in [
            "MATCH (p:Person) RETURN DISTINCT p.name ORDER BY p.id",
            "MATCH (p:Person) RETURN count(*) AS c ORDER BY p.name",
        ] {
            assert!(conn.query(query).is_err(), "{query}");
        }
    }

    #[test]
    fn with_passes_variables() {
        for delta in [false, true] {
            let (_db, conn) = three_people(delta);
            let cases: &[(&str, &[&[&str]])] = &[
                (
                    "MATCH (p:Person) WITH p.name AS name, p.id AS id ORDER BY id DESC RETURN name, id",
                    &[&["Amy", "c"], &["Bob", "b"], &["Ann", "a"]],
                ),
                (
                    "MATCH (p:Person) WITH p ORDER BY p.name LIMIT 2 RETURN p.id, p.name",
                    &[&["c", "Amy"], &["a", "Ann"]],
                ),
                (
                    "MATCH (p:Person) WITH p, p.name AS n RETURN n, p.id ORDER BY p.id DESC",
                    &[&["Amy", "c"], &["Bob", "b"], &["Ann", "a"]],
                ),
                (
                    "MATCH (p:Person) WITH p.name AS n, p.name AS m RETURN n, m ORDER BY n",
                    &[&["Amy", "Amy"], &["Ann", "Ann"], &["Bob", "Bob"]],
                ),
                (
                    "MATCH (p:Person) WITH p.name AS name, count(*) AS c RETURN c, name ORDER BY name DESC",
                    &[&["1", "Bob"], &["1", "Ann"], &["1", "Amy"]],
                ),
                (
                    "MATCH (p:Person) WITH p MATCH (q:Person) WHERE q.id <> p.id AND p.id = 'a' RETURN q.id ORDER BY q.id",
                    &[&["b"], &["c"]],
                ),
                (
                    "MATCH (p:Person) WITH p WHERE p.name = 'Bob' RETURN p.id",
                    &[&["b"]],
                ),
                (
                    "MATCH (p:Person) WITH p.name AS name WHERE name = 'Bob' RETURN name",
                    &[&["Bob"]],
                ),
                (
                    "UNWIND ['Bob'] AS w MATCH (p:Person) WITH p, w WHERE p.name = w RETURN p.id",
                    &[&["b"]],
                ),
                (
                    "MATCH (p:Person) WITH p ORDER BY p.name LIMIT 2 WHERE p.name <> 'Amy' RETURN p.id",
                    &[&["a"]],
                ),
            ];
            for (query, rows) in cases {
                assert_eq!(texts(&conn, query), table(rows), "{query}, delta {delta}");
            }
        }
    }
}

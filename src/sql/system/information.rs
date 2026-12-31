//! `information_schema`, the system tables that the SQL standard describes. Their columns are those of Postgres 16.

use super::*;
use crate::sql::name::is_temporary;
use crate::sql::rights::Role;

const GRANTS_ON_TABLES: &str = "grantor text, grantee text, table_catalog text, table_schema text, \
                                table_name text, privilege_type text, is_grantable text, with_hierarchy text";
const GRANTS_ON_COLUMNS: &str = "grantor text, grantee text, table_catalog text, table_schema text, \
                                 table_name text, column_name text, privilege_type text, is_grantable text";

/// They have no fixed oids in Postgres.
pub(super) const DEFINITIONS: &[Definition] = &[
    Definition {
        name: "tables",
        oid: 13_001,
        is_view: true,
        columns: "table_catalog text, table_schema text, table_name text, table_type text, \
                  self_referencing_column_name? text, reference_generation? text, user_defined_type_catalog? text, \
                  user_defined_type_schema? text, user_defined_type_name? text, is_insertable_into text, is_typed \
                  text, commit_action? text",
    },
    Definition {
        name: "columns",
        oid: 13_002,
        is_view: true,
        columns: "table_catalog text, table_schema text, table_name text, column_name text, ordinal_position int4, \
                  column_default? text, is_nullable text, data_type text, character_maximum_length? int4, \
                  character_octet_length? int4, numeric_precision? int4, numeric_precision_radix? int4, \
                  numeric_scale? int4, datetime_precision? int4, interval_type? text, interval_precision? int4, \
                  character_set_catalog? text, character_set_schema? text, character_set_name? text, \
                  collation_catalog? text, collation_schema? text, collation_name? text, domain_catalog? text, \
                  domain_schema? text, domain_name? text, udt_catalog text, udt_schema text, udt_name text, \
                  scope_catalog? text, scope_schema? text, scope_name? text, maximum_cardinality? int4, \
                  dtd_identifier text, is_self_referencing text, is_identity text, identity_generation? text, \
                  identity_start? text, identity_increment? text, identity_maximum? text, identity_minimum? text, \
                  identity_cycle text, is_generated text, generation_expression? text, is_updatable text",
    },
    Definition {
        name: "views",
        oid: 13_003,
        is_view: true,
        columns: "table_catalog text, table_schema text, table_name text, view_definition text, check_option text, \
                  is_updatable text, is_insertable_into text, is_trigger_updatable text, is_trigger_deletable \
                  text, is_trigger_insertable_into text",
    },
    Definition {
        name: "information_schema_catalog_name",
        oid: 13_004,
        is_view: true,
        columns: "catalog_name text",
    },
    Definition {
        name: "schemata",
        oid: 13_005,
        is_view: true,
        columns: "catalog_name text, schema_name text, schema_owner text, default_character_set_catalog? text, \
                  default_character_set_schema? text, default_character_set_name? text, sql_path? text",
    },
    Definition {
        name: "sequences",
        oid: 13_006,
        is_view: true,
        columns: "sequence_catalog text, sequence_schema text, sequence_name text, data_type text, \
                  numeric_precision int4, numeric_precision_radix int4, numeric_scale int4, start_value text, \
                  minimum_value text, maximum_value text, increment text, cycle_option text",
    },
    Definition {
        name: "table_constraints",
        oid: 13_007,
        is_view: true,
        columns: "constraint_catalog text, constraint_schema text, constraint_name text, table_catalog text, \
                  table_schema text, table_name text, constraint_type text, is_deferrable text, initially_deferred \
                  text, enforced text, nulls_distinct? text",
    },
    Definition {
        name: "key_column_usage",
        oid: 13_008,
        is_view: true,
        columns: "constraint_catalog text, constraint_schema text, constraint_name text, table_catalog text, \
                  table_schema text, table_name text, column_name text, ordinal_position int4, \
                  position_in_unique_constraint? int4",
    },
    Definition {
        name: "constraint_column_usage",
        oid: 13_009,
        is_view: true,
        columns: "table_catalog text, table_schema text, table_name text, column_name text, constraint_catalog \
                  text, constraint_schema text, constraint_name text",
    },
    Definition {
        name: "constraint_table_usage",
        oid: 13_010,
        is_view: true,
        columns: "table_catalog text, table_schema text, table_name text, constraint_catalog text, \
                  constraint_schema text, constraint_name text",
    },
    Definition {
        name: "referential_constraints",
        oid: 13_011,
        is_view: true,
        columns: "constraint_catalog text, constraint_schema text, constraint_name text, \
                  unique_constraint_catalog? text, unique_constraint_schema? text, unique_constraint_name? text, \
                  match_option text, update_rule text, delete_rule text",
    },
    Definition {
        name: "check_constraints",
        oid: 13_012,
        is_view: true,
        columns: "constraint_catalog text, constraint_schema text, constraint_name text, check_clause text",
    },
    Definition {
        name: "view_table_usage",
        oid: 13_013,
        is_view: true,
        columns: "view_catalog text, view_schema text, view_name text, table_catalog text, table_schema text, \
                  table_name text",
    },
    Definition {
        name: "enabled_roles",
        oid: 13_014,
        is_view: true,
        columns: "role_name text",
    },
    Definition {
        name: "character_sets",
        oid: 13_015,
        is_view: true,
        columns: "character_set_catalog? text, character_set_schema? text, character_set_name text, \
                  character_repertoire text, form_of_use text, default_collate_catalog text, \
                  default_collate_schema? text, default_collate_name? text",
    },
    Definition {
        name: "table_privileges",
        oid: 13_025,
        is_view: true,
        columns: GRANTS_ON_TABLES,
    },
    Definition {
        name: "role_table_grants",
        oid: 13_026,
        is_view: true,
        columns: GRANTS_ON_TABLES,
    },
    Definition {
        name: "column_privileges",
        oid: 13_027,
        is_view: true,
        columns: GRANTS_ON_COLUMNS,
    },
    Definition {
        name: "role_column_grants",
        oid: 13_028,
        is_view: true,
        columns: GRANTS_ON_COLUMNS,
    },
    Definition {
        name: "applicable_roles",
        oid: 13_029,
        is_view: true,
        columns: "grantee text, role_name text, is_grantable text",
    },
    // There is nothing of these here.
    Definition {
        name: "triggers",
        oid: 13_016,
        is_view: true,
        columns: "trigger_catalog? text, trigger_schema? text, trigger_name? text, event_manipulation? text, \
                  event_object_catalog? text, event_object_schema? text, event_object_table? text, action_order? \
                  int4, action_condition? text, action_statement? text, action_orientation? text, action_timing? \
                  text, action_reference_old_table? text, action_reference_new_table? text, \
                  action_reference_old_row? text, action_reference_new_row? text, created? timestamptz",
    },
    Definition {
        name: "triggered_update_columns",
        oid: 13_017,
        is_view: true,
        columns: "trigger_catalog? text, trigger_schema? text, trigger_name? text, event_object_catalog? text, \
                  event_object_schema? text, event_object_table? text, event_object_column? text",
    },
    Definition {
        name: "routines",
        oid: 13_018,
        is_view: true,
        columns: "specific_catalog? text, specific_schema? text, specific_name? text, routine_catalog? text, \
                  routine_schema? text, routine_name? text, routine_type? text, module_catalog? text, \
                  module_schema? text, module_name? text, udt_catalog? text, udt_schema? text, udt_name? text, \
                  data_type? text, character_maximum_length? int4, character_octet_length? int4, \
                  character_set_catalog? text, character_set_schema? text, character_set_name? text, \
                  collation_catalog? text, collation_schema? text, collation_name? text, numeric_precision? int4, \
                  numeric_precision_radix? int4, numeric_scale? int4, datetime_precision? int4, interval_type? \
                  text, interval_precision? int4, type_udt_catalog? text, type_udt_schema? text, type_udt_name? \
                  text, scope_catalog? text, scope_schema? text, scope_name? text, maximum_cardinality? int4, \
                  dtd_identifier? text, routine_body? text, routine_definition? text, external_name? text, \
                  external_language? text, parameter_style? text, is_deterministic? text, sql_data_access? text, \
                  is_null_call? text, sql_path? text, schema_level_routine? text, max_dynamic_result_sets? int4, \
                  is_user_defined_cast? text, is_implicitly_invocable? text, security_type? text, \
                  to_sql_specific_catalog? text, to_sql_specific_schema? text, to_sql_specific_name? text, \
                  as_locator? text, created? timestamptz, last_altered? timestamptz, new_savepoint_level? text, \
                  is_udt_dependent? text, result_cast_from_data_type? text, result_cast_as_locator? text, \
                  result_cast_char_max_length? int4, result_cast_char_octet_length? int4, \
                  result_cast_char_set_catalog? text, result_cast_char_set_schema? text, \
                  result_cast_char_set_name? text, result_cast_collation_catalog? text, \
                  result_cast_collation_schema? text, result_cast_collation_name? text, \
                  result_cast_numeric_precision? int4, result_cast_numeric_precision_radix? int4, \
                  result_cast_numeric_scale? int4, result_cast_datetime_precision? int4, \
                  result_cast_interval_type? text, result_cast_interval_precision? int4, \
                  result_cast_type_udt_catalog? text, result_cast_type_udt_schema? text, \
                  result_cast_type_udt_name? text, result_cast_scope_catalog? text, result_cast_scope_schema? \
                  text, result_cast_scope_name? text, result_cast_maximum_cardinality? int4, \
                  result_cast_dtd_identifier? text",
    },
    Definition {
        name: "parameters",
        oid: 13_019,
        is_view: true,
        columns: "specific_catalog? text, specific_schema? text, specific_name? text, ordinal_position? int4, \
                  parameter_mode? text, is_result? text, as_locator? text, parameter_name? text, data_type? text, \
                  character_maximum_length? int4, character_octet_length? int4, character_set_catalog? text, \
                  character_set_schema? text, character_set_name? text, collation_catalog? text, collation_schema? \
                  text, collation_name? text, numeric_precision? int4, numeric_precision_radix? int4, \
                  numeric_scale? int4, datetime_precision? int4, interval_type? text, interval_precision? int4, \
                  udt_catalog? text, udt_schema? text, udt_name? text, scope_catalog? text, scope_schema? text, \
                  scope_name? text, maximum_cardinality? int4, dtd_identifier? text, parameter_default? text",
    },
    Definition {
        name: "domains",
        oid: 13_020,
        is_view: true,
        columns: "domain_catalog? text, domain_schema? text, domain_name? text, data_type? text, \
                  character_maximum_length? int4, character_octet_length? int4, character_set_catalog? text, \
                  character_set_schema? text, character_set_name? text, collation_catalog? text, collation_schema? \
                  text, collation_name? text, numeric_precision? int4, numeric_precision_radix? int4, \
                  numeric_scale? int4, datetime_precision? int4, interval_type? text, interval_precision? int4, \
                  domain_default? text, udt_catalog? text, udt_schema? text, udt_name? text, scope_catalog? text, \
                  scope_schema? text, scope_name? text, maximum_cardinality? int4, dtd_identifier? text",
    },
    Definition {
        name: "domain_constraints",
        oid: 13_021,
        is_view: true,
        columns: "constraint_catalog? text, constraint_schema? text, constraint_name? text, domain_catalog? text, \
                  domain_schema? text, domain_name? text, is_deferrable? text, initially_deferred? text",
    },
    Definition {
        name: "foreign_tables",
        oid: 13_022,
        is_view: true,
        columns: "foreign_table_catalog? text, foreign_table_schema? text, foreign_table_name? text, \
                  foreign_server_catalog? text, foreign_server_name? text",
    },
    Definition {
        name: "foreign_servers",
        oid: 13_023,
        is_view: true,
        columns: "foreign_server_catalog? text, foreign_server_name? text, foreign_data_wrapper_catalog? text, \
                  foreign_data_wrapper_name? text, foreign_server_type? text, foreign_server_version? text, \
                  authorization_identifier? text",
    },
    Definition {
        name: "user_defined_types",
        oid: 13_024,
        is_view: true,
        columns: "user_defined_type_catalog? text, user_defined_type_schema? text, user_defined_type_name? text, \
                  user_defined_type_category? text, is_instantiable? text, is_final? text, ordering_form? text, \
                  ordering_category? text, ordering_routine_catalog? text, ordering_routine_schema? text, \
                  ordering_routine_name? text, reference_type? text, data_type? text, character_maximum_length? \
                  int4, character_octet_length? int4, character_set_catalog? text, character_set_schema? text, \
                  character_set_name? text, collation_catalog? text, collation_schema? text, collation_name? text, \
                  numeric_precision? int4, numeric_precision_radix? int4, numeric_scale? int4, datetime_precision? \
                  int4, interval_type? text, interval_precision? int4, source_dtd_identifier? text, \
                  ref_dtd_identifier? text",
    },
];

/// How the standard says yes and no.
pub(super) fn yes(is_so: bool) -> Value {
    text(if is_so { "YES" } else { "NO" })
}

/// A constraint with its table.
struct Listing<'a> {
    of: &'a Arc<Table>,
    name: &'a str,
    constraint: &'a Constraint,
}

impl SchemaTable {
    /// The same as [`Self::row`], but with the only name that a database can have, and this one for all schemas.
    pub(super) fn information_row<const N: usize>(
        &self,
        schema: &str,
        values: [(&str, Value); N],
    ) -> Vec<Value> {
        let mut row = self.row([]);
        for (column, value) in self.columns.iter().zip(&mut row) {
            if !column.not_null {
                continue;
            }
            if column.name.ends_with("_catalog") {
                *value = text(DATABASE_NAME);
            } else if column.name.ends_with("_schema") {
                *value = text(schema);
            }
        }
        for (name, value) in values {
            self.set(&mut row, name, value);
        }
        row
    }
}

impl System {
    pub(super) fn information(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        match table.name {
            "tables" => self.tables_and_views(table),
            "columns" => self.columns_view(table),
            "views" => self.definitions_of_views(table),
            "information_schema_catalog_name" => {
                vec![table.row([("catalog_name", text(DATABASE_NAME))])]
            }
            "schemata" => self.schemata(table),
            "sequences" => self.sequences_of_users(table),
            "table_constraints" => self.table_constraints(table),
            "key_column_usage" => self.key_columns(table),
            "constraint_column_usage" => self.columns_of_constraints(table),
            "constraint_table_usage" => self.tables_of_constraints(table),
            "referential_constraints" => self.foreign_keys(table),
            "check_constraints" => self.conditions(table),
            "view_table_usage" => self.tables_of_views(table),
            "enabled_roles" => {
                let names = self.users.roles();
                let rows = names.map(|(_, name)| table.row([("role_name", text(name))]));
                rows.collect()
            }
            "table_privileges" | "role_table_grants" => self.table_privileges(table),
            "column_privileges" | "role_column_grants" => self.column_privileges(table),
            "applicable_roles" => self.applicable_roles(table),
            "character_sets" => vec![table.information_row(
                "pg_catalog",
                [
                    ("character_set_name", text("UTF8")),
                    ("character_repertoire", text("UCS")),
                    ("form_of_use", text("UTF8")),
                    ("default_collate_schema", text("pg_catalog")),
                    ("default_collate_name", text("C")),
                ],
            )],
            _ => Vec::new(),
        }
    }

    fn definitions_of_views(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.views().map(|view| {
            table.information_row(
                view.name.schema(),
                [
                    ("table_name", text(view.name.plain())),
                    ("view_definition", text(&self.definition(view))),
                    ("check_option", text("NONE")),
                    ("is_updatable", yes(false)),
                    ("is_insertable_into", yes(false)),
                    ("is_trigger_updatable", yes(false)),
                    ("is_trigger_deletable", yes(false)),
                    ("is_trigger_insertable_into", yes(false)),
                ],
            )
        });
        rows.collect()
    }

    fn tables_and_views(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.tables_by_name().into_iter().map(|listed| {
            let is_view = matches!(listed, Listed::View(_));
            let kind = match is_view {
                true => "VIEW",
                false if is_temporary(listed.schema()) => "LOCAL TEMPORARY",
                false => "BASE TABLE",
            };
            table.information_row(
                listed.schema(),
                [
                    ("table_name", text(listed.name())),
                    ("table_type", text(kind)),
                    ("is_insertable_into", yes(!is_view)),
                    ("is_typed", yes(false)),
                ],
            )
        });
        rows.collect()
    }

    fn columns_view(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        for listed in self.tables_by_name() {
            let (name, columns, of) = match listed {
                Listed::Table(of) => (&of.name, &of.columns, Some(of)),
                Listed::View(view) => (&view.name, &view.new.columns, None),
                _ => continue,
            };
            let columns = columns.iter().enumerate();
            for (index, column) in columns.filter(|(_, column)| !column.is_dropped()) {
                let nullable = if column.never_null() { "NO" } else { "YES" };
                let mut row = table.information_row(
                    name.schema(),
                    [
                        ("table_name", text(name.plain())),
                        ("column_name", text(&column.name)),
                        ("ordinal_position", number(index + 1)),
                        ("is_nullable", text(nullable)),
                        (
                            "data_type",
                            text(match column.ty.element() {
                                Some(_) => "ARRAY",
                                None if column.ty.enumeration().is_some() => "USER-DEFINED",
                                None => type_of(column).title,
                            }),
                        ),
                        (
                            "udt_name",
                            text(&match column.ty.element() {
                                Some(_) => format!("_{}", type_of(column).name),
                                None => type_of(column).name.into(),
                            }),
                        ),
                        (
                            "udt_schema",
                            text(match column.ty.enumeration() {
                                Some(ty) => ty.definition().name.schema(),
                                None => "pg_catalog",
                            }),
                        ),
                        ("dtd_identifier", text(&(index + 1).to_string())),
                        ("is_self_referencing", text("NO")),
                        ("is_identity", text("NO")),
                        ("identity_cycle", text("NO")),
                        ("is_generated", text("NEVER")),
                        (
                            "is_updatable",
                            text(if of.is_some() { "YES" } else { "NO" }),
                        ),
                    ],
                );
                for (name, value) in sizes(column) {
                    table.set(&mut row, name, Value::Int(value));
                }
                let Some(of) = of else {
                    rows.push(row);
                    continue;
                };
                let sequence = of.sequence_of(index);
                if let (Some(kind), Some(sequence)) = (column.identity(), sequence) {
                    let (min, max) = sequence.options.bounds(sequence.ty);
                    let (start, increment) = (sequence.options.start, sequence.options.increment);
                    let kind = match kind {
                        Numbered::Always => "ALWAYS",
                        _ => "BY DEFAULT",
                    };
                    let numbers = [start, increment, max, min].map(|n| text(&n.to_string()));
                    let [start, increment, max, min] = numbers;
                    table.set(&mut row, "is_identity", text("YES"));
                    table.set(&mut row, "identity_generation", text(kind));
                    table.set(&mut row, "identity_start", start);
                    table.set(&mut row, "identity_increment", increment);
                    table.set(&mut row, "identity_maximum", max);
                    table.set(&mut row, "identity_minimum", min);
                    if sequence.options.cycles {
                        table.set(&mut row, "identity_cycle", text("YES"));
                    }
                } else if let Some(default) = &column.default {
                    let sql = text(&self.default_sql(of, index, default));
                    if column.generated().is_some() {
                        table.set(&mut row, "is_generated", text("ALWAYS"));
                        table.set(&mut row, "generation_expression", sql);
                    } else {
                        table.set(&mut row, "column_default", sql);
                    }
                }
                rows.push(row);
            }
        }
        rows
    }

    fn schemata(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.schemas_by_oid().into_iter().map(|(name, schema)| {
            let access = schema.access.as_ref();
            let owner = access.map_or(Role::FIRST, |access| access.owner);
            table.row([
                ("catalog_name", text(DATABASE_NAME)),
                ("schema_name", text(name)),
                ("schema_owner", text(&self.users.name_of(owner))),
            ])
        });
        rows.collect()
    }

    /// Without those of identity columns, which `columns` describes.
    fn sequences_of_users(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let is_hidden = |sequence: &Arc<Sequence>| {
            let mut tables = self.tables();
            tables.any(|(_, of)| {
                let mut columns = of.visible_columns();
                columns.any(|(index, column)| {
                    column.identity().is_some() && of.sequence_of(index) == Some(sequence)
                })
            })
        };
        let shown = self.sequences().filter(|sequence| !is_hidden(sequence));
        let rows = shown.map(|sequence| {
            let options = &sequence.options;
            let (min, max) = options.bounds(sequence.ty);
            let precision = match sequence.ty {
                Type::Int2 => 16,
                Type::Int4 => 32,
                _ => 64,
            };
            table.information_row(
                sequence.name.schema(),
                [
                    ("sequence_name", text(sequence.name.plain())),
                    ("data_type", text(sequence.ty.name())),
                    ("numeric_precision", Value::Int(precision)),
                    ("numeric_precision_radix", Value::Int(2)),
                    ("numeric_scale", Value::Int(0)),
                    ("start_value", text(&options.start.to_string())),
                    ("minimum_value", text(&min.to_string())),
                    ("maximum_value", text(&max.to_string())),
                    ("increment", text(&options.increment.to_string())),
                    ("cycle_option", yes(options.cycles)),
                ],
            )
        });
        rows.collect()
    }

    fn listed_constraints(&self) -> impl Iterator<Item = Listing<'_>> {
        self.constraints.values().filter_map(|constraint| {
            let (of, name) = match constraint {
                Constraint::Key(oid) => {
                    let index = self.index(*oid)?;
                    (&index.table, index.name.plain())
                }
                Constraint::Check(of, check) => (of, check.name.as_str()),
                Constraint::Reference(of, reference) => (of, reference.name.as_str()),
            };
            Some(Listing {
                of,
                name,
                constraint,
            })
        })
    }

    /// To the standard, `NOT NULL` is a check. This is what Postgres calls it, with the table and the column.
    fn not_nulls(&self) -> impl Iterator<Item = (String, &Table, &Column)> {
        self.tables().flat_map(|(oid, of)| {
            let columns = of
                .visible_columns()
                .filter(|(_, column)| column.never_null());
            let schema = self.schema_oid(of.name.schema());
            columns.map(move |(index, column)| {
                let name = format!("{schema}_{oid}_{}_not_null", index + 1);
                (name, &**of, column)
            })
        })
    }

    fn table_constraints(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let row = |name: &str, of: &Table, kind, deferral| {
            table.information_row(
                of.name.schema(),
                [
                    ("constraint_name", text(name)),
                    ("table_name", text(of.name.plain())),
                    ("constraint_type", text(kind)),
                    ("is_deferrable", yes(deferral != Deferral::Never)),
                    ("initially_deferred", yes(deferral == Deferral::Initially)),
                    ("enforced", yes(true)),
                ],
            )
        };
        let named = self.listed_constraints().map(|listing| {
            let (kind, deferral) = match listing.constraint {
                Constraint::Key(oid) if self.index(*oid).is_some_and(|i| i.is_primary) => {
                    ("PRIMARY KEY", Deferral::Never)
                }
                Constraint::Key(_) => ("UNIQUE", Deferral::Never),
                Constraint::Check(..) => ("CHECK", Deferral::Never),
                Constraint::Reference(_, reference) => ("FOREIGN KEY", reference.deferral),
            };
            let mut row = row(listing.name, listing.of, kind, deferral);
            if kind == "UNIQUE" {
                table.set(&mut row, "nulls_distinct", yes(true));
            }
            row
        });
        let not_nulls = self.not_nulls();
        let not_nulls = not_nulls.map(|(name, of, _)| row(&name, of, "CHECK", Deferral::Never));
        named.chain(not_nulls).collect()
    }

    fn key_columns(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        for Listing {
            of,
            name,
            constraint,
        } in self.listed_constraints()
        {
            // For a foreign key also the place of each column in the key that it refers to.
            let (columns, places) = match constraint {
                Constraint::Key(oid) => match self.index(*oid) {
                    Some(index) => (&index.columns, Vec::new()),
                    None => continue,
                },
                Constraint::Reference(_, reference) => {
                    let Some((_, other)) = self.table(&reference.table) else {
                        continue;
                    };
                    let index = self.index(index_referred(reference, other));
                    let key = index.map_or(&other.key, |index| &index.columns);
                    let referred = reference.referred_columns(other).iter();
                    let places = referred.map(|column| key.iter().position(|c| c == column));
                    (&reference.columns, places.collect())
                }
                Constraint::Check(..) => continue,
            };
            for (place, column) in columns.iter().enumerate() {
                let mut row = table.information_row(
                    of.name.schema(),
                    [
                        ("constraint_name", text(name)),
                        ("table_name", text(of.name.plain())),
                        ("column_name", text(&of.columns[*column].name)),
                        ("ordinal_position", number(place + 1)),
                    ],
                );
                if let Some(Some(other)) = places.get(place) {
                    table.set(&mut row, "position_in_unique_constraint", number(other + 1));
                }
                rows.push(row);
            }
        }
        rows
    }

    /// For a foreign key, these are the columns that it refers to.
    fn columns_of_constraints(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        for listing in self.listed_constraints() {
            let (of, mut columns) = match listing.constraint {
                Constraint::Key(oid) => match self.index(*oid) {
                    Some(index) => (listing.of, index.columns.clone()),
                    None => continue,
                },
                Constraint::Check(_, check) => (listing.of, check.reads.clone()),
                Constraint::Reference(_, reference) => match self.table(&reference.table) {
                    Some((_, other)) => (other, reference.referred_columns(other).to_vec()),
                    None => continue,
                },
            };
            columns.sort_unstable();
            columns.dedup();
            rows.extend(columns.into_iter().map(|column| {
                table.information_row(
                    of.name.schema(),
                    [
                        ("table_name", text(of.name.plain())),
                        ("column_name", text(&of.columns[column].name)),
                        ("constraint_schema", text(listing.of.name.schema())),
                        ("constraint_name", text(listing.name)),
                    ],
                )
            }));
        }
        rows
    }

    fn tables_of_constraints(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.listed_constraints().filter_map(|listing| {
            let of = match listing.constraint {
                Constraint::Key(_) => &listing.of.name,
                Constraint::Reference(_, reference) => &reference.table,
                Constraint::Check(..) => return None,
            };
            Some(table.information_row(
                of.schema(),
                [
                    ("table_name", text(of.plain())),
                    ("constraint_schema", text(listing.of.name.schema())),
                    ("constraint_name", text(listing.name)),
                ],
            ))
        });
        rows.collect()
    }

    fn foreign_keys(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let rows = self.listed_constraints().filter_map(|listing| {
            let Constraint::Reference(_, reference) = listing.constraint else {
                return None;
            };
            let (_, other) = self.table(&reference.table)?;
            let rule = |action: Action| text(action.sql().unwrap_or("NO ACTION"));
            let mut row = table.information_row(
                listing.of.name.schema(),
                [
                    ("constraint_name", text(listing.name)),
                    ("match_option", text("NONE")),
                    ("update_rule", rule(reference.on_update)),
                    ("delete_rule", rule(reference.on_delete)),
                ],
            );
            let index = index_referred(reference, other);
            // It can also refer to an index that isn't a constraint.
            if let (true, Some(index)) = (self.constraints.contains_key(&index), self.index(index))
            {
                let (schema, name) = (index.name.schema(), index.name.plain());
                table.set(&mut row, "unique_constraint_catalog", text(DATABASE_NAME));
                table.set(&mut row, "unique_constraint_schema", text(schema));
                table.set(&mut row, "unique_constraint_name", text(name));
            }
            Some(row)
        });
        rows.collect()
    }

    fn conditions(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let row = |of: &Table, name: &str, sql: &str| {
            let values = [("constraint_name", text(name)), ("check_clause", text(sql))];
            table.information_row(of.name.schema(), values)
        };
        let named = self.listed_constraints().filter_map(|listing| {
            let sql = self.constraint_sql(listing.constraint);
            Some(row(listing.of, listing.name, sql.strip_prefix("CHECK ")?))
        });
        let not_nulls = self.not_nulls().map(|(name, of, column)| {
            row(of, &name, &format!("{} IS NOT NULL", quoted(&column.name)))
        });
        named.chain(not_nulls).collect()
    }

    fn tables_of_views(&self, table: &SchemaTable) -> Vec<Vec<Value>> {
        let mut rows = Vec::new();
        for view in self.views() {
            let mut names: Vec<_> = view.new.reads.iter().map(|read| &read.table).collect();
            names.sort_unstable();
            names.dedup();
            rows.extend(names.into_iter().map(|name| {
                table.information_row(
                    view.name.schema(),
                    [
                        ("view_name", text(view.name.plain())),
                        ("table_schema", text(name.schema())),
                        ("table_name", text(name.plain())),
                    ],
                )
            }));
        }
        rows
    }
}

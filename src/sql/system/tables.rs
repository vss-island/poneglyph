//! The columns of the system tables of Postgres 16, as in its own `pg_attribute`.
//!
//! What it keeps as `name` or `pg_node_tree` is `text` here, and `real` is often `numeric`. Columns of types that
//! have no such counterpart are left out. Those with a `?` can be null.

use super::Definition;

pub(super) const DEFINITIONS: &[Definition] = &[
    Definition {
        name: "pg_aggregate",
        oid: 2600,
        is_view: false,
        columns: "aggfnoid oid, aggkind char, aggnumdirectargs int2, aggtransfn oid, aggfinalfn oid, \
                  aggcombinefn oid, aggserialfn oid, aggdeserialfn oid, aggmtransfn oid, aggminvtransfn \
                  oid, aggmfinalfn oid, aggfinalextra bool, aggmfinalextra bool, aggfinalmodify char, \
                  aggmfinalmodify char, aggsortop oid, aggtranstype oid, aggtransspace int4, aggmtranstype \
                  oid, aggmtransspace int4, agginitval? text, aggminitval? text",
    },
    Definition {
        name: "pg_am",
        oid: 2601,
        is_view: false,
        columns: "oid oid, amname text, amhandler oid, amtype char",
    },
    Definition {
        name: "pg_amop",
        oid: 2602,
        is_view: false,
        columns: "oid oid, amopfamily oid, amoplefttype oid, amoprighttype oid, amopstrategy int2, \
                  amoppurpose char, amopopr oid, amopmethod oid, amopsortfamily oid",
    },
    Definition {
        name: "pg_amproc",
        oid: 2603,
        is_view: false,
        columns: "oid oid, amprocfamily oid, amproclefttype oid, amprocrighttype oid, amprocnum int2, amproc \
                  oid",
    },
    Definition {
        name: "pg_attrdef",
        oid: 2604,
        is_view: false,
        columns: "oid oid, adrelid oid, adnum int2, adbin text",
    },
    Definition {
        name: "pg_attribute",
        oid: 1249,
        is_view: false,
        columns: "attrelid oid, attname text, atttypid oid, attlen int2, attnum int2, attcacheoff int4, \
                  atttypmod int4, attndims int2, attbyval bool, attalign char, attstorage char, \
                  attcompression char, attnotnull bool, atthasdef bool, atthasmissing bool, attidentity \
                  char, attgenerated char, attisdropped bool, attislocal bool, attinhcount int2, \
                  attstattarget int2, attcollation oid, attacl? text[], attoptions? text[], attfdwoptions? \
                  text[], attmissingval? text",
    },
    Definition {
        name: "pg_auth_members",
        oid: 1261,
        is_view: false,
        columns: "oid oid, roleid oid, member oid, grantor oid, admin_option bool, inherit_option bool, \
                  set_option bool",
    },
    Definition {
        name: "pg_cast",
        oid: 2605,
        is_view: false,
        columns: "oid oid, castsource oid, casttarget oid, castfunc oid, castcontext char, castmethod char",
    },
    Definition {
        name: "pg_class",
        oid: 1259,
        is_view: false,
        columns: "oid oid, relname text, relnamespace oid, reltype oid, reloftype oid, relowner oid, relam \
                  oid, relfilenode oid, reltablespace oid, relpages int4, reltuples numeric, relallvisible \
                  int4, reltoastrelid oid, relhasindex bool, relisshared bool, relpersistence char, \
                  relkind char, relnatts int2, relchecks int2, relhasrules bool, relhastriggers bool, \
                  relhassubclass bool, relrowsecurity bool, relforcerowsecurity bool, relispopulated bool, \
                  relreplident char, relispartition bool, relrewrite oid, relfrozenxid oid, \
                  relminmxid oid, relacl? text[], reloptions? \
                  text[], relpartbound? text",
    },
    Definition {
        name: "pg_collation",
        oid: 3456,
        is_view: false,
        columns: "oid oid, collname text, collnamespace oid, collowner oid, collprovider char, \
                  collisdeterministic bool, collencoding int4, collcollate? text, collctype? text, \
                  colliculocale? text, collicurules? text, collversion? text",
    },
    Definition {
        name: "pg_constraint",
        oid: 2606,
        is_view: false,
        columns: "oid oid, conname text, connamespace oid, contype char, condeferrable bool, condeferred \
                  bool, convalidated bool, conrelid oid, contypid oid, conindid oid, conparentid oid, \
                  confrelid oid, confupdtype char, confdeltype char, confmatchtype char, conislocal bool, \
                  coninhcount int2, connoinherit bool, conkey? int2[], confkey? int2[], conpfeqop? oid[], \
                  conppeqop? oid[], conffeqop? oid[], confdelsetcols? int2[], conexclop? oid[], conbin? \
                  text",
    },
    Definition {
        name: "pg_conversion",
        oid: 2607,
        is_view: false,
        columns: "oid oid, conname text, connamespace oid, conowner oid, conforencoding int4, \
                  contoencoding int4, conproc oid, condefault bool",
    },
    Definition {
        name: "pg_database",
        oid: 1262,
        is_view: false,
        columns: "oid oid, datname text, datdba oid, encoding int4, datlocprovider char, datistemplate \
                  bool, datallowconn bool, datconnlimit int4, dattablespace oid, datcollate text, datctype \
                  text, daticulocale? text, daticurules? text, datcollversion? text, \
                  datfrozenxid oid, datminmxid oid, datacl? text[]",
    },
    Definition {
        name: "pg_db_role_setting",
        oid: 2964,
        is_view: false,
        columns: "setdatabase oid, setrole oid, setconfig? text[]",
    },
    Definition {
        name: "pg_default_acl",
        oid: 826,
        is_view: false,
        columns: "oid oid, defaclrole oid, defaclnamespace oid, defaclobjtype char, defaclacl text[]",
    },
    Definition {
        name: "pg_depend",
        oid: 2608,
        is_view: false,
        columns: "classid oid, objid oid, objsubid int4, refclassid oid, refobjid oid, refobjsubid int4, \
                  deptype char",
    },
    Definition {
        name: "pg_description",
        oid: 2609,
        is_view: false,
        columns: "objoid oid, classoid oid, objsubid int4, description text",
    },
    Definition {
        name: "pg_enum",
        oid: 3501,
        is_view: false,
        columns: "oid oid, enumtypid oid, enumsortorder float4, enumlabel text",
    },
    Definition {
        name: "pg_event_trigger",
        oid: 3466,
        is_view: false,
        columns: "oid oid, evtname text, evtevent text, evtowner oid, evtfoid oid, evtenabled char, \
                  evttags? text[]",
    },
    Definition {
        name: "pg_extension",
        oid: 3079,
        is_view: false,
        columns: "oid oid, extname text, extowner oid, extnamespace oid, extrelocatable bool, extversion \
                  text, extconfig? oid[], extcondition? text[]",
    },
    Definition {
        name: "pg_foreign_data_wrapper",
        oid: 2328,
        is_view: false,
        columns: "oid oid, fdwname text, fdwowner oid, fdwhandler oid, fdwvalidator oid, fdwacl? text[], \
                  fdwoptions? text[]",
    },
    Definition {
        name: "pg_foreign_server",
        oid: 1417,
        is_view: false,
        columns: "oid oid, srvname text, srvowner oid, srvfdw oid, srvtype? text, srvversion? text, \
                  srvacl? text[], srvoptions? text[]",
    },
    Definition {
        name: "pg_foreign_table",
        oid: 3118,
        is_view: false,
        columns: "ftrelid oid, ftserver oid, ftoptions? text[]",
    },
    Definition {
        name: "pg_indexes",
        oid: 12043,
        is_view: true,
        columns: "schemaname? text, tablename? text, indexname? text, tablespace? text, indexdef? text",
    },
    Definition {
        name: "pg_index",
        oid: 2610,
        is_view: false,
        columns: "indexrelid oid, indrelid oid, indnatts int2, indnkeyatts int2, indisunique bool, \
                  indnullsnotdistinct bool, indisprimary bool, indisexclusion bool, indimmediate bool, \
                  indisclustered bool, indisvalid bool, indcheckxmin bool, indisready bool, indislive \
                  bool, indisreplident bool, indkey int2vector, indcollation oidvector, indclass \
                  oidvector, indoption int2vector, indexprs? text, indpred? text",
    },
    Definition {
        name: "pg_init_privs",
        oid: 3394,
        is_view: false,
        columns: "objoid oid, classoid oid, objsubid int4, privtype char, initprivs text[]",
    },
    Definition {
        name: "pg_inherits",
        oid: 2611,
        is_view: false,
        columns: "inhrelid oid, inhparent oid, inhseqno int4, inhdetachpending bool",
    },
    Definition {
        name: "pg_language",
        oid: 2612,
        is_view: false,
        columns: "oid oid, lanname text, lanowner oid, lanispl bool, lanpltrusted bool, lanplcallfoid oid, \
                  laninline oid, lanvalidator oid, lanacl? text[]",
    },
    Definition {
        name: "pg_largeobject_metadata",
        oid: 2995,
        is_view: false,
        columns: "oid oid, lomowner oid, lomacl? text[]",
    },
    Definition {
        name: "pg_locks",
        oid: 12073,
        is_view: true,
        columns: "locktype? text, database? oid, relation? oid, page? int4, tuple? int2, virtualxid? text, \
                  transactionid? oid, classid? oid, objid? oid, objsubid? int2, virtualtransaction? text, \
                  pid? int4, mode? text, granted? bool, fastpath? bool, waitstart? timestamptz",
    },
    Definition {
        name: "pg_matviews",
        oid: 12038,
        is_view: true,
        columns: "schemaname? text, matviewname? text, matviewowner? text, tablespace? text, hasindexes? \
                  bool, ispopulated? bool, definition? text",
    },
    Definition {
        name: "pg_namespace",
        oid: 2615,
        is_view: false,
        columns: "oid oid, nspname text, nspowner oid, nspacl? text[]",
    },
    Definition {
        name: "pg_opclass",
        oid: 2616,
        is_view: false,
        columns: "oid oid, opcmethod oid, opcname text, opcnamespace oid, opcowner oid, opcfamily oid, \
                  opcintype oid, opcdefault bool, opckeytype oid",
    },
    Definition {
        name: "pg_operator",
        oid: 2617,
        is_view: false,
        columns: "oid oid, oprname text, oprnamespace oid, oprowner oid, oprkind char, oprcanmerge bool, \
                  oprcanhash bool, oprleft oid, oprright oid, oprresult oid, oprcom oid, oprnegate oid, \
                  oprcode oid, oprrest oid, oprjoin oid",
    },
    Definition {
        name: "pg_opfamily",
        oid: 2753,
        is_view: false,
        columns: "oid oid, opfmethod oid, opfname text, opfnamespace oid, opfowner oid",
    },
    Definition {
        name: "pg_partitioned_table",
        oid: 3350,
        is_view: false,
        columns: "partrelid oid, partstrat char, partnatts int2, partdefid oid, partattrs int2vector, \
                  partclass oidvector, partcollation oidvector, partexprs? text",
    },
    Definition {
        name: "pg_policy",
        oid: 3256,
        is_view: false,
        columns: "oid oid, polname text, polrelid oid, polcmd char, polpermissive bool, polroles oid[], \
                  polqual? text, polwithcheck? text",
    },
    Definition {
        name: "pg_proc",
        oid: 1255,
        is_view: false,
        columns: "oid oid, proname text, pronamespace oid, proowner oid, prolang oid, procost numeric, \
                  prorows numeric, provariadic oid, prosupport oid, prokind char, prosecdef bool, \
                  proleakproof bool, proisstrict bool, proretset bool, provolatile char, proparallel char, \
                  pronargs int2, pronargdefaults int2, prorettype oid, proargtypes oidvector, \
                  proallargtypes? oid[], proargmodes? text[], proargnames? text[], proargdefaults? text, \
                  protrftypes? oid[], prosrc text, probin? text, prosqlbody? text, proconfig? text[], \
                  proacl? text[]",
    },
    Definition {
        name: "pg_publication_namespace",
        oid: 6237,
        is_view: false,
        columns: "oid oid, pnpubid oid, pnnspid oid",
    },
    Definition {
        name: "pg_publication_rel",
        oid: 6106,
        is_view: false,
        columns: "oid oid, prpubid oid, prrelid oid, prqual? text, prattrs? int2vector",
    },
    Definition {
        name: "pg_publication",
        oid: 6104,
        is_view: false,
        columns: "oid oid, pubname text, pubowner oid, puballtables bool, pubinsert bool, pubupdate bool, \
                  pubdelete bool, pubtruncate bool, pubviaroot bool",
    },
    Definition {
        name: "pg_range",
        oid: 3541,
        is_view: false,
        columns: "rngtypid oid, rngsubtype oid, rngmultitypid oid, rngcollation oid, rngsubopc oid, \
                  rngcanonical oid, rngsubdiff oid",
    },
    Definition {
        name: "pg_rewrite",
        oid: 2618,
        is_view: false,
        columns: "oid oid, rulename text, ev_class oid, ev_type char, ev_enabled char, is_instead bool, \
                  ev_qual text, ev_action text",
    },
    Definition {
        name: "pg_group",
        oid: 12009,
        is_view: true,
        columns: "groname? text, grosysid? oid, grolist? oid[]",
    },
    Definition {
        name: "pg_roles",
        oid: 12000,
        is_view: true,
        columns: "rolname? text, rolsuper? bool, rolinherit? bool, rolcreaterole? bool, rolcreatedb? bool, \
                  rolcanlogin? bool, rolreplication? bool, rolconnlimit? int4, rolpassword? text, \
                  rolvaliduntil? timestamptz, rolbypassrls? bool, rolconfig? text[], oid? oid",
    },
    Definition {
        name: "pg_seclabels",
        oid: 12111,
        is_view: true,
        columns: "objoid? oid, classoid? oid, objsubid? int4, objtype? text, objnamespace? oid, objname? \
                  text, provider? text, label? text",
    },
    Definition {
        name: "pg_seclabel",
        oid: 3596,
        is_view: false,
        columns: "objoid oid, classoid oid, objsubid int4, provider text, label text",
    },
    Definition {
        name: "pg_sequences",
        oid: 12048,
        is_view: true,
        columns: "schemaname? text, sequencename? text, sequenceowner? text, data_type? text, start_value? \
                  int8, min_value? int8, max_value? int8, increment_by? int8, cycle? bool, cache_size? \
                  int8, last_value? int8",
    },
    Definition {
        name: "pg_sequence",
        oid: 2224,
        is_view: false,
        columns: "seqrelid oid, seqtypid oid, seqstart int8, seqincrement int8, seqmax int8, seqmin int8, \
                  seqcache int8, seqcycle bool",
    },
    Definition {
        name: "pg_settings",
        oid: 12106,
        is_view: true,
        columns: "name? text, setting? text, unit? text, category? text, short_desc? text, extra_desc? text, \
                  context? text, vartype? text, source? text, min_val? text, max_val? text, enumvals? \
                  text[], boot_val? text, reset_val? text, sourcefile? text, sourceline? int4, \
                  pending_restart? bool",
    },
    Definition {
        name: "pg_shdepend",
        oid: 1214,
        is_view: false,
        columns: "dbid oid, classid oid, objid oid, objsubid int4, refclassid oid, refobjid oid, deptype \
                  char",
    },
    Definition {
        name: "pg_shdescription",
        oid: 2396,
        is_view: false,
        columns: "objoid oid, classoid oid, description text",
    },
    Definition {
        name: "pg_shseclabel",
        oid: 3592,
        is_view: false,
        columns: "objoid oid, classoid oid, provider text, label text",
    },
    Definition {
        name: "pg_stat_activity",
        oid: 12222,
        is_view: true,
        columns: "datid? oid, datname? text, pid? int4, leader_pid? int4, usesysid? oid, usename? text, \
                  application_name? text, client_addr? text, client_hostname? text, client_port? int4, \
                  backend_start? timestamptz, xact_start? timestamptz, query_start? timestamptz, \
                  state_change? timestamptz, wait_event_type? text, wait_event? text, state? text, \
                  backend_xid? oid, backend_xmin? oid, query_id? int8, query? text, backend_type? text",
    },
    Definition {
        name: "pg_statistic_ext",
        oid: 3381,
        is_view: false,
        columns: "oid oid, stxrelid oid, stxname text, stxnamespace oid, stxowner oid, stxstattarget int4, \
                  stxkeys int2vector, stxkind text[], stxexprs? text",
    },
    Definition {
        name: "pg_subscription",
        oid: 6100,
        is_view: false,
        columns: "oid oid, subdbid oid, subname text, subowner oid, subenabled bool, subbinary bool, \
                  substream char, subtwophasestate char, subdisableonerr bool, subpasswordrequired bool, \
                  subrunasowner bool, subconninfo text, subslotname? text, subsynccommit text, \
                  subpublications text[], suborigin? text",
    },
    Definition {
        name: "pg_tablespace",
        oid: 1213,
        is_view: false,
        columns: "oid oid, spcname text, spcowner oid, spcacl? text[], spcoptions? text[]",
    },
    Definition {
        name: "pg_tables",
        oid: 12033,
        is_view: true,
        columns: "schemaname? text, tablename? text, tableowner? text, tablespace? text, hasindexes? bool, \
                  hasrules? bool, hastriggers? bool, rowsecurity? bool",
    },
    Definition {
        name: "pg_transform",
        oid: 3576,
        is_view: false,
        columns: "oid oid, trftype oid, trflang oid, trffromsql oid, trftosql oid",
    },
    Definition {
        name: "pg_trigger",
        oid: 2620,
        is_view: false,
        columns: "oid oid, tgrelid oid, tgparentid oid, tgname text, tgfoid oid, tgtype int2, tgenabled \
                  char, tgisinternal bool, tgconstrrelid oid, tgconstrindid oid, tgconstraint oid, \
                  tgdeferrable bool, tginitdeferred bool, tgnargs int2, tgattr int2vector, tgqual? text, \
                  tgoldtable? text, tgnewtable? text",
    },
    Definition {
        name: "pg_ts_config",
        oid: 3602,
        is_view: false,
        columns: "oid oid, cfgname text, cfgnamespace oid, cfgowner oid, cfgparser oid",
    },
    Definition {
        name: "pg_ts_dict",
        oid: 3600,
        is_view: false,
        columns: "oid oid, dictname text, dictnamespace oid, dictowner oid, dicttemplate oid, \
                  dictinitoption? text",
    },
    Definition {
        name: "pg_ts_parser",
        oid: 3601,
        is_view: false,
        columns: "oid oid, prsname text, prsnamespace oid, prsstart oid, prstoken oid, prsend oid, \
                  prsheadline oid, prslextype oid",
    },
    Definition {
        name: "pg_ts_template",
        oid: 3764,
        is_view: false,
        columns: "oid oid, tmplname text, tmplnamespace oid, tmplinit oid, tmpllexize oid",
    },
    Definition {
        name: "pg_type",
        oid: 1247,
        is_view: false,
        columns: "oid oid, typname text, typnamespace oid, typowner oid, typlen int2, typbyval bool, \
                  typtype char, typcategory char, typispreferred bool, typisdefined bool, typdelim char, \
                  typrelid oid, typsubscript oid, typelem oid, typarray oid, typinput oid, typoutput oid, \
                  typreceive oid, typsend oid, typmodin oid, typmodout oid, typanalyze oid, typalign char, \
                  typstorage char, typnotnull bool, typbasetype oid, typtypmod int4, typndims int4, \
                  typcollation oid, typdefaultbin? text, typdefault? text, typacl? text[]",
    },
    Definition {
        name: "pg_user",
        oid: 12014,
        is_view: true,
        columns: "usename? text, usesysid? oid, usecreatedb? bool, usesuper? bool, userepl? bool, \
                  usebypassrls? bool, passwd? text, valuntil? timestamptz, useconfig? text[]",
    },
    Definition {
        name: "pg_user_mapping",
        oid: 1418,
        is_view: false,
        columns: "oid oid, umuser oid, umserver oid, umoptions? text[]",
    },
    Definition {
        name: "pg_views",
        oid: 12028,
        is_view: true,
        columns: "schemaname? text, viewname? text, viewowner? text, definition? text",
    },
];

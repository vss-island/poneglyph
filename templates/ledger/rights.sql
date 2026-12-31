-- The application can add movements and entries, but not change or delete them.
CREATE USER ledger_app;
GRANT SELECT ON account_types, accounts, movements, entries, open_events, trial_balance, ledger_errors TO ledger_app;
GRANT INSERT (id, kind, type, owner, currency), UPDATE (balance) ON accounts TO ledger_app;
GRANT INSERT ON movements, entries TO ledger_app;

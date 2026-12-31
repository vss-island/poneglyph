//! `pg_stat_activity` and `pg_locks`: what the clients of this server do.

use std::collections::{HashMap, HashSet};

use super::{DATABASE, SchemaTable, text};
use crate::sql::Database;
use crate::sql::actor::Actor;
use crate::sql::advisory::{Key, Seen};
use crate::sql::catalog::DATABASE_NAME;
use crate::sql::user::Users;
use crate::sql::value::Value;

impl SchemaTable {
    /// The rows of `pg_stat_activity`. Only a superuser and the members of a role see what its clients do.
    pub fn activity_rows(&self, db: &Database, actor: &Actor, users: &Users) -> Vec<Vec<Value>> {
        let waiting = db.advisory.all().into_iter().filter(|held| !held.has_it);
        let waiting: HashSet<_> = waiting.map(|held| held.owner).collect();
        let null_or = |value: Option<Value>| value.unwrap_or(Value::Null);
        let time = |at| null_or(Option::map(at, Value::from_time));
        let rows = db.clients.activities().into_iter().map(|client| {
            let user = client.user;
            let name = user.and_then(|role| users.known_name(role));
            let mut row = self.row([
                ("datid", Value::Int(DATABASE)),
                ("datname", text(DATABASE_NAME)),
                ("pid", Value::Int(client.number.into())),
                ("usesysid", null_or(user.map(|role| Value::Int(role.oid())))),
                ("usename", null_or(name.map(text))),
                ("application_name", text(&client.application)),
                ("backend_type", text("client backend")),
            ]);
            if !actor.is_superuser() && !user.is_some_and(|role| actor.roles.contains(&role)) {
                self.set(&mut row, "query", text("<insufficient privilege>"));
                return row;
            }
            let wait = match client.state {
                "active" if client.owner.is_some_and(|owner| waiting.contains(&owner)) => {
                    Some(("Lock", "advisory"))
                }
                "active" => None,
                _ => Some(("Client", "ClientRead")),
            };
            let address = client.address;
            for (name, value) in [
                ("client_addr", address.map(|a| text(&a.ip().to_string()))),
                ("client_port", address.map(|a| Value::Int(a.port().into()))),
                ("backend_start", Some(time(client.began_at))),
                ("xact_start", Some(time(client.transaction_at))),
                ("query_start", Some(time(client.query_at))),
                ("state_change", Some(time(client.changed_at))),
                ("wait_event_type", wait.map(|(kind, _)| text(kind))),
                ("wait_event", wait.map(|(_, event)| text(event))),
                ("state", Some(text(client.state))),
                ("query", Some(text(&client.query))),
            ] {
                self.set(&mut row, name, null_or(value));
            }
            row
        });
        rows.collect()
    }

    /// The rows of `pg_locks`. There are only advisory locks.
    pub fn lock_rows(&self, db: &Database) -> Vec<Vec<Value>> {
        let clients = db.clients.activities().into_iter();
        let numbers: HashMap<_, _> = clients.filter_map(|c| Some((c.owner?, c.number))).collect();
        let rows = db.advisory.all().into_iter().map(|held| {
            let Seen {
                owner,
                lock,
                has_it,
            } = held;
            // The halves of the number, without a sign.
            let half = |n: i64| Value::Int(i64::from(n as u32));
            let (first, second, kind) = match lock.key {
                Key::One(n) => (half(n >> 32), half(n), 1),
                Key::Two(a, b) => (half(a), half(b), 2),
                Key::Row(..) => unreachable!("nobody waits for these, and they aren't shown"),
            };
            let mode = if lock.is_shared {
                "ShareLock"
            } else {
                "ExclusiveLock"
            };
            let number = numbers.get(&owner);
            self.row([
                ("locktype", text("advisory")),
                ("database", Value::Int(DATABASE)),
                ("classid", first),
                ("objid", second),
                ("objsubid", Value::Int(kind)),
                (
                    "pid",
                    number.map_or(Value::Null, |n| Value::Int((*n).into())),
                ),
                ("mode", text(mode)),
                ("granted", Value::Bool(has_it)),
                ("fastpath", Value::Bool(false)),
            ])
        });
        rows.collect()
    }
}

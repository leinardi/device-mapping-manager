/*
 * Copyright 2026 Roberto Leinardi.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
//! The schema's key table against its fields.

use super::{FileSchema, KEYS, Shape, Target};

/// Every key's shape matches the kind of the field `FileSchema::field` decodes it into, and
/// every key reaches its own field: writing each key's name (or `true`, or a one-item list)
/// through its target fills the schema field named after it.
#[test]
fn every_key_reaches_its_own_field_with_its_shape() {
    let mut schema = FileSchema::default();
    for (index, (key, shape)) in KEYS.iter().enumerate() {
        match (shape, schema.field(index)) {
            (Shape::NonEmptyString | Shape::String, Target::String(out)) => {
                (*key).clone_into(out);
            }
            (Shape::Bool, Target::OptionalBool(out)) => *out = Some(true),
            (Shape::NonEmptyStringList, Target::List(out)) => *out = Some(vec![(*key).to_owned()]),
            (shape, _) => panic!("{key}: a {shape} key decodes into another kind of field"),
        }
    }
    let want = FileSchema {
        log_format: "log-format".to_owned(),
        log_level: "log-level".to_owned(),
        log_time: Some(true),
        docker_socket: "docker-socket".to_owned(),
        dry_run: Some(true),
        policy_mode: "policy-mode".to_owned(),
        device_allow: Some(vec!["device-allow".to_owned()]),
        device_deny: Some(vec!["device-deny".to_owned()]),
        metrics_addr: "metrics-addr".to_owned(),
        debug_addr: "debug-addr".to_owned(),
        watch_devices: Some(true),
    };
    assert_eq!(schema, want);
}

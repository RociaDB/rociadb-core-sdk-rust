//! Code written against rociadb-sdk 2.0.0 that must keep compiling, and keep
//! meaning the same thing, for as long as the crate stays at 2.x.
//!
//! The contract the crate speaks grows from release to release; the public
//! types a 2.0.0 caller can name must not grow with it. Each test here is a
//! piece of caller code that a later change would break: a struct literal or an
//! exhaustive pattern stops compiling when a type gains a field, and a stored
//! encoding stops round-tripping when its shape changes.

use prost::Message;
use rociadb_sdk::Neighbor;
use serde_json::json;

fn neighbor() -> Neighbor {
    Neighbor {
        node_id: "a".to_string(),
        edge_id: "e".to_string(),
    }
}

#[test]
fn neighbor_literal_and_exhaustive_pattern_still_compile() {
    let Neighbor { node_id, edge_id } = neighbor();
    assert_eq!(node_id, "a");
    assert_eq!(edge_id, "e");
}

#[test]
fn neighbor_serde_shape_is_unchanged() {
    assert_eq!(
        serde_json::to_value(neighbor()).unwrap(),
        json!({"node_id": "a", "edge_id": "e"})
    );
    let decoded: Neighbor =
        serde_json::from_value(json!({"node_id": "a", "edge_id": "e"})).unwrap();
    assert_eq!(decoded, neighbor());
}

#[test]
fn neighbor_prost_encoding_is_unchanged() {
    let bytes = neighbor().encode_to_vec();
    assert_eq!(bytes, [0x0a, 1, b'a', 0x12, 1, b'e']);
    assert_eq!(Neighbor::decode(bytes.as_slice()).unwrap(), neighbor());
}

#[test]
fn neighbor_keeps_its_default_debug_and_hash() {
    use std::collections::HashSet;

    let empty = Neighbor::default();
    assert!(empty.node_id.is_empty() && empty.edge_id.is_empty());
    assert!(format!("{:?}", neighbor()).contains("node_id"));
    let set: HashSet<Neighbor> = [neighbor(), neighbor()].into_iter().collect();
    assert_eq!(set.len(), 1);
}

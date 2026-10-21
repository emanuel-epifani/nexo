//! Codec conformance: every message type must round-trip the canonical wire
//! bytes generated from protocol.json into sdk/codec-fixtures.json.

use nexo::wire::wire_codec::fixture_roundtrip;
use serde_json::Value;

fn unhex(s: &str) -> Vec<u8> {
    assert!(s.len() % 2 == 0);
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("fixture hex byte"))
        .collect()
}

#[test]
fn wire_fixtures_roundtrip() {
    let raw = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/sdk/codec-fixtures.json"
    ))
    .unwrap();
    let fixtures: Vec<Value> = serde_json::from_str(&raw).unwrap();
    assert!(fixtures.len() > 50);
    for fixture in &fixtures {
        let name = fixture["type"].as_str().unwrap();
        let want = unhex(fixture["wire"].as_str().unwrap());
        let got = fixture_roundtrip(name, &want)
            .unwrap_or_else(|| panic!("decode failed: {}", fixture["name"]));
        assert_eq!(got, want, "wire mismatch for {}", fixture["name"]);
    }
}

use serde_json::{Value, json};

use super::coin_to_trades;

const BUYER: &str = "0x0000000000000000000000000000000000000001";
const SELLER: &str = "0x0000000000000000000000000000000000000002";

fn fill(side: &str, coin: &str, tid: u64, crossed: bool) -> Value {
    let user = if side == "A" { SELLER } else { BUYER };
    json!([user, {
        "coin": coin, "side": side, "tid": tid, "px": "30.5", "sz": "2.0", "time": 123,
        "startPosition": "0", "dir": "Open", "closedPnl": "0", "hash": "0xabc", "oid": 17,
        "crossed": crossed, "fee": "0", "feeToken": "USDC"
    }])
}

fn assert_valid_trades(middle: Vec<Value>) {
    let mut events = vec![fill("A", "BTC", 41, true), fill("B", "BTC", 41, false)];
    events.extend(middle);
    events.extend([fill("B", "BTC", 43, true), fill("A", "BTC", 43, false)]);
    let batch = serde_json::from_value(json!({
        "local_time": "2025-07-01T00:00:00", "block_time": "2025-07-01T00:00:00",
        "block_number": 12, "events": events
    }))
    .unwrap();

    let trade = |tid: u64, side: &str| {
        json!({
            "coin": "BTC", "side": side, "tid": tid, "px": "30.5", "sz": "2.0", "time": 123,
            "hash": "0xabc", "users": [BUYER, SELLER]
        })
    };
    assert_eq!(serde_json::to_value(coin_to_trades(&batch)).unwrap(), json!({"BTC": [trade(41, "A"), trade(43, "B")]}));
}

#[test]
fn valid_pairs_keep_their_order() {
    assert_valid_trades(vec![]);
}

#[test]
fn skips_two_asks() {
    assert_valid_trades(vec![fill("A", "BTC", 42, true), fill("A", "BTC", 42, false)]);
}

#[test]
fn skips_two_bids() {
    assert_valid_trades(vec![fill("B", "BTC", 42, true), fill("B", "BTC", 42, false)]);
}

#[test]
fn skips_mismatched_trade_ids() {
    assert_valid_trades(vec![fill("A", "BTC", 42, true), fill("B", "BTC", 99, false)]);
}

#[test]
fn skips_mismatched_coins() {
    assert_valid_trades(vec![fill("A", "ETH", 42, true), fill("B", "BTC", 42, false)]);
}

use hexvester::decode::EventRouter;
use alloy::json_abi::JsonAbi;

#[test]
fn test_decode_function_call() {
    let router = EventRouter::new();
    let addr = "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"; // USDC
    let abi_json = r#"[{"inputs":[{"internalType":"address","name":"to","type":"address"},{"internalType":"uint256","name":"value","type":"uint256"}],"name":"transfer","outputs":[{"internalType":"bool","name":"","type":"bool"}],"stateMutability":"nonpayable","type":"function"}]"#;
    
    router.register_abi(addr.to_string(), abi_json).unwrap();
    
    // transfer(0x123..., 1000)
    // selector: 0xa9059cbb
    let input = alloy::hex::decode("a9059cbb000000000000000000000000123456789012345678901234567890123456789000000000000000000000000000000000000000000000000000000000000003e8").unwrap();
    
    let decoded = router.route_call(addr, &input).unwrap();
    println!("DECODED: {:?}", decoded);
    
    assert_eq!(decoded.name, "transfer");
    assert_eq!(decoded.params[0].0, "to");
    assert!(decoded.params[0].1.contains("1234567890123456789012345678901234567890"));
    assert_eq!(decoded.params[1].0, "value");
    assert!(decoded.params[1].1.contains("1000"));
}

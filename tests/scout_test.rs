use hexvester::rpc::MultiNodeProvider;
use url::Url;
use std::time::Duration;
use std::sync::Arc;

#[tokio::test]
async fn test_rpc_scout_recovery() {
    let url = Url::parse("http://127.0.0.1:1").unwrap(); // Always fail
    let provider = Arc::new(MultiNodeProvider::new(vec![url.clone()]));
    
    // Penalize
    provider.report_failure(&url);
    provider.report_failure(&url);
    provider.report_failure(&url);
    
    assert!(provider.get_healthy_node().is_none());
    
    // We expect the scout to run (though it will fail again on port 1)
    // To test recovery, we need a way to mock success or just verify the probe was ATTEMPTED.
    // Actually, I'll add a way to check 'last_probe' in HealthState.
}

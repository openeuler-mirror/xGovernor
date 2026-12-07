use platform_contracts_agent::{
    decode_worker_response, RuntimeEvent, RuntimeUsage, WorkerResponse,
};

#[test]
fn reads_pi_worker_bare_usage_and_partial_usage_envelopes() {
    let bare = r#"{"kind":"event","event":{"kind":"completed","outcome":"complete","usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}"#;
    let WorkerResponse::Event {
        event: RuntimeEvent::Completed {
            usage, trace: None, ..
        },
    } = decode_worker_response(bare).unwrap()
    else {
        panic!("expected a completed worker frame");
    };
    assert_eq!(usage, RuntimeUsage::default());

    let partial = r#"{"kind":"event","event":{"kind":"failed","error":{"code":"pi_usage_incomplete","message":"Pi did not report complete turn usage","retryable":false,"details":{"usage_complete":false,"observed_usage":{"input_tokens":7,"output_tokens":0,"total_tokens":7}}},"usage":{"input_tokens":7,"output_tokens":0,"total_tokens":7}}}"#;
    let WorkerResponse::Event {
        event:
            RuntimeEvent::Failed {
                error,
                usage,
                trace: None,
            },
    } = decode_worker_response(partial).unwrap()
    else {
        panic!("expected a failed worker frame");
    };
    assert_eq!(error.details["usage_complete"], false);
    assert_eq!(
        error.details["observed_usage"]["input_tokens"],
        usage.input_tokens
    );
}

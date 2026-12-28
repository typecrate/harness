//! Chrome CDP schema drift compatibility for chromiumoxide 0.9.1.
//!
//! Chrome 146+ renamed `Network.ClientSecurityState.privateNetworkRequestPolicy`
//! to `localNetworkAccessRequestPolicy`. The generated chromiumoxide CDP types
//! still require the old field, so Chrome 159's
//! `Network.requestWillBeSentExtraInfo` events otherwise fail to deserialize with
//! "missing field `privateNetworkRequestPolicy`" and are dropped by the Handler.

use chromiumoxide::cdp::{CdpEvent, events::CdpEventMessage};
use chromiumoxide::types::Message;

#[test]
fn chrome_159_request_will_be_sent_extra_info_deserializes() {
    let raw = r#"{"method":"Network.requestWillBeSentExtraInfo","params":{"requestId":"1.2","associatedCookies":[],"headers":{},"connectTiming":{"requestTime":668120.347047},"clientSecurityState":{"initiatorIsSecureContext":true,"initiatorIPAddressSpace":"Local","localNetworkAccessRequestPolicy":"Allow"}},"sessionId":"S1"}"#;

    let message = serde_json::from_str::<Message<CdpEventMessage>>(raw)
        .expect("the Chrome 159 extra-info event must deserialize");
    let Message::Event(event) = message else {
        panic!("expected a CDP event, got a command response");
    };
    let CdpEvent::NetworkRequestWillBeSentExtraInfo(event) = event.params else {
        panic!("expected Network.requestWillBeSentExtraInfo params");
    };
    let state = event
        .client_security_state
        .expect("clientSecurityState must survive deserialization");
    assert!(state.initiator_is_secure_context);
    assert_eq!(
        state.private_network_request_policy,
        chromiumoxide::cdp::browser_protocol::network::PrivateNetworkRequestPolicy::Allow
    );
}

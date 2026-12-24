//! chromiumoxide's untagged message enum must also work when the services
//! graph enables serde_json/arbitrary_precision through typecrate-comfy.

use chromiumoxide::cdp::{CdpEvent, events::CdpEventMessage};
use chromiumoxide::types::Message;

#[test]
fn lifecycle_event_deserializes_with_arbitrary_precision() {
    // This is the exact Page.lifecycleEvent frame emitted by Chromium 159 during
    // browser.start. Its fractional timestamp used to make Message::Event fail
    // with "data did not match any variant of untagged enum Message".
    let raw = r#"{"method":"Page.lifecycleEvent","params":{"frameId":"CF4713129B98B8E736D20A0F58C99337","loaderId":"85D38F85C8865E648746F112C0A35DFA","name":"commit","timestamp":668120.347047},"sessionId":"2AFA649251076F308E4EB5BF82C9204E"}"#;

    // Keep this assertion feature-dependent: it proves the test build actually
    // has arbitrary_precision enabled rather than passing for the wrong reason.
    let number = serde_json::from_str::<serde_json::Value>("668120.347047").expect("number");
    assert_eq!(
        number.as_number().map(|number| number.as_str()),
        Some("668120.347047")
    );

    let message = serde_json::from_str::<Message<CdpEventMessage>>(raw)
        .expect("the CDP lifecycle event must deserialize");
    let Message::Event(event) = message else {
        panic!("expected a CDP event, got a command response");
    };
    let CdpEvent::PageLifecycleEvent(event) = event.params else {
        panic!("expected Page.lifecycleEvent params");
    };
    assert_eq!(event.name, "commit");
    assert_eq!(*event.timestamp.inner(), 668120.347047);
}

#[test]
fn command_response_still_deserializes_with_arbitrary_precision() {
    let raw = r#"{"id":1,"result":{"frameId":"CF4713129B98B8E736D20A0F58C99337"}}"#;
    let message = serde_json::from_str::<Message<CdpEventMessage>>(raw)
        .expect("the CDP command response must deserialize");
    assert!(matches!(message, Message::Response(_)));
}

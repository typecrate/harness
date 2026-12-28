use std::borrow::Cow;
use std::fmt;
use std::fmt::Debug;
use std::ops::Deref;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

pub type MethodId = Cow<'static, str>;

/// A Request sent by the client, identified by the `id`
#[derive(Serialize, Debug, PartialEq, Eq)]
pub struct MethodCall {
    /// Identifier for this method call
    ///
    /// [`MethodCall`] id's must be unique for every session
    pub id: CallId,
    /// The method identifier
    pub method: MethodId,
    /// The CDP session id of any
    #[serde(rename = "sessionId", skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// The payload of the request
    pub params: serde_json::Value,
}

/// Identifier for a request send to the chromium server
///
/// All requests (`MethodCall`) must contain a unique identifier.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CallId(usize);

impl fmt::Display for CallId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CallId({})", self.0)
    }
}

impl CallId {
    /// Create a new id
    pub fn new(id: usize) -> Self {
        CallId(id)
    }
}

/// Trait that all the request types have to implement.
pub trait Command: serde::ser::Serialize + Method {
    /// The type of the response this request triggers on the chromium server
    type Response: serde::de::DeserializeOwned + fmt::Debug;

    /// deserialize the response from json
    fn response_from_value(response: serde_json::Value) -> serde_json::Result<Self::Response> {
        serde_json::from_value(response)
    }
}

/// A generic, successful,  response of a request where the `result` has been
/// serialized into the `Command::Response` type.
pub struct CommandResponse<T>
where
    T: fmt::Debug,
{
    pub id: CallId,
    pub result: T,
    pub method: MethodId,
}

/// Represents the successfully deserialization of an incoming response.
///
/// A response can either contain the result (`Command::Response`) are an error
/// `Error`.
pub type CommandResult<T> = Result<CommandResponse<T>, Error>;

impl<T: fmt::Debug> Deref for CommandResponse<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.result
    }
}

/// A received `Event` from the websocket where the `params` is deserialized as
/// json
#[derive(Deserialize, Debug, PartialEq, Eq, Clone)]
pub struct CdpJsonEventMessage {
    /// Name of the method
    pub method: MethodId,
    /// The session this event is meant for.
    pub session_id: Option<String>,
    /// Json payload of the event
    pub params: serde_json::Value,
}

impl Method for CdpJsonEventMessage {
    fn identifier(&self) -> MethodId {
        self.method.clone()
    }
}

impl EventMessage for CdpJsonEventMessage {
    fn session_id(&self) -> Option<&str> {
        self.params.get("sessionId").and_then(|x| x.as_str())
    }
}

/// A trait that mark
pub trait EventMessage: Method + DeserializeOwned + Debug {
    /// The identifier of the session this event was meant for.
    fn session_id(&self) -> Option<&str>;
}

/// `Method`s are message types that contain the field `method =
/// Self::identifier()` in their json body.
pub trait Method {
    /// The whole string identifier for this method like: `DOM.removeNode`
    fn identifier(&self) -> MethodId;

    /// The name of the domain this method belongs to: `DOM`
    fn domain_name(&self) -> MethodId {
        self.split().0
    }

    /// The standalone identifier of the method inside the domain: `removeNode`
    fn method_name(&self) -> MethodId {
        self.split().1
    }

    /// Tuple of (`domain_name`, `method_name`) : (`DOM`, `removeNode`)
    fn split(&self) -> (MethodId, MethodId) {
        match self.identifier() {
            Cow::Borrowed(id) => {
                let mut iter = id.split('.');
                (iter.next().unwrap().into(), iter.next().unwrap().into())
            }
            Cow::Owned(id) => {
                let mut iter = id.split('.');
                (
                    Cow::Owned(iter.next().unwrap().into()),
                    Cow::Owned(iter.next().unwrap().into()),
                )
            }
        }
    }
}

/// A trait that identifies a method on type level
pub trait MethodType {
    /// The identifier for this event's `method` field
    fn method_id() -> MethodId
    where
        Self: Sized;
}

/// A Wrapper for json serialized requests
#[derive(Deserialize, Debug, PartialEq, Eq, Clone)]
pub struct Request {
    /// The identifier for the type of this request.
    pub method: MethodId,
    /// The session this request targets
    #[serde(rename = "sessionId", skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// The serialized `Command` payload
    pub params: serde_json::Value,
}

impl Request {
    pub fn new(method: MethodId, params: serde_json::Value) -> Self {
        Self {
            method,
            params,
            session_id: None,
        }
    }

    pub fn with_session(
        method: MethodId,
        params: serde_json::Value,
        session_id: impl Into<String>,
    ) -> Self {
        Self {
            method,
            params,
            session_id: Some(session_id.into()),
        }
    }
}

/// A response to a [`MethodCall`] from the chromium instance
#[derive(Deserialize, Debug, PartialEq, Eq, Clone)]
pub struct Response {
    /// Numeric identifier for the exact request
    pub id: CallId,
    /// The response payload
    pub result: Option<serde_json::Value>,
    /// The Reason why the [`MethodCall`] failed.
    pub error: Option<Error>,
}

/// An incoming message read from the web socket can either be a response to a
/// previously submitted `Request`, identified by an identifier `id`, or an
/// `Event` emitted by the server.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum Message<T = CdpJsonEventMessage> {
    /// A response for a request
    Response(Response),
    /// An emitted event from the server
    Event(T),
}

// Chrome 146 renamed `Network.ClientSecurityState.privateNetworkRequestPolicy`
// to `localNetworkAccessRequestPolicy`, but chromiumoxide 0.9.1's generated CDP
// types still require the old field. Chrome 159's
// `Network.requestWillBeSentExtraInfo` event (the only event carrying
// ClientSecurityState) therefore fails to deserialize with "missing field
// `privateNetworkRequestPolicy`" and the handler drops it as an invalid
// message. Mirror the renamed value back onto the old key before retrying the
// typed decode; the two enums share the same values. The original decode is
// tried first so non-CDP `T` implementations still see the unmodified wire JSON.
fn cdp_event_compat(value: &serde_json::Value) -> Option<serde_json::Value> {
    if value.get("method").and_then(serde_json::Value::as_str)
        != Some("Network.requestWillBeSentExtraInfo")
    {
        return None;
    }
    let state = value
        .get("params")?
        .get("clientSecurityState")?
        .as_object()?;
    if state.contains_key("privateNetworkRequestPolicy") {
        return None;
    }
    let policy = state
        .get("localNetworkAccessRequestPolicy")
        .cloned()
        .unwrap_or_else(|| serde_json::Value::String("Allow".to_owned()));
    let mut compat = value.clone();
    compat
        .get_mut("params")?
        .get_mut("clientSecurityState")?
        .as_object_mut()?
        .insert("privateNetworkRequestPolicy".to_owned(), policy);
    Some(compat)
}

// Serde's derived untagged enums buffer numbers as maps when serde_json's
// `arbitrary_precision` feature is enabled. That makes the generated CDP event
// types (which contain f64 fields) fail to deserialize. Buffer the outer message
// as a Value first; Value's number deserializer preserves arbitrary precision and
// can then feed the ordinary Response/Event types without that limitation.
impl<'de, T> Deserialize<'de> for Message<T>
where
    T: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;

        if value.get("id").is_some() {
            Response::deserialize(value)
                .map(Message::Response)
                .map_err(serde::de::Error::custom)
        } else {
            let result = match cdp_event_compat(&value) {
                Some(compat) => T::deserialize(value).or_else(|_| T::deserialize(compat)),
                None => T::deserialize(value),
            };
            result.map(Message::Event).map_err(serde::de::Error::custom)
        }
    }
}

/// A response can either contain the `Command::Response` type in the `result`
/// field of the payload or an `Error` in the `error` field if the request
/// resulted in an error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResponseError {
    pub id: CallId,
    /// Error code
    pub code: usize,
    /// Error Message
    pub message: String,
}

/// Represents the error type emitted by the chromium server for failed
/// requests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Error {
    /// Error code
    pub code: i64,
    /// Error Message
    pub message: String,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Error {}: {}", self.code, self.message)
    }
}

impl std::error::Error for Error {}

/// Represents a binary type as defined in the CDP protocol.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Binary(String);

impl AsRef<str> for Binary {
    fn as_ref(&self) -> &str {
        self.0.as_str()
    }
}

impl AsRef<[u8]> for Binary {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl From<Binary> for String {
    fn from(b: Binary) -> String {
        b.0
    }
}

impl From<String> for Binary {
    fn from(expr: String) -> Self {
        Self(expr)
    }
}

/// Options that control how a click action is performed.
#[derive(Clone, Debug)]
pub struct ClickOptions {
    /// Number of times the click action should be executed.
    ///
    /// A value of `1` represents a single click.
    pub click_count: i64,
}

impl Default for ClickOptions {
    /// Creates a [`ClickOptions`] instance with default values.
    ///
    /// Default values:
    /// - `click_count`: `1`
    fn default() -> Self {
        Self { click_count: 1 }
    }
}

impl ClickOptions {
    /// Creates a new [`ClickOptions`] using default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a builder for constructing [`ClickOptions`].
    pub fn builder() -> ClickOptionsBuilder {
        ClickOptionsBuilder::default()
    }
}

/// Builder for [`ClickOptions`].
#[derive(Clone, Debug)]
pub struct ClickOptionsBuilder {
    click_count: i64,
}

impl Default for ClickOptionsBuilder {
    /// Creates a [`ClickOptionsBuilder`] with default values.
    ///
    /// Default values:
    /// - `click_count`: `1`
    fn default() -> Self {
        Self { click_count: 1 }
    }
}

impl ClickOptionsBuilder {
    /// Creates a new [`ClickOptionsBuilder`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets how many times the click action should be executed.
    pub fn click_count(mut self, count: impl Into<i64>) -> Self {
        self.click_count = count.into();
        self
    }

    /// Builds the [`ClickOptions`] instance.
    pub fn build(self) -> ClickOptions {
        ClickOptions {
            click_count: self.click_count,
        }
    }
}

use percent_encoding::percent_decode_str;
use rand::RngExt;
use rumqttc::{MqttOptions, Proxy, ProxyAuth, ProxyType, QoS, TlsConfiguration, Transport};
use snafu::ResultExt;
use url::Url;
use vector_lib::codecs::JsonSerializerConfig;

use crate::{
    codecs::EncodingConfig,
    common::mqtt::{
        ConfigurationError, ConfigurationSnafu, MqttCommonConfig, MqttConnector, MqttError,
        TlsSnafu,
    },
    config::{AcknowledgementsConfig, Input, ProxyConfig, SinkConfig, SinkContext, ValidatedSink},
    sinks::{Healthcheck, VectorSink, mqtt::sink::MqttSink, prelude::*},
    template::{ConfinementConfig, Template},
    tls::{MaybeTlsSettings, TlsSettings},
};

/// Configuration for the `mqtt` sink
#[configurable_component(sink("mqtt"))]
#[derive(Clone, Debug)]
pub struct MqttSinkConfig {
    #[serde(flatten)]
    pub common: MqttCommonConfig,

    /// If set to true, the MQTT session is cleaned on login.
    #[serde(default = "default_clean_session")]
    pub clean_session: bool,

    /// MQTT publish topic (templates allowed)
    pub topic: Template,

    /// Whether the messages should be retained by the server
    #[serde(default = "default_retain")]
    pub retain: bool,

    pub encoding: EncodingConfig,

    #[serde(
        default,
        deserialize_with = "crate::serde::bool_or_struct",
        skip_serializing_if = "crate::serde::is_default"
    )]
    pub acknowledgements: AcknowledgementsConfig,

    #[serde(default = "default_qos")]
    pub quality_of_service: MqttQoS,

    #[serde(flatten)]
    pub confinement: ConfinementConfig,
}

/// Supported Quality of Service types for MQTT.
#[configurable_component]
#[derive(Clone, Copy, Debug, Default)]
#[serde(rename_all = "lowercase")]
#[allow(clippy::enum_variant_names)]
pub enum MqttQoS {
    /// `AtLeastOnce`.
    #[default]
    AtLeastOnce,

    /// `AtMostOnce`.
    AtMostOnce,

    /// `ExactlyOnce`.
    ExactlyOnce,
}

impl From<MqttQoS> for QoS {
    fn from(value: MqttQoS) -> Self {
        match value {
            MqttQoS::AtLeastOnce => QoS::AtLeastOnce,
            MqttQoS::AtMostOnce => QoS::AtMostOnce,
            MqttQoS::ExactlyOnce => QoS::ExactlyOnce,
        }
    }
}

const fn default_clean_session() -> bool {
    false
}

const fn default_qos() -> MqttQoS {
    MqttQoS::AtLeastOnce
}

const fn default_retain() -> bool {
    false
}

impl Default for MqttSinkConfig {
    fn default() -> Self {
        Self {
            common: MqttCommonConfig::default(),
            clean_session: default_clean_session(),

            topic: Template::try_from("vector").expect("Cannot parse as a template"),
            retain: default_retain(),
            encoding: JsonSerializerConfig::default().into(),
            acknowledgements: AcknowledgementsConfig::default(),
            quality_of_service: MqttQoS::default(),
            confinement: ConfinementConfig::default(),
        }
    }
}

impl_generate_config_from_default!(MqttSinkConfig);

#[async_trait::async_trait]
#[typetag::serde(name = "mqtt")]
impl SinkConfig for MqttSinkConfig {
    fn confinement_config(&self) -> Option<&crate::template::ConfinementConfig> {
        Some(&self.confinement)
    }

    fn input(&self) -> Input {
        Input::log()
    }

    fn acknowledgements(&self) -> &AcknowledgementsConfig {
        &self.acknowledgements
    }
}

#[derive(Clone, Debug)]
pub struct ValidatedMqttSink {
    topic: ConfinedTemplate,
}

#[async_trait::async_trait]
impl ValidatedSink for MqttSinkConfig {
    type Validated = ValidatedMqttSink;

    fn validate(&self) -> crate::Result<ValidatedMqttSink> {
        // Reject an empty client ID, matching `build_connector` which rejects it
        // before the runtime connector is created.
        if self.common.client_id.as_deref() == Some("") {
            return Err(Box::new(MqttError::Configuration {
                source: ConfigurationError::EmptyClientId,
            }));
        }
        // Username and password must be either both provided or both missing.
        match (&self.common.user, &self.common.password) {
            (Some(_), Some(_)) | (None, None) => {}
            _ => {
                return Err(Box::new(MqttError::Configuration {
                    source: ConfigurationError::InvalidCredentials,
                }));
            }
        }
        self.encoding.validate()?;
        let topic = self
            .topic
            .clone()
            .confine(&self.confinement, Self::NAME, "topic")?;
        Ok(ValidatedMqttSink { topic })
    }

    async fn build(
        &self,
        validated: &ValidatedMqttSink,
        cx: SinkContext,
    ) -> crate::Result<(VectorSink, Healthcheck)> {
        let ValidatedMqttSink { topic } = validated.clone();
        let connector = self.build_connector(cx.proxy())?;
        let sink = MqttSink::new(self, topic, connector.clone())?;
        Ok((
            VectorSink::from_event_streamsink(sink),
            Box::pin(async move { connector.healthcheck() }),
        ))
    }
}

impl MqttSinkConfig {
    fn build_connector(&self, proxy: &ProxyConfig) -> Result<MqttConnector, MqttError> {
        let client_id = self.common.client_id.clone().unwrap_or_else(|| {
            let hash = rand::rng()
                .sample_iter(&rand_distr::Alphanumeric)
                .take(6)
                .map(char::from)
                .collect::<String>();
            format!("vectorSink{hash}")
        });

        if client_id.is_empty() {
            return Err(ConfigurationError::EmptyClientId).context(ConfigurationSnafu);
        }
        let tls =
            MaybeTlsSettings::from_config(self.common.tls.as_ref(), false).context(TlsSnafu)?;
        let mut options =
            MqttOptions::new(&client_id, (self.common.host.as_str(), self.common.port));
        options.set_keep_alive(self.common.keep_alive);
        options.set_max_packet_size(self.common.max_packet_size, self.common.max_packet_size);
        options.set_clean_session(self.clean_session);
        match (&self.common.user, &self.common.password) {
            (Some(user), Some(password)) => {
                options.set_credentials(user, password.clone());
            }
            (None, None) => {}
            _ => {
                return Err(MqttError::Configuration {
                    source: ConfigurationError::InvalidCredentials,
                });
            }
        }
        if let Some(tls) = tls.tls() {
            let ca = tls.authorities_pem().flatten().collect();
            let client_auth = tls.identity_pem();
            // Honor the user-configured `tls.alpn_protocols` (e.g. `x-amzn-mqtt-ca`, required to
            // reach AWS IoT Core over port 443), falling back to `mqtt` when it is not set.
            let alpn = self
                .common
                .tls
                .as_ref()
                .and_then(|tls| tls.options.alpn_protocols.as_ref())
                .filter(|protocols| !protocols.is_empty())
                .map_or_else(
                    || vec![b"mqtt".to_vec()],
                    |protocols| protocols.iter().map(|p| p.clone().into_bytes()).collect(),
                );
            options.set_transport(Transport::Tls(TlsConfiguration::Simple {
                ca,
                client_auth,
                alpn: Some(alpn),
            }));
        }
        if let Some(proxy) = build_proxy(proxy, &self.common.host, self.common.port, tls.tls())
            .context(ConfigurationSnafu)?
        {
            options.set_proxy(proxy);
        }
        Ok(MqttConnector::new(options))
    }
}

/// Selects the proxy for the broker connection from Vector's standard `proxy` settings: the
/// `https` proxy when the broker connection uses TLS, the `http` proxy otherwise. The broker is
/// reached through an HTTP `CONNECT` tunnel, so broker TLS stays end-to-end. Proxy behavior
/// matches the `http` sink's (`lib/vector-http/src/connector.rs`).
fn build_proxy(
    proxy: &ProxyConfig,
    host: &str,
    port: u16,
    tls: Option<&TlsSettings>,
) -> Result<Option<Proxy>, ConfigurationError> {
    if !proxy.enabled
        || proxy.no_proxy.matches(host)
        || proxy.no_proxy.matches(&format!("{host}:{port}"))
    {
        return Ok(None);
    }
    let Some(endpoint) = (if tls.is_some() {
        &proxy.https
    } else {
        &proxy.http
    }) else {
        return Ok(None);
    };
    // Messages never include `endpoint`, it may carry proxy credentials.
    let invalid = |reason: &str| ConfigurationError::InvalidProxy {
        reason: reason.to_owned(),
    };
    let url = Url::parse(endpoint).map_err(|_| invalid("proxy endpoint is not a valid URL"))?;
    let ty = match url.scheme() {
        "http" => ProxyType::Http,
        "https" => ProxyType::Https(
            proxy_tls(tls)
                .map_err(|()| invalid("could not load platform root certificates for the proxy"))?,
        ),
        _ => {
            return Err(invalid(
                "only `http://` and `https://` proxy endpoints are supported",
            ));
        }
    };
    let addr = url
        .host_str()
        .ok_or_else(|| invalid("proxy endpoint has no host"))?
        .to_owned();
    let decode = |part: &str| {
        percent_decode_str(part)
            .decode_utf8()
            .map(std::borrow::Cow::into_owned)
            .map_err(|_| invalid("proxy credentials are not valid UTF-8"))
    };
    // Like the `http` sink, credentials are only sent when the URL has a password.
    let auth = match url.password() {
        None => ProxyAuth::None,
        Some(password) => ProxyAuth::Basic {
            username: decode(url.username())?,
            password: decode(password)?,
        },
    };
    Ok(Some(Proxy {
        ty,
        auth,
        addr,
        port: url
            .port_or_known_default()
            .ok_or_else(|| invalid("proxy endpoint has no port"))?,
    }))
}

/// TLS to an `https://` proxy uses the sink's `tls` settings, like the `http` sink: a configured
/// `ca_file` replaces the platform roots, and the client certificate is presented to the proxy.
fn proxy_tls(tls: Option<&TlsSettings>) -> Result<TlsConfiguration, ()> {
    let ca: Vec<u8> = tls
        .map(|tls| tls.authorities_pem().flatten().collect())
        .unwrap_or_default();
    if ca.is_empty() {
        // shortcut: without a `ca_file` no client certificate is sent to the proxy, since rumqttc's
        // platform-root config has no client auth; build a rustls `ClientConfig` if a user needs it.
        return TlsConfiguration::try_default_rustls().map_err(|_| ());
    }
    Ok(TlsConfiguration::Simple {
        ca,
        client_auth: tls.and_then(TlsSettings::identity_pem),
        alpn: None,
    })
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::config::ValidatedSink;
    use crate::template::{ConfinementConfig, Template};

    fn proxy_config(http: Option<&str>, https: Option<&str>) -> ProxyConfig {
        ProxyConfig {
            http: http.map(Into::into),
            https: https.map(Into::into),
            ..Default::default()
        }
    }

    fn tls_on() -> TlsSettings {
        TlsSettings::from_options(None).unwrap()
    }

    #[test]
    fn proxy_picked_by_broker_tls() {
        let config = proxy_config(Some("http://plain:3128"), Some("http://secure:3129"));
        let plain = build_proxy(&config, "broker", 1883, None).unwrap().unwrap();
        assert_eq!((plain.addr.as_str(), plain.port), ("plain", 3128));
        let secure = build_proxy(&config, "broker", 8883, Some(&tls_on()))
            .unwrap()
            .unwrap();
        assert_eq!((secure.addr.as_str(), secure.port), ("secure", 3129));
        assert!(matches!(secure.auth, ProxyAuth::None));
    }

    #[test]
    fn proxy_basic_auth_is_decoded() {
        let config = proxy_config(Some("http://us%40er:p%3Ass@proxy"), None);
        let proxy = build_proxy(&config, "broker", 1883, None).unwrap().unwrap();
        assert_eq!(proxy.port, 80);
        assert!(matches!(
            proxy.auth,
            ProxyAuth::Basic { ref username, ref password } if username == "us@er" && password == "p:ss"
        ));
    }

    #[test]
    fn proxy_skipped_when_disabled_unset_or_bypassed() {
        let mut config = proxy_config(Some("http://proxy:3128"), None);
        assert!(
            build_proxy(&config, "broker", 1883, Some(&tls_on()))
                .unwrap()
                .is_none()
        );
        config.no_proxy = "broker".into();
        assert!(
            build_proxy(&config, "broker", 1883, None)
                .unwrap()
                .is_none()
        );
        config = proxy_config(Some("http://proxy:3128"), None);
        config.enabled = false;
        assert!(
            build_proxy(&config, "broker", 1883, None)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn proxy_https_endpoint_uses_tls() {
        let config = proxy_config(None, Some("https://proxy"));
        let proxy = build_proxy(&config, "broker", 8883, Some(&tls_on()))
            .unwrap()
            .unwrap();
        assert_eq!(proxy.port, 443);
        assert!(matches!(proxy.ty, ProxyType::Https(_)));
    }

    #[test]
    fn proxy_auth_requires_password() {
        let config = proxy_config(Some("http://user@proxy:3128"), None);
        let proxy = build_proxy(&config, "broker", 1883, None).unwrap().unwrap();
        assert!(matches!(proxy.auth, ProxyAuth::None));
    }

    #[test]
    fn proxy_https_endpoint_trusts_sink_ca_file() {
        let tls = TlsSettings::from_options(Some(&crate::tls::TlsConfig {
            ca_file: Some(crate::tls::TEST_PEM_CA_PATH.into()),
            ..Default::default()
        }))
        .unwrap();
        let config = proxy_config(None, Some("https://proxy:3129"));
        let proxy = build_proxy(&config, "broker", 8883, Some(&tls))
            .unwrap()
            .unwrap();
        assert!(matches!(
            proxy.ty,
            ProxyType::Https(TlsConfiguration::Simple { ref ca, .. }) if !ca.is_empty()
        ));
    }

    #[test]
    fn proxy_rejects_unknown_scheme_without_leaking_credentials() {
        let config = proxy_config(None, Some("socks5://user:secret@proxy:1080"));
        let err = build_proxy(&config, "broker", 8883, Some(&tls_on())).unwrap_err();
        assert!(!err.to_string().contains("secret"));
    }

    #[test]
    fn generate_config() {
        crate::test_util::test_generate_config::<MqttSinkConfig>();
    }

    #[test]
    fn validate_rejects_empty_client_id() {
        let config = MqttSinkConfig {
            common: MqttCommonConfig {
                client_id: Some(String::new()),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(
            config.validate().is_err(),
            "an empty client_id should fail validation"
        );
    }

    #[test]
    fn validate_rejects_partial_credentials() {
        let config = MqttSinkConfig {
            common: MqttCommonConfig {
                user: Some("user".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(
            config.validate().is_err(),
            "credentials with only a username should fail validation"
        );
    }

    #[test]
    fn validate_returns_confined_topic() {
        let config = MqttSinkConfig {
            topic: Template::try_from("test-topic").unwrap(),
            ..Default::default()
        };
        let validated = config.validate().expect("validation should succeed");
        assert_eq!(validated.topic.to_string(), "test-topic");
    }

    #[test]
    fn confinement_rejects_unconfined_topic() {
        let template = Template::try_from("{{ topic }}").unwrap();
        let config = ConfinementConfig::default();
        let result = template.confine(&config, "mqtt", "topic");
        assert!(result.is_err());
    }

    #[test]
    fn confinement_opt_out_allows_unconfined_topic() {
        let template = Template::try_from("{{ topic }}").unwrap();
        let config = ConfinementConfig {
            dangerously_allow_unconfined_template_resolution: true,
        };
        let result = template.confine(&config, "mqtt", "topic");
        assert!(result.is_ok());
    }

    #[test]
    fn confinement_allows_prefixed_topic() {
        let template = Template::try_from("events-{{ env }}").unwrap();
        let config = ConfinementConfig::default();
        let result = template.confine(&config, "mqtt", "topic");
        assert!(result.is_ok());
    }
}

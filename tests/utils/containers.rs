use anyhow::Context;
use std::fmt::Debug;
use std::sync::Arc;
use testcontainers_modules::kafka::apache::Kafka;
use testcontainers_modules::testcontainers::core::ContainerPort;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use tokio::sync::OnceCell;

type KafkaImage = testcontainers_modules::testcontainers::core::ContainerRequest<Kafka>;

pub struct KafkaContext {
    // None when RDKAFKA_TEST_BOOTSTRAP names a broker: whoever set it owns that broker.
    _kafka_node: Option<ContainerAsync<Kafka>>,
    pub bootstrap_servers: String,
    pub version: String,
}

impl Debug for KafkaContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaContext").finish()
    }
}

impl KafkaContext {
    pub async fn shared() -> anyhow::Result<Arc<Self>> {
        static INSTANCE: OnceCell<Arc<KafkaContext>> = OnceCell::const_new();

        INSTANCE
            .get_or_try_init(init)
            .await
            .context("Failed to initialize Kafka shared instance")
            .map(Arc::clone)
    }
}

async fn init() -> anyhow::Result<Arc<KafkaContext>> {
    let kafka_tag = resolve_kafka_image_tag();
    // ci.sh starts the broker itself, published on 127.0.0.1 only, and names it here.
    if let Ok(bootstrap_servers) = std::env::var("RDKAFKA_TEST_BOOTSTRAP") {
        return Ok(Arc::new(KafkaContext {
            _kafka_node: None,
            bootstrap_servers,
            version: kafka_tag,
        }));
    }
    let kafka_container: KafkaImage = Kafka::default()
        // Use the standard JVM image (apache/kafka) instead of the crate's
        // default apache/kafka-native (GraalVM) image. The JVM image matches
        // production deployments and avoids KAFKA-20314, a startup segfault in
        // getpwuid() on musl affecting kafka-native releases before 4.4.0.
        .with_jvm_image()
        .with_tag(&kafka_tag)
        // The single-broker testcontainers image needs replication and ISR
        // overrides; otherwise transactions hang because __transaction_state
        // can't reach its default replication factor of 3.
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");

    let kafka_node = kafka_container
        .start()
        .await
        .context("Failed to start Kafka")?;
    // The broker advertises PLAINTEXT://127.0.0.1:<port>, so the tests bootstrap
    // there too. "localhost" can resolve to ::1 first: where the container port
    // is published on IPv4 only, that first connect is refused, and librdkafka
    // reports it to the consumer as BrokerTransportFailure.
    let kafka_host = "127.0.0.1";
    let kafka_port = kafka_node
        .get_host_port_ipv4(ContainerPort::Tcp(9092))
        .await?;

    Ok::<Arc<KafkaContext>, anyhow::Error>(Arc::new(KafkaContext {
        _kafka_node: Some(kafka_node),
        bootstrap_servers: format!("{}:{}", kafka_host, kafka_port),
        version: kafka_tag,
    }))
}

// Map the CI matrix's short KAFKA_VERSION (e.g. "4.4") onto a specific
// apache/kafka tag so each matrix row actually exercises a different
// broker. Without this, the crate's hard-coded default tag would make every
// row run the same image. Full tag strings (e.g. "3.9.2") are passed through.
fn resolve_kafka_image_tag() -> String {
    let raw = std::env::var("KAFKA_VERSION").unwrap_or_else(|_| "4.4".into());
    match raw.as_str() {
        "3.9" => "3.9.2".into(),
        "4.0" => "4.0.2".into(),
        "4.1" => "4.1.2".into(),
        "4.2" => "4.2.2".into(),
        "4.3" => "4.3.2".into(),
        "4.4" => "4.4.0".into(),
        _ => raw,
    }
}

#[tokio::test]
pub async fn test_kafka_context_works() {
    let kafka_context_result = KafkaContext::shared().await;
    let Ok(kafka_context) = kafka_context_result else {
        panic!(
            "Failed to get Kafka context: {}",
            kafka_context_result.unwrap_err()
        );
    };

    assert_ne!(
        kafka_context.bootstrap_servers.len(),
        0,
        "Bootstrap servers empty"
    );
    assert!(
        kafka_context.bootstrap_servers.starts_with("127.0.0.1:"),
        "bootstrap servers must name 127.0.0.1, the address the broker advertises, got {}",
        kafka_context.bootstrap_servers
    );
    if let Ok(bootstrap) = std::env::var("RDKAFKA_TEST_BOOTSTRAP") {
        assert_eq!(
            kafka_context.bootstrap_servers, bootstrap,
            "with RDKAFKA_TEST_BOOTSTRAP set, the tests must use that broker"
        );
    }
}

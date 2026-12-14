use std::sync::Arc;

use obsidian_common::JournalEntry;
use obsidian_external::mem::MemJournals;
use obsidian_external::ConsulNodeDiscovery;
use obsidian_external::S3Storage;
use obsidian_lsm::LsmOptions;
use obsidian_pb as pb;
use rs_consul::Consul;
use tokio::net::TcpListener;
use tonic::transport::server::TcpIncoming;
use tonic::transport::Channel;
use tonic::transport::Uri;
use tonic_middleware::MiddlewareLayer;
use tower::util::BoxCloneSyncService;
use tower::ServiceBuilder;
use uuid::Uuid;

use crate::discovery::Discovery;
use crate::election::Proposal;
use crate::gateway::Gateway;
use crate::grpc::GatewayServer;
use crate::grpc::GrpcNodes;
use crate::grpc::JournalsClient;
use crate::grpc::JournalsServer;
use crate::grpc::NodeServer;
use crate::meta::MetaSynced;
use crate::node::Node;
use crate::runtime::Nodes;
use crate::runtime::Shards;
use crate::storage::CachedStorage;
use crate::telemetry::init_telemetry;
use crate::telemetry::MetricsMiddleware;
use crate::NodeId;

#[derive(clap::Parser, Debug)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Subcommand, Debug)]
enum Command {
    /// Run an Obsidian node.
    Node(NodeArgs),
    /// Run an in-memory journals server for use in tests.
    TestJournals(TestJournalsArgs),
}

pub async fn cmd_main() -> anyhow::Result<()> {
    pretty_env_logger::init_timed();

    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .unwrap();

    let cli: Cli = clap::Parser::parse();

    match cli.command {
        Command::Node(args) => cmd_node(args).await?,
        Command::TestJournals(args) => cmd_test_journals(args).await?,
    }

    Ok(())
}

#[derive(clap::Args, Debug)]
struct NodeArgs {
    #[arg(long)]
    journals_addr: String,

    #[arg(long)]
    s3_addr: String,

    #[arg(long)]
    s3_bucket: String,

    #[arg(long)]
    s3_disable_credentials: bool,

    #[arg(long)]
    consul_addr: String,

    #[arg(long)]
    consul_service: String,

    #[arg(long)]
    node_id: NodeId,
}

async fn cmd_node(args: NodeArgs) -> anyhow::Result<()> {
    init_telemetry(
        opentelemetry_sdk::Resource::builder()
            .with_service_name("obsidian")
            // There must be something that makes this process unique.
            .with_attribute(opentelemetry::KeyValue::new(
                "service.instance.id",
                args.node_id.to_string(),
            ))
            .build(),
    )?;

    let listener = TcpListener::bind(format!("0.0.0.0:{}", args.node_id.port)).await?;

    log::info!("starting {:?}", args.node_id);

    let node_discovery = ConsulNodeDiscovery::join(
        args.node_id.clone(),
        Consul::new({
            let mut config = rs_consul::Config::default();
            config.address = args.consul_addr;
            config
        }),
        args.consul_service,
    );
    let nodes = Arc::new(GrpcNodes::new(Arc::new(node_discovery)));

    let discovery = Arc::new(Discovery::new(Arc::clone(&nodes) as Arc<dyn Nodes>));

    let s3_client = if args.s3_disable_credentials {
        aws_sdk_s3::Client::from_conf(
            aws_sdk_s3::config::Builder::from(
                &aws_config::from_env()
                    .endpoint_url(args.s3_addr)
                    .credentials_provider(aws_credential_types::Credentials::new(
                        "dummy-access-key",
                        "dummy-secret-key",
                        None,
                        None,
                        "static",
                    ))
                    .load()
                    .await,
            )
            .force_path_style(true)
            .build(),
        )
    } else {
        aws_sdk_s3::Client::new(
            &aws_config::from_env()
                .endpoint_url(args.s3_addr)
                .load()
                .await,
        )
    };

    let storage = CachedStorage::new(
        S3Storage::new(s3_client, args.s3_bucket),
        4096, // page_size
        512,  // stripe_size_pages
        16,   // n_stripes
    );

    let meta_synced = Arc::new(MetaSynced::new(discovery.meta()));

    let journals = JournalsClient::new(pb::external::journals_client::JournalsClient::new(
        BoxCloneSyncService::new(
            ServiceBuilder::new()
                .layer(tonic_tracing_opentelemetry::middleware::client::OtelGrpcLayer::default())
                .service(
                    Channel::builder(args.journals_addr.parse::<Uri>()?)
                        .connect()
                        .await?,
                ),
        ),
    ));

    let node = Node::new(
        args.node_id,
        LsmOptions::default(),
        nodes,
        Arc::new(storage),
        discovery.meta(),
        Arc::clone(&discovery) as Arc<dyn Shards>,
        Arc::clone(&meta_synced),
        Arc::new(journals),
    );

    let gateway = Gateway::new(
        discovery.meta(),
        Arc::new(MetaSynced::new(discovery.meta())),
        discovery,
    );

    log::info!("starting to serve grpc");
    tonic::transport::Server::builder()
        .layer(
            tonic_tracing_opentelemetry::middleware::server::OtelGrpcLayer::default()
                .filter(tonic_tracing_opentelemetry::middleware::filters::reject_healthcheck),
        )
        .layer(MiddlewareLayer::new(MetricsMiddleware::new()))
        .add_service(pb::internal::node_server::NodeServer::new(NodeServer::new(
            Arc::new(node),
        )))
        .add_service(pb::obsidian_server::ObsidianServer::new(
            GatewayServer::new(Arc::new(gateway)),
        ))
        .serve_with_incoming(TcpIncoming::from(listener).with_nodelay(Some(true)))
        .await?;
    Ok(())
}

#[derive(clap::Args, Debug)]
struct TestJournalsArgs {
    #[arg(long, default_value_t = 0)]
    port: u16,
}

async fn cmd_test_journals(args: TestJournalsArgs) -> anyhow::Result<()> {
    init_telemetry(
        opentelemetry_sdk::Resource::builder()
            .with_service_name("obsidian_test_journals")
            // There must be something that makes this process unique.
            .with_attribute(opentelemetry::KeyValue::new(
                "service.instance.id",
                Uuid::new_v4().to_string(),
            ))
            .build(),
    )?;

    let listener = TcpListener::bind(format!("0.0.0.0:{}", args.port)).await?;
    log::info!(
        "running test journals on port {}",
        listener.local_addr()?.port(),
    );
    tonic::transport::Server::builder()
        .layer(
            tonic_tracing_opentelemetry::middleware::server::OtelGrpcLayer::default()
                .filter(tonic_tracing_opentelemetry::middleware::filters::reject_healthcheck),
        )
        .layer(MiddlewareLayer::new(MetricsMiddleware::new()))
        .add_service(pb::external::journals_server::JournalsServer::new(
            JournalsServer::new(Arc::new(MemJournals::<Proposal<JournalEntry>>::new())),
        ))
        .serve_with_incoming(TcpIncoming::from(listener).with_nodelay(Some(true)))
        .await?;
    Ok(())
}

mod bootstrap;
mod cli;
mod config;
mod event_register;
mod http;
mod infrastructure;
mod listener;
mod observation;

pub use bootstrap::{
    audit_history, export_replay, list_history, replay, replay_csv, replay_csv_with_coverage,
    replay_history, run, run_rotating, sync_history,
};
pub use config::{RecorderConfig, Venue, health_path};
pub use event_register::record as record_with_listener;
pub use infrastructure::archive::{reader::RawSegmentEvidence, writer::RawFrame};
pub use infrastructure::journal::evidence::{
    ObservationEvidence, ObservationReceipt, VerifiedEvidence,
};
pub use infrastructure::{archive::reader::read_segment, bybit::socket::record};
pub use listener::observation::receive_frame::handler::Listener as IngestListener;
pub use observation::command::ingest::{command::IngestResult, handler::Handler as IngestHandler};
pub use observation::command::replay::command::{ReplayEntry, ReplayInput, ReplayReport};
pub use observation::command::replay_csv::command::Report as CsvReport;
pub use observation::entity::book::book::{Book, BookError, BookState};
pub use observation::entity::instrument::instrument::{
    FeedInput, InstrumentKey, Quality, SourceChannel,
};
pub use observation::entity::market_event::market_event::*;
pub use observation::entity::ticker::ticker::{TickerState, TimedValue};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Ошибка хранилища истории: {0}")]
    Storage(#[from] StorageError),
    #[error("Ошибка архива сделок: {0}")]
    Archive(String),
    #[error("Ошибка архива")]
    Io(#[from] std::io::Error),
    #[error("Ошибка JSON")]
    Json(#[from] serde_json::Error),
    #[error("Ошибка конфигурации: {0}")]
    Config(String),
    #[error("Недостаточно места для нового сегмента")]
    Capacity,
    #[error("Нарушена целостность сегмента")]
    Integrity,
    #[error("Ошибка задачи")]
    Task(#[from] tokio::task::JoinError),
    #[error("Не удалось получить состояние файловой системы")]
    Disk(#[from] nix::errno::Errno),
    #[error("Ошибка обхода каталога")]
    Directory(#[from] walkdir::Error),
}

pub use infrastructure::archive::{
    local::Local,
    sync::{HistorySync, SyncReport},
};
pub use observation::port::history_storage::{HistoryStorage, Metadata, StorageError};

pub use bootstrap::{fetch_recent_trades, reconcile_trades};
pub use observation::command::reconcile_trades::command::Command as ReconcileInput;
pub use observation::entity::recent_trade::recent_trade::{
    RecentTrade, ReconcileReport, ReconcileStatus,
};

pub use bootstrap::detect_flow;
pub use observation::command::detect_flow::command::{Command as FlowRun, Report as FlowReport};
pub use observation::entity::profile::profile::{BaselineSample, Profile as FlowProfile};
pub use observation::entity::signal::signal::{Detector as FlowDetector, Signal as FlowSignal};
pub use observation::entity::window::window::{
    Input as FlowInput, Observation as FlowObservation, Window,
};
pub use observation::service::baseline::{profile as baseline_profile, threshold};

pub use bootstrap::compare_flow;
pub use observation::command::compare_flow::command::{
    Command as CompareFlowRun, Report as CompareFlowReport,
};

pub use observation::entity::book_history::book_history::BookHistory;
pub use observation::entity::context_history::context_history::{
    Context, ContextHistory, ContextMissing, ContextValue,
};
pub use observation::entity::impact::impact::{
    BookTimeSource, BookTiming, Impact, ImpactAssessment, ImpactMissing,
};
pub use observation::service::context::context_at;
pub use observation::service::impact::{impact_assessment, measure};

pub use observation::entity::{
    research::research::{DecisionSource, ResearchFacts, ResearchObservation, ResearchProfile},
    window::window::WindowFacts,
};

pub use bootstrap::{compare_markets, rank_addresses, reconcile_position};
pub use observation::command::{
    compare_markets::command::Command as CompareMarketsRun,
    rank_addresses::command::Command as RankRun,
    reconcile_position::command::Command as PositionRun,
};
pub use observation::entity::{
    address_rank::address_rank::{AddressVolume, InstrumentVolume, RankReport, SelectedAddress},
    cross_market::cross_market::{
        Comparison, MarketComparisonKind, MarketEvidence, MarketEvidenceQuality, MarketImpulse,
        MarketQuality, MarketSnapshot,
    },
    position::position::{
        EvidenceSource, PositionChange, PositionChangeKind, PositionFill, PositionQuality,
        PositionReport, PositionSnapshot,
    },
};
pub use observation::service::position::classify;

pub use bootstrap::{
    JournalReplayReport, JournalTransition, replay_research, replay_research_with_archives,
};
pub use event_register::journal_input;
pub use infrastructure::journal::writer::JournalWriter;

pub mod delivery {
    pub use crate::infrastructure::messaging::publisher::{
        JetStreamPublisher, OPERATIONAL_STREAM, SHADOW_STREAM,
    };
    pub use crate::infrastructure::persistence::observation::signal_repository::PostgresRepository;
    pub use crate::observation::command::{
        publish_pending::{command::Command as PublishCommand, handler::Handler as PublishHandler},
        save_with_outbox::{command::Command as SaveCommand, handler::Handler as SaveHandler},
    };
    pub use crate::observation::entity::delivery_signal::{
        delivery_signal::*,
        repository::{PreparedEvent, Repository},
    };
    pub use crate::observation::error::{DeliveryError, RepositoryError};
    pub use crate::observation::port::publisher::Publisher;
    pub use crate::observation::service::research_delivery::convert_research;
}

pub mod subscriptions {
    pub use crate::bootstrap::{run_bybit_application, run_bybit_application_with_repository};
    pub use crate::event_register::subscription_runtime::ApplicationNotice;
    pub use crate::infrastructure::persistence::observation::subscription_repository::{
        MemoryRepository, PostgresApplicationRepository, PostgresSubscriptionRepository,
    };
    pub use crate::infrastructure::stream::dynamic::run_bybit_transport;
    pub use crate::observation::port::subscription_transport::TransportNotice;
    pub use crate::observation::{
        command::set_subscription::{command::Command, handler::Handler as SetHandler},
        entity::subscription::{
            application::{Application, Confirmation, Operation, Request, SupportedProfiles},
            dto::{PutRequest, SubscriptionDto},
            profile_catalog::ProfileCatalog,
            repository::{ConfirmRepository, Repository, SnapshotRepository, StatusRepository},
            subscription::{Declaration, EventType, Principal, Spec},
            watermark::{Instrument as RuntimeInstrument, State as RuntimeState, StatusInput},
        },
        error::SubscriptionError as Error,
        query::{
            get_subscription::{fetcher::Fetcher as GetFetcher, query::Query as GetQuery},
            subscription_demand::fetcher::Fetcher as DemandFetcher,
            subscription_snapshot::fetcher::Fetcher as SnapshotFetcher,
        },
    };
}

pub mod http_api {
    pub use crate::bootstrap::{serve_api, subscription_router as router};
    pub use crate::http::auth::{CredentialError, CredentialRegistry};
}

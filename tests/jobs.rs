//! Jobs, queues and schedules on a real Redis or Valkey.

use std::collections::HashMap;
use std::ops::Range;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use futures::FutureExt;
use laravel::Application;
use laravel::config::Env;
use laravel::time::{Timestamp, ToSpan};
use laravel_bullmq::bullmq;
use laravel_bullmq::bullmq::job_scheduler::RepeatOptions;
use laravel_bullmq::bullmq::types::{BackoffStrategy, JobProgress, KeepJobs, RemoveOnFinish};
use laravel_bullmq::bullmq::{QueueEvent, QueueEvents};
use laravel_bullmq::chrono_tz::Tz;
use laravel_bullmq::croner::Cron;
use laravel_bullmq::croner::errors::CronError;
use laravel_bullmq::{
    Attempt, Bullmq, Error, Job, JobOptions, JobState, Operation, PendingDispatch, QueueLimit,
    Queues, Repeat, ServiceProvider, bulk,
};
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use redis::AsyncCommands;
use redis::acl::Rule;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::{sleep, timeout};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::pki_types::PrivateKeyDer;
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::{RootCertStore, ServerConfig};
use url::Url;

type Entry = (String, u32, Instant);

static LOGS: LazyLock<Mutex<HashMap<String, UnboundedSender<Entry>>>> =
    LazyLock::new(Mutex::default);

fn listen(test: &str) -> UnboundedReceiver<Entry> {
    let (sender, receiver) = unbounded_channel();
    LOGS.lock().unwrap().insert(test.to_owned(), sender);
    receiver
}

fn log(test: &str, what: impl Into<String>, number: u32) {
    let _ = LOGS.lock().unwrap()[test].send((what.into(), number, Instant::now()));
}

async fn next(entries: &mut UnboundedReceiver<Entry>) -> Entry {
    timeout(Duration::from_secs(12), entries.recv())
        .await
        .expect("a job ran")
        .unwrap()
}

async fn expect(entries: &mut UnboundedReceiver<Entry>, what: &str) {
    assert_eq!(next(entries).await.0, what);
}

fn redis() -> String {
    std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned())
}

fn application(
    test: &str,
    configure: impl Fn(&mut Queues) + Clone + Send + Sync + 'static,
) -> Application {
    application_with(&[("REDIS_URL", &redis())], test, configure)
}

fn application_on(
    url: &str,
    test: &str,
    configure: impl Fn(&mut Queues) + Clone + Send + Sync + 'static,
) -> Application {
    application_with(&[("REDIS_URL", url)], test, configure)
}

fn application_with(
    settings: &[(&str, &str)],
    test: &str,
    configure: impl Fn(&mut Queues) + Clone + Send + Sync + 'static,
) -> Application {
    let prefix = format!("{test}-{}", std::process::id());
    let prefix = ("QUEUE_PREFIX", prefix.as_str());
    Application::configure()
        .replace_env(Env::from_iter(settings.iter().copied().chain([prefix])))
        .with_providers(move |providers| {
            providers.add(ServiceProvider::new(move |queues, _| configure(queues)));
        })
        .create()
}

async fn start(app: &Application) {
    app.scope(async || {
        laravel::resolve::<Bullmq>()
            .await
            .unwrap()
            .start()
            .await
            .unwrap();
    })
    .await;
}
async fn stop(app: &Application) {
    app.scope(async || laravel::resolve::<Bullmq>().await.unwrap().stop().await)
        .await;
}

/// Renders one card.
#[derive(Serialize, Deserialize)]
struct Render {
    test: String,
    card: u32,
    version: u32,
}

impl Job for Render {
    const NAME: &'static str = "render";
    fn options() -> JobOptions {
        JobOptions::new()
            .queue("cards")
            .debounce_for(500.milliseconds())
    }
    fn deduplication_id(&self) -> String {
        self.card.to_string()
    }
    async fn handle(self, _: &Attempt) -> laravel::Result<()> {
        log(&self.test, format!("start {}", self.version), 0);
        sleep(Duration::from_millis(600)).await;
        log(&self.test, format!("end {}", self.version), 0);
        Ok(())
    }
}

fn render(test: &str, card: u32, version: u32) -> Render {
    Render {
        test: test.into(),
        card,
        version,
    }
}

#[tokio::test]
async fn debounce_runs_the_latest_and_throttle_the_first_and_both_run_once_more() {
    let test = "duplicates";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        queues.job::<Render>();
        queues.queue("cards").concurrency(5);
    });
    start(&app).await;
    app.scope(async || {
        let began = Instant::now();
        render(test, 1, 1).dispatch().await.unwrap();
        render(test, 1, 2).dispatch().await.unwrap();
        let first = next(&mut entries).await;
        assert_eq!(first.0, "start 2");
        assert!(first.2 - began >= Duration::from_millis(480));
        render(test, 1, 3).dispatch().await.unwrap();
        render(test, 1, 4).dispatch().await.unwrap();
        for what in ["end 2", "start 4", "end 4"] {
            expect(&mut entries, what).await;
        }

        render(test, 1, 5)
            .dispatch()
            .throttle_for(500.milliseconds())
            .await
            .unwrap();
        render(test, 1, 6)
            .dispatch()
            .throttle_for(500.milliseconds())
            .await
            .unwrap();
        expect(&mut entries, "start 5").await;
        render(test, 1, 7)
            .dispatch()
            .throttle_for(500.milliseconds())
            .await
            .unwrap();
        render(test, 1, 8)
            .dispatch()
            .throttle_for(500.milliseconds())
            .await
            .unwrap();
        for what in ["end 5", "start 8", "end 8"] {
            expect(&mut entries, what).await;
        }

        render(test, 1, 9)
            .dispatch()
            .delay(5.seconds())
            .await
            .unwrap();
        let began = Instant::now();
        render(test, 1, 10)
            .dispatch()
            .delay(0.seconds())
            .await
            .unwrap();
        let first = next(&mut entries).await;
        assert_eq!(first.0, "start 10");
        assert!(first.2 - began < Duration::from_millis(400));
        expect(&mut entries, "end 10").await;

        render(test, 1, 11).dispatch().unique().await.unwrap();
        expect(&mut entries, "start 11").await;
        render(test, 1, 12).dispatch().unique().await.unwrap();
        render(test, 2, 13).dispatch().unique().await.unwrap();
        for what in ["start 13", "end 11", "end 13"] {
            expect(&mut entries, what).await;
        }
        sleep(Duration::from_millis(1200)).await;
        assert!(entries.try_recv().is_err());
    })
    .await;
    stop(&app).await;
}

#[tokio::test]
async fn a_release_keeps_the_latest_trailing_duplicate() {
    trailing("release-duplicate", false).await;
}

#[tokio::test]
async fn a_retry_keeps_the_latest_trailing_duplicate() {
    trailing("retry-duplicate", true).await;
}

async fn trailing(test: &str, retry: bool) {
    #[derive(Serialize, Deserialize)]
    struct Update {
        test: String,
        version: u32,
        retry: bool,
    }

    static RELEASED: AtomicBool = AtomicBool::new(false);
    impl Job for Update {
        const NAME: &'static str = "update";

        fn options() -> JobOptions {
            JobOptions::new()
                .tries(2)
                .exponential_backoff(300.milliseconds())
                .debounce_for(0.seconds())
        }

        async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
            log(&self.test, self.version.to_string(), attempt.number());
            if self.version == 1
                && attempt.number() == 1
                && (self.retry || !RELEASED.swap(true, Ordering::SeqCst))
            {
                for version in [2, 3] {
                    Self {
                        test: self.test.clone(),
                        version,
                        ..self
                    }
                    .dispatch()
                    .await?;
                }
                if self.retry {
                    return Err(laravel::Error::msg("retry"));
                }
                attempt.release(300.milliseconds());
            }
            Ok(())
        }
    }

    let mut entries = listen(test);
    let app = application(test, |queues| {
        queues.job::<Update>();
    });
    start(&app).await;
    app.scope(async || {
        Update {
            test: test.into(),
            version: 1,
            retry,
        }
        .dispatch()
        .await
        .unwrap();
    })
    .await;
    let resumed = if retry { 2 } else { 1 };
    for (version, number) in [("1", 1), ("1", resumed), ("3", 1)] {
        let run = next(&mut entries).await;
        assert_eq!((run.0.as_str(), run.1), (version, number));
    }
    settle(&app, "default", [2, 0, 0, 0]).await;
    stop(&app).await;
    assert!(entries.try_recv().is_err());
}

#[tokio::test]
async fn a_due_job_waiting_for_the_rate_limit_drops_its_duplicate() {
    let test = "limited-duplicate";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        queues.job::<Render>();
        queues.queue("cards").rate_limit(1, 2.seconds());
    });
    let queue = app.resolve::<Bullmq>().await.queue("cards").await.unwrap();
    start(&app).await;
    queue.rate_limit(3000).await.unwrap();
    app.scope(async || {
        render(test, 1, 1)
            .dispatch()
            .delay(0.seconds())
            .await
            .unwrap();
        assert_eq!(queue.get_waiting_count().await.unwrap(), 1);
        render(test, 1, 2).dispatch().await.unwrap();
        assert!(queue.get_rate_limit_ttl(Some(1)).await.unwrap() > 0);
        assert_eq!(queue.get_waiting_count().await.unwrap(), 1);
        assert_eq!(queue.get_delayed_count().await.unwrap(), 0);
    })
    .await;
    expect(&mut entries, "start 1").await;
    expect(&mut entries, "end 1").await;
    settle(&app, "cards", [1, 0, 0, 0]).await;
    stop(&app).await;
    assert!(entries.try_recv().is_err());
}

#[tokio::test]
async fn a_release_uses_no_try_and_errors_back_off_until_the_last_try() {
    /// Releases three times, fails `fails` times, then finishes.
    #[derive(Serialize, Deserialize)]
    struct Flaky {
        test: String,
        releases: u32,
        fails: u32,
        panics: bool,
    }

    impl Job for Flaky {
        const NAME: &'static str = "flaky";
        fn options() -> JobOptions {
            JobOptions::new()
                .tries(3)
                .exponential_backoff(500.milliseconds())
        }
        #[expect(
            clippy::unused_async_trait_impl,
            reason = "this job has nothing to await"
        )]
        async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
            static STARTS: Mutex<u32> = Mutex::new(0);

            log(
                &self.test,
                if attempt.is_last() { "last" } else { "run" },
                attempt.number(),
            );
            let starts = {
                let mut starts = STARTS.lock().unwrap();
                *starts += 1;
                *starts
            };
            if starts <= self.releases {
                attempt.release(400.milliseconds());
                return Ok(());
            }
            if attempt.number() <= self.fails {
                assert!(!self.panics, "asked to");
                return Err(anyhow::anyhow!("down").context("read document").into());
            }
            Ok(())
        }
    }

    let test = "retries";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        queues.job::<Flaky>();
    });
    start(&app).await;
    app.scope(async || {
        Flaky {
            test: test.into(),
            releases: 3,
            fails: 9,
            panics: false,
        }
        .dispatch()
        .await
        .unwrap();
        let mut runs = Vec::new();
        for _ in 0..6 {
            runs.push(next(&mut entries).await);
        }
        assert_eq!(
            runs.iter()
                .map(|run| (run.0.as_str(), run.1))
                .collect::<Vec<_>>(),
            [
                ("run", 1),
                ("run", 1),
                ("run", 1),
                ("run", 1),
                ("run", 2),
                ("last", 3)
            ]
        );
        let gaps: Vec<_> = runs
            .windows(2)
            .map(|pair| (pair[1].2 - pair[0].2).as_millis())
            .collect();
        eprintln!("gaps {gaps:?}");
        assert!(
            gaps[0] >= 380 && gaps[3] >= 480 && gaps[3] < 950 && gaps[4] >= 980 && gaps[4] < 1700,
            "{gaps:?}"
        );
        Flaky {
            test: test.into(),
            releases: 0,
            fails: 1,
            panics: true,
        }
        .dispatch()
        .await
        .unwrap();
        assert_eq!(
            [next(&mut entries).await.1, next(&mut entries).await.1],
            [1, 2]
        );
        sleep(Duration::from_millis(300)).await;
        let queue = laravel::resolve::<Bullmq>()
            .await
            .unwrap()
            .queue("default")
            .await
            .unwrap();
        assert_eq!(
            (
                queue.get_failed_count().await.unwrap(),
                queue.get_completed_count().await.unwrap()
            ),
            (1, 1)
        );
        let failed = queue.get_failed(0, 0).await.unwrap();
        let reason = failed[0].failed_reason();
        assert!(reason.contains("read document: down"), "{reason}");
        assert!(entries.try_recv().is_err());
    })
    .await;
    stop(&app).await;
}

/// Runs until shutdown, and logs how often it started.
#[derive(Serialize, Deserialize)]
struct Long {
    test: String,
    ms: u64,
}

impl Job for Long {
    const NAME: &'static str = "long";
    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        log(
            &self.test,
            attempt.job().attempts_started().to_string(),
            attempt.number(),
        );
        tokio::select! {
            () = attempt.stopping() => attempt.release(0.seconds()),
            () = sleep(Duration::from_millis(self.ms)) => {}
        }
        Ok(())
    }
}

async fn counts(app: &Application, queue: &'static str) -> [u64; 4] {
    app.scope(async || {
        let queue = laravel::resolve::<Bullmq>()
            .await
            .unwrap()
            .queue(queue)
            .await
            .unwrap();
        [
            queue.get_completed_count().await.unwrap(),
            queue.get_failed_count().await.unwrap(),
            queue.get_active_count().await.unwrap(),
            queue.get_delayed_count().await.unwrap(),
        ]
    })
    .await
}

async fn settle(app: &Application, queue: &'static str, expected: [u64; 4]) {
    let began = Instant::now();
    while counts(app, queue).await != expected {
        assert!(
            began.elapsed() < Duration::from_secs(12),
            "{:?}",
            counts(app, queue).await
        );
        sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn a_long_job_finishes_in_the_next_process_after_a_shutdown() {
    let test = "handover";
    let mut entries = listen(test);
    let apps = [0, 1].map(|_| {
        application(test, |queues| {
            queues.job::<Long>();
        })
    });
    start(&apps[0]).await;
    apps[0]
        .scope(async || {
            Long {
                test: test.into(),
                ms: 1500,
            }
            .dispatch()
            .await
            .unwrap();
        })
        .await;
    let first = next(&mut entries).await;
    assert_eq!((first.0.as_str(), first.1), ("1", 1));
    start(&apps[1]).await;
    let began = Instant::now();
    stop(&apps[0]).await;
    assert!(began.elapsed() < Duration::from_secs(1));
    let resumed = next(&mut entries).await;
    assert_eq!((resumed.0.as_str(), resumed.1), ("2", 1));
    settle(&apps[1], "default", [1, 0, 0, 0]).await;
    apps[0]
        .scope(async || assert!(!laravel::resolve::<Bullmq>().await.unwrap().is_ready()))
        .await;
    stop(&apps[1]).await;
}

#[tokio::test]
async fn stop_drops_the_job_before_its_keys_are_deleted() {
    static RESUME: Notify = Notify::const_new();

    #[derive(Serialize, Deserialize)]
    struct Held(String);

    struct Guard;

    impl Drop for Guard {
        fn drop(&mut self) {
            log("drop-before-delete", "dropped", 0);
        }
    }

    impl Job for Held {
        const NAME: &'static str = "held";

        async fn handle(self, _: &Attempt) -> laravel::Result<()> {
            let _guard = Guard;
            log(&self.0, "started", 0);
            RESUME.notified().await;
            Beat { test: self.0 }.dispatch().await?;
            Ok(())
        }
    }

    let test = "drop-before-delete";
    let mut entries = listen(test);
    let url = redis();
    let settings = [("REDIS_URL", url.as_str()), ("QUEUE_DRAIN_TIMEOUT", "0s")];
    let app = application_with(&settings, test, |queues| {
        queues.job::<Held>().job::<Beat>();
    });
    let mut connection = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let pattern = format!("{test}-{}:*", std::process::id());
    start(&app).await;
    app.scope(async || Held(test.into()).dispatch().await.unwrap())
        .await;
    expect(&mut entries, "started").await;
    stop(&app).await;
    let dropped = entries.try_recv();
    let keys: Vec<String> = connection.keys(&pattern).await.unwrap();
    let _: usize = connection.del(keys).await.unwrap();
    RESUME.notify_one();
    if dropped.is_err() {
        expect(&mut entries, "dropped").await;
    }
    let remaining: Vec<String> = connection.keys(&pattern).await.unwrap();
    assert!(remaining.is_empty(), "{remaining:?}");
    assert_eq!(dropped.unwrap().0, "dropped");
}

#[tokio::test]
async fn a_hung_release_does_not_hold_up_shutdown() {
    let test = "hung-release";
    let mut entries = listen(test);
    let hangs = Arc::new(AtomicBool::new(false));
    let url = proxy(Fault::Hang {
        text: "",
        hangs: Arc::clone(&hangs),
        pause: Fault::FOREVER,
    })
    .await;
    let settings = [("REDIS_URL", url.as_str()), ("QUEUE_DRAIN_TIMEOUT", "0s")];
    let app = application_with(&settings, test, |queues| {
        queues.job::<Beat>();
    });
    start(&app).await;
    app.scope(async || Beat { test: test.into() }.dispatch().await.unwrap())
        .await;
    expect(&mut entries, "beat").await;
    hangs.store(true, Ordering::SeqCst);
    timeout(Duration::from_secs(1), stop(&app)).await.unwrap();
    assert!(entries.try_recv().is_err());
}

#[tokio::test]
async fn the_drain_deadline_leaves_the_last_try_for_the_next_worker() {
    #[derive(Serialize, Deserialize)]
    struct Held {}

    impl Job for Held {
        const NAME: &'static str = "held";

        async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
            log(
                "deadline",
                attempt.job().attempts_started().to_string(),
                attempt.number(),
            );
            if attempt.job().attempts_started() < 3 {
                std::future::pending::<()>().await;
            }
            attempt.stopping().await;
            Ok(())
        }
    }

    let test = "deadline";
    let mut entries = listen(test);
    let url = redis();
    for (run, drain) in [(1, "0s"), (2, "0s"), (3, "2s")] {
        let settings = [("REDIS_URL", url.as_str()), ("QUEUE_DRAIN_TIMEOUT", drain)];
        let app = application_with(&settings, test, |queues| {
            queues.job::<Held>();
        });
        start(&app).await;
        if run == 1 {
            app.scope(async || Held {}.dispatch().await.unwrap()).await;
        }
        let (starts, number, _) = next(&mut entries).await;
        assert_eq!((starts, number), (run.to_string(), 1));
        stop(&app).await;
        if run == 3 {
            assert_eq!(counts(&app, "default").await, [1, 0, 0, 0]);
        }
    }
}

#[test]
fn another_process_finishes_the_job_of_a_crashed_one() {
    let test = "crash";
    let mut entries = listen(test);
    let configure = |queues: &mut Queues| {
        queues.job::<Long>();
        queues.queue("default").lock_for(2.seconds());
    };
    let crashed = tokio::runtime::Runtime::new().unwrap();
    let app = application(test, configure);
    crashed.block_on(async {
        start(&app).await;
        app.scope(async || {
            Long {
                test: test.into(),
                ms: 7000,
            }
            .dispatch()
            .await
            .unwrap();
        })
        .await;
        expect(&mut entries, "1").await;
        sleep(Duration::from_secs(5)).await;
        assert!(entries.try_recv().is_err(), "the lock was renewed");
    });
    crashed.shutdown_background();
    let app = application(test, configure);
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        start(&app).await;
        expect(&mut entries, "2").await;
        settle(&app, "default", [1, 0, 0, 0]).await;
    });
}

/// Beats until something drops it.
#[derive(Serialize, Deserialize)]
struct Beat {
    test: String,
}

impl Job for Beat {
    const NAME: &'static str = "beat";
    async fn handle(self, _: &Attempt) -> laravel::Result<()> {
        loop {
            log(&self.test, "beat", 0);
            sleep(Duration::from_millis(100)).await;
        }
    }
}

/// What goes wrong between an application and Redis.
#[derive(Clone)]
enum Fault {
    /// While `hangs` is set, a connection pauses before each request that contains `text`, and after each answer that does. It stays open, so nothing fails on its own.
    Hang {
        text: &'static str,
        hangs: Arc<AtomicBool>,
        pause: Duration,
    },
    /// While `hangs` is set, every connection after the first one never answers.
    HangLater { hangs: Arc<AtomicBool> },
    /// Holds back the answer that hands the job of the test `sigterm-next` to a worker.
    HoldNext {
        fetched: Arc<Notify>,
        resume: Arc<Notify>,
    },
}

impl Fault {
    const FOREVER: Duration = Duration::from_mins(10);
}

/// The bytes that passed since the last match, because a text can arrive in pieces.
#[derive(Default)]
struct Passed(Vec<u8>);

impl Passed {
    fn completes(&mut self, bytes: &[u8], texts: &[&str]) -> bool {
        self.0.extend_from_slice(bytes);
        let passed = String::from_utf8_lossy(&self.0);
        let complete = texts.iter().all(|text| passed.contains(text));
        if complete {
            self.0.clear();
        }

        complete
    }
}

/// A listener in front of Redis, its URL with the credentials and database of the real one, and the address of that.
async fn in_front_of_redis() -> (TcpListener, String, (String, u16)) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut url = Url::parse(&redis()).unwrap();
    let address = (
        url.host_str().unwrap().to_owned(),
        url.port().unwrap_or(6379),
    );
    url.set_host(Some("127.0.0.1")).unwrap();
    url.set_port(Some(listener.local_addr().unwrap().port()))
        .unwrap();

    (listener, url.into(), address)
}

/// The URL of a Redis behind the fault.
async fn proxy(fault: Fault) -> String {
    let (listener, url, address) = in_front_of_redis().await;
    tokio::spawn(async move {
        let mut connections = 0;
        while let Ok((mut client, _)) = listener.accept().await {
            connections += 1;
            if let Fault::HangLater { hangs } = &fault
                && connections > 1
                && hangs.load(Ordering::SeqCst)
            {
                tokio::spawn(async move {
                    let _open = client;
                    sleep(Fault::FOREVER).await;
                });
                continue;
            }
            let (fault, address) = (fault.clone(), address.clone());
            tokio::spawn(async move {
                let mut server = TcpStream::connect(address).await.unwrap();
                let (mut request, mut answer) = (vec![0; 65536], vec![0; 65536]);
                let (mut requests, mut answers) = (Passed::default(), Passed::default());
                let pause = async |passed: &mut Passed, bytes: &[u8]| {
                    if let Fault::Hang { text, hangs, pause } = &fault
                        && hangs.load(Ordering::SeqCst)
                        && passed.completes(bytes, &[text])
                    {
                        sleep(*pause).await;
                    }
                };
                loop {
                    tokio::select! {
                        Ok(size @ 1..) = client.read(&mut request) => {
                            pause(&mut requests, &request[..size]).await;
                            server.write_all(&request[..size]).await.unwrap();
                        }
                        Ok(size @ 1..) = server.read(&mut answer) => {
                            // The metrics read the job too, but only a worker's fetch starts it.
                            if let Fault::HoldNext { fetched, resume } = &fault
                                && answers.completes(&answer[..size], &["\"test\":\"sigterm-next\"", "processedOn"])
                            {
                                fetched.notify_one();
                                resume.notified().await;
                            }
                            if client.write_all(&answer[..size]).await.is_err() {
                                return;
                            }
                            pause(&mut answers, &answer[..size]).await;
                        }
                        else => return,
                    }
                }
            });
        }
    });

    url
}

#[cfg(unix)]
#[tokio::test]
async fn sigterm_during_handoff_leaves_the_next_job_for_another_worker() {
    const CHILD: &str = "BULLMQ_SIGTERM_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let status = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "sigterm_during_handoff_leaves_the_next_job_for_another_worker",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .kill_on_drop(true)
            .status()
            .await
            .unwrap();
        assert!(status.success());
        return;
    }

    let fetched = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let url = proxy(Fault::HoldNext {
        fetched: fetched.clone(),
        resume: resume.clone(),
    })
    .await;
    let configure = |queues: &mut Queues| {
        queues.job::<FirstRun>().job::<Long>();
    };
    let server = application_on(&url, "sigterm", configure);
    let workers = server.resolve::<Bullmq>().await;
    let app = application("sigterm", configure);
    let mut first = listen("sigterm");
    let mut second = listen("sigterm-next");
    app.scope(async || {
        FirstRun {
            test: "sigterm".into(),
        }
        .dispatch()
        .await
        .unwrap();
        Long {
            test: "sigterm-next".into(),
            ms: 0,
        }
        .dispatch()
        .await
        .unwrap();
    })
    .await;

    let signal = async {
        fetched.notified().await;
        assert!(workers.is_ready());
        assert!(
            std::process::Command::new("sh")
                .args(["-c", "kill -TERM \"$1\"", "sh"])
                .arg(std::process::id().to_string())
                .status()
                .unwrap()
                .success()
        );
        while workers.is_ready() {
            tokio::task::yield_now().await;
        }
        resume.notify_one();
    };
    timeout(Duration::from_secs(12), async {
        let (result, ()) = tokio::join!(server.serve("127.0.0.1:0"), signal);
        result.unwrap();
    })
    .await
    .unwrap();
    expect(&mut first, "start").await;
    expect(&mut first, "end").await;
    assert!(
        second.try_recv().is_err(),
        "the stopping server ran the second job"
    );
    assert_eq!(counts(&app, "default").await[2], 0);
    start(&app).await;
    assert_eq!(next(&mut second).await.1, 1);
    settle(&app, "default", [2, 0, 0, 0]).await;
    stop(&app).await;
}

#[tokio::test]
async fn another_worker_finishes_a_job_when_redis_refuses_its_release() {
    /// The first run waits for the shutdown, and the next one finishes.
    #[derive(Serialize, Deserialize)]
    struct Handover {
        test: String,
    }

    static STARTED: AtomicBool = AtomicBool::new(false);
    impl Job for Handover {
        const NAME: &'static str = "handover";

        async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
            log(&self.test, "run", attempt.number());
            if !STARTED.swap(true, Ordering::SeqCst) {
                attempt.stopping().await;
                attempt.release(0.seconds());
            }

            Ok(())
        }
    }

    let test = "failed-release";
    let mut entries = listen(test);
    let configure = |queues: &mut Queues| {
        queues.job::<Handover>();
        queues.queue("default").lock_for(2.seconds());
    };
    let app = application(test, configure);
    let queue = app.resolve::<Bullmq>().await.queue("default").await;
    let queue = queue.unwrap();
    let delayed = queue.keys().delayed();
    let prefix = delayed.strip_suffix("delayed").unwrap();

    let (user, password) = (format!("{test}-{}", std::process::id()), "refused");
    let mut url = Url::parse(&redis()).unwrap();
    let client = redis::Client::open(url.as_str()).unwrap();
    let mut redis = client.get_multiplexed_async_connection().await.unwrap();
    let everything = [
        Rule::On,
        Rule::AddPass(password.to_owned()),
        Rule::Pattern(format!("{prefix}*")),
        Rule::AllCommands,
        Rule::Channel("*".to_owned()),
    ];
    let () = redis.acl_setuser_rules(&user, &everything).await.unwrap();
    url.set_username(&user).unwrap();
    url.set_password(Some(password)).unwrap();
    let mut admin = redis.clone();

    let scenario = async {
        let old = application_on(url.as_str(), test, configure);
        start(&old).await;
        app.scope(async || Handover { test: test.into() }.dispatch().await.unwrap())
            .await;
        assert_eq!(next(&mut entries).await.1, 1);
        // The lock can still be renewed, but nothing gets to the delayed jobs.
        let without_delayed = [Rule::ResetKeys, Rule::Pattern(format!("{prefix}[^d]*"))];
        let () = redis
            .acl_setuser_rules(&user, &without_delayed)
            .await
            .unwrap();
        timeout(Duration::from_secs(5), stop(&old)).await.unwrap();
        let refusals: Vec<HashMap<String, redis::Value>> = redis::cmd("ACL")
            .arg("LOG")
            .query_async(&mut redis)
            .await
            .unwrap();
        let field = |refusal: &HashMap<String, redis::Value>, name: &str| {
            redis::from_redis_value::<String>(refusal[name].clone()).unwrap()
        };
        assert!(
            refusals.iter().any(|refusal| {
                field(refusal, "username") == user && field(refusal, "object") == delayed
            }),
            "Redis refused no release: {refusals:?}"
        );
        assert!(!old.resolve::<Bullmq>().await.is_ready());
        assert_eq!(counts(&app, "default").await, [0, 0, 1, 0]);

        start(&app).await;
        assert_eq!(next(&mut entries).await.1, 1);
        settle(&app, "default", [1, 0, 0, 0]).await;
        stop(&app).await;
        assert!(entries.try_recv().is_err());
    };
    let outcome = AssertUnwindSafe(scenario).catch_unwind().await;
    let _: usize = admin.acl_deluser(&[&user]).await.unwrap();
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
async fn the_start_recovers_when_redis_hangs_while_a_worker_connects() {
    let test = "hang-start";
    let mut entries = listen(test);
    let hangs = Arc::new(AtomicBool::new(true));
    let url = proxy(Fault::HangLater {
        hangs: Arc::clone(&hangs),
    })
    .await;
    let settings = [
        ("REDIS_URL", url.as_str()),
        ("QUEUE_REDIS_TIMEOUT", "1500ms"),
    ];
    let app = application_with(&settings, test, |queues| {
        queues.job::<Beat>();
    });
    app.scope(async || {
        let bullmq = laravel::resolve::<Bullmq>().await.unwrap();
        let error = timeout(Duration::from_secs(8), bullmq.start())
            .await
            .expect("the limit of the settings holds")
            .unwrap_err();
        let Error::Timeout { operation, limit } = &error else {
            panic!("{error:?}");
        };
        assert_eq!(*operation, Operation::PrepareWorker { queue: "default" });
        assert_eq!(*limit, Duration::from_millis(1500));
        assert_eq!(
            error.to_string(),
            "Redis took longer than 1s 500ms to prepare the worker of the queue `default`"
        );
        assert!(!bullmq.is_ready());
        hangs.store(false, Ordering::SeqCst);
        bullmq.start().await.unwrap();
        assert!(bullmq.is_ready());
        Beat { test: test.into() }.dispatch().await.unwrap();
    })
    .await;
    expect(&mut entries, "beat").await;
}

#[tokio::test]
async fn a_dispatch_gives_up_when_redis_hangs_but_its_job_may_be_stored() {
    let test = "hang-dispatch";
    let configure = |queues: &mut Queues| {
        queues.job::<Beat>();
    };
    let hangs = Arc::new(AtomicBool::new(true));
    let url = proxy(Fault::Hang {
        text: "",
        hangs: Arc::clone(&hangs),
        pause: Duration::from_secs(2),
    })
    .await;
    let settings = [("REDIS_URL", url.as_str()), ("QUEUE_REDIS_TIMEOUT", "1s")];
    let cut_off = application_with(&settings, test, configure);
    let app = application(test, configure);
    let queue = app.resolve::<Bullmq>().await.queue("default").await;
    let queue = queue.unwrap();
    cut_off
        .scope(async || {
            let give_up = async || {
                let beat = Beat { test: test.into() };
                let error = timeout(Duration::from_millis(1800), beat.dispatch())
                    .await
                    .expect("the limit of the settings holds")
                    .unwrap_err();
                let Error::Timeout { operation, limit } = &error else {
                    panic!("{error:?}");
                };
                let (queue, job) = ("default", "beat");
                assert_eq!(*operation, Operation::DispatchJob { queue, job });
                assert_eq!(*limit, Duration::from_secs(1));
            };

            give_up().await;
            hangs.store(false, Ordering::SeqCst);
            let bullmq = laravel::resolve::<Bullmq>().await.unwrap();
            bullmq.queue("default").await.unwrap();
            assert_eq!(queue.get_waiting_count().await.unwrap(), 0);

            hangs.store(true, Ordering::SeqCst);
            give_up().await;
            assert_eq!(queue.get_waiting_count().await.unwrap(), 0);
            sleep(Duration::from_millis(1500)).await;
            assert_eq!(queue.get_waiting_count().await.unwrap(), 1);
        })
        .await;
}

#[tokio::test]
async fn unreadable_data_uses_up_the_tries_and_says_which_job_it_belongs_to() {
    let app = application("unreadable", |queues| {
        queues.job::<Render>();
    });
    let queue = app.resolve::<Bullmq>().await.queue("cards").await.unwrap();
    queue
        .add(Render::NAME, serde_json::json!({ "card": 1, "version": 1 }))
        .attempts(2)
        .await
        .unwrap();
    start(&app).await;
    settle(&app, "cards", [0, 1, 0, 0]).await;
    let failed = queue.get_failed(0, 0).await.unwrap();
    assert_eq!(failed[0].attempts_made(), 2);
    assert_eq!(
        failed[0].failed_reason(),
        "the data of the job `render` on the queue `cards` can't be read: missing field `test`"
    );
    stop(&app).await;
}

#[tokio::test]
async fn a_job_does_not_start_when_its_lock_is_not_confirmed() {
    let test = "hang-fetch";
    let mut entries = listen(test);
    let configure = |queues: &mut Queues| {
        queues.job::<Beat>();
        queues.queue("default").lock_for(3.seconds());
    };
    let url = proxy(Fault::Hang {
        text: "\"test\"",
        hangs: Arc::new(AtomicBool::new(true)),
        pause: Fault::FOREVER,
    })
    .await;
    let cut_off = application_on(&url, test, configure);
    start(&cut_off).await;
    let app = application(test, configure);
    app.scope(async || Beat { test: test.into() }.dispatch().await.unwrap())
        .await;
    sleep(Duration::from_secs(2)).await;
    assert_eq!(counts(&app, "default").await, [0, 0, 1, 0]);
    assert!(entries.try_recv().is_err());
    start(&app).await;
    expect(&mut entries, "beat").await;
}

#[tokio::test]
async fn a_job_does_not_start_when_the_shutdown_begins_before_its_lock_is_confirmed() {
    let test = "stop-fetch";
    let mut entries = listen(test);
    let configure = |queues: &mut Queues| {
        queues.job::<Beat>();
    };
    let url = proxy(Fault::Hang {
        text: "\"test\"",
        hangs: Arc::new(AtomicBool::new(true)),
        pause: Duration::from_secs(2),
    })
    .await;
    let stopped = application_on(&url, test, configure);
    start(&stopped).await;
    let app = application(test, configure);
    app.scope(async || Beat { test: test.into() }.dispatch().await.unwrap())
        .await;
    settle(&app, "default", [0, 0, 1, 0]).await;
    stop(&stopped).await;
    assert!(entries.try_recv().is_err());
    assert_eq!(
        counts(&app, "default").await[2],
        0,
        "the job is handed back"
    );
    start(&app).await;
    expect(&mut entries, "beat").await;
}

#[tokio::test]
async fn a_job_stops_before_its_lock_expires_when_redis_hangs() {
    let test = "hang";
    let mut entries = listen(test);
    let hangs = Arc::new(AtomicBool::new(false));
    let url = proxy(Fault::Hang {
        text: "",
        hangs: Arc::clone(&hangs),
        pause: Fault::FOREVER,
    })
    .await;
    let app = application_on(&url, test, |queues| {
        queues.job::<Beat>();
        queues.queue("default").lock_for(3.seconds());
    });
    start(&app).await;
    app.scope(async || Beat { test: test.into() }.dispatch().await.unwrap())
        .await;
    next(&mut entries).await;
    sleep(Duration::from_secs(4)).await;
    hangs.store(true, Ordering::SeqCst);
    let began = Instant::now();
    sleep(Duration::from_secs(5)).await;
    let mut last = began;
    while let Ok(entry) = entries.try_recv() {
        last = entry.2;
    }
    eprintln!("the job stopped {:?} after redis hung", last - began);
    assert!(last - began < Duration::from_secs(3) && last - began > Duration::from_millis(500));
}

#[tokio::test]
async fn global_limits_hold_across_processes_and_each_job_has_its_own_context() {
    /// Counts in the context, which has to be new for each job.
    #[derive(Serialize, Deserialize)]
    struct Count {
        test: String,
        value: u32,
    }

    impl Job for Count {
        const NAME: &'static str = "count";
        fn options() -> JobOptions {
            JobOptions::new().queue("counts")
        }
        async fn handle(self, _: &Attempt) -> laravel::Result<()> {
            let began = Instant::now();
            let leaked = laravel::context::has("seen")
                || laravel::once(|| async { Instant::now() }).await < began;
            laravel::context::add("seen", self.value);
            log(
                &self.test,
                if leaked { "leaked" } else { "clean" },
                self.value,
            );
            sleep(Duration::from_millis(300)).await;
            Ok(())
        }
    }

    let test = "limits";
    let mut entries = listen(test);
    let apps = [0, 1].map(|_| {
        application(test, |queues| {
            queues.job::<Count>();
            queues
                .queue("counts")
                .concurrency(5)
                .rate_limit(1, 1.seconds());
        })
    });
    for app in &apps {
        start(app).await;
    }
    apps[0]
        .scope(async || {
            for value in 0..4 {
                Count {
                    test: test.into(),
                    value,
                }
                .dispatch()
                .await
                .unwrap();
            }
        })
        .await;
    let mut runs = Vec::new();
    for _ in 0..4 {
        runs.push(next(&mut entries).await);
    }
    assert!(runs.iter().all(|run| run.0 == "clean"), "{runs:?}");
    assert_eq!(
        runs.iter().map(|run| run.1).collect::<Vec<_>>(),
        [0, 1, 2, 3]
    );
    assert!(
        runs.windows(2)
            .all(|pair| pair[1].2 - pair[0].2 >= Duration::from_millis(900)),
        "{runs:?}"
    );
    for app in &apps {
        stop(app).await;
    }

    let test = "limits-global";
    let mut entries = listen(test);
    let apps = [0, 1].map(|_| {
        application(test, |queues| {
            queues.job::<Count>();
            queues.queue("counts").concurrency(5).global_concurrency(2);
        })
    });
    for app in &apps {
        start(app).await;
    }
    apps[0]
        .scope(async || {
            for value in 0..6 {
                Count {
                    test: test.into(),
                    value,
                }
                .dispatch()
                .await
                .unwrap();
            }
        })
        .await;
    let mut runs = Vec::new();
    for _ in 0..6 {
        runs.push(next(&mut entries).await.2);
    }
    eprintln!(
        "global gaps {:?}",
        runs.windows(2)
            .map(|pair| pair[1] - pair[0])
            .collect::<Vec<_>>()
    );
    assert!(
        runs.windows(3)
            .all(|three| three[2] - three[0] >= Duration::from_millis(280))
    );
    for app in &apps {
        stop(app).await;
    }
}

#[tokio::test]
async fn on_finish_runs_in_its_own_job_even_when_another_finishes_first() {
    #[derive(Serialize, Deserialize)]
    struct Finish(u32);

    static RESUME: Notify = Notify::const_new();
    impl Job for Finish {
        const NAME: &'static str = "finish";

        async fn handle(self, _: &Attempt) -> laravel::Result<()> {
            laravel::context::add("owner", self.0);
            laravel::context::on_finish(async move || {
                log(
                    "finish",
                    format!("finish {}", self.0),
                    laravel::context::get("owner").unwrap(),
                );
                Ok(())
            });
            if self.0 == 1 {
                log("finish", "waiting", 1);
                RESUME.notified().await;
            }
            Ok(())
        }
    }

    let mut entries = listen("finish");
    let app = application("finish", |queues| {
        queues.job::<Finish>();
        queues.queue("default").concurrency(2);
    });
    start(&app).await;
    app.scope(async || {
        Finish(1).dispatch().await.unwrap();
        expect(&mut entries, "waiting").await;
        Finish(2).dispatch().await.unwrap();
        settle(&app, "default", [1, 0, 1, 0]).await;
        let second = entries.try_recv().unwrap();
        assert_eq!((second.0.as_str(), second.1), ("finish 2", 2));
        assert!(entries.try_recv().is_err());
        RESUME.notify_one();
        settle(&app, "default", [2, 0, 0, 0]).await;
        let first = entries.try_recv().unwrap();
        assert_eq!((first.0.as_str(), first.1), ("finish 1", 1));
    })
    .await;
    stop(&app).await;
    assert!(entries.try_recv().is_err());
}

#[tokio::test]
async fn vienna_midnight_is_23_utc_in_winter_and_22_utc_in_summer() {
    let app = application("vienna", |queues| {
        for (id, pattern) in [("winter", "0 0 15 1 *"), ("summer", "0 0 15 7 *")] {
            let repeat = Repeat::cron(pattern.parse().unwrap(), Tz::Europe__Vienna);
            queues.schedule(id, Sweep {}, repeat);
        }
    });
    start(&app).await;
    let queue = app.resolve::<Bullmq>().await.queue("sweep").await.unwrap();
    for (id, month, hour) in [("winter", 1, 23), ("summer", 7, 22)] {
        let next = queue
            .get_job_scheduler(id)
            .await
            .unwrap()
            .unwrap()
            .next
            .unwrap();
        let utc = laravel::time::Timestamp::from_millisecond(i64::try_from(next).unwrap())
            .unwrap()
            .in_tz("UTC")
            .unwrap();
        assert_eq!(
            (
                utc.month(),
                utc.day(),
                utc.hour(),
                utc.minute(),
                utc.second()
            ),
            (month, 14, hour, 0, 0),
            "{id}: {utc}"
        );
    }
    stop(&app).await;
}

/// Has no data, which `BullMQ` stores as nothing.
#[derive(Serialize, Deserialize)]
struct Sweep {}

impl Job for Sweep {
    const NAME: &'static str = "sweep";
    fn options() -> JobOptions {
        JobOptions::new().queue("sweep")
    }
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "this job has nothing to await"
    )]
    async fn handle(self, _: &Attempt) -> laravel::Result<()> {
        log("schedules", "sweep", 0);
        Ok(())
    }
}

#[tokio::test]
async fn schedules_run_once_across_processes_and_repair_themselves() {
    #[derive(Serialize, Deserialize)]
    struct Rotate {
        account: String,
    }

    static TRIES: AtomicU32 = AtomicU32::new(3);

    impl Job for Rotate {
        const NAME: &'static str = "rotate";
        fn options() -> JobOptions {
            JobOptions::new()
                .queue("sweep")
                .tries(TRIES.load(Ordering::Relaxed))
                .exponential_backoff(1.seconds())
        }
        #[expect(
            clippy::unused_async_trait_impl,
            reason = "this job has nothing to await"
        )]
        async fn handle(self, _: &Attempt) -> laravel::Result<()> {
            log("schedules", "rotate", 0);
            Ok(())
        }
    }

    let test = "schedules";
    let mut entries = listen(test);
    let plan = |queues: &mut Queues| {
        queues.schedule("sweep", Sweep {}, Repeat::every(2.seconds()));
        queues.schedule(
            "midnight",
            Rotate {
                account: "gitlab".into(),
            },
            Repeat::cron("0 0 * * *".parse().unwrap(), Tz::Europe__Vienna),
        );
    };
    let apps = [application(test, plan), application(test, plan)];
    let queue = apps[0]
        .scope(async || {
            laravel::resolve::<Bullmq>()
                .await
                .unwrap()
                .queue("sweep")
                .await
                .unwrap()
        })
        .await;
    let began = Instant::now();
    tokio::join!(start(&apps[0]), start(&apps[1]));
    let created = queue.get_job_scheduler("sweep").await.unwrap().unwrap();
    let unchanged = application(test, plan);
    start(&unchanged).await;
    stop(&unchanged).await;
    let unchanged = queue.get_job_scheduler("sweep").await.unwrap().unwrap();
    assert_eq!(
        (created.next, created.start_date),
        (unchanged.next, unchanged.start_date),
        "an empty job doesn't register again"
    );
    let first = next(&mut entries).await;
    let wait = first.2 - began;
    assert!(
        first.0 == "sweep"
            && wait >= Duration::from_millis(1900)
            && wait < Duration::from_millis(2700),
        "{first:?} after {wait:?}"
    );
    expect(&mut entries, "sweep").await;
    sleep(Duration::from_millis(500)).await;
    assert!(entries.try_recv().is_err());

    let midnight = queue
        .get_job_scheduler("midnight")
        .await
        .unwrap()
        .unwrap()
        .next
        .unwrap();
    let vienna = laravel::time::Timestamp::from_millisecond(i64::try_from(midnight).unwrap())
        .unwrap()
        .in_tz("Europe/Vienna")
        .unwrap();
    assert_eq!((vienna.hour(), vienna.minute()), (0, 0), "{vienna}");

    assert!(
        queue
            .remove(&format!("repeat:midnight:{midnight}"))
            .await
            .is_err()
            || queue
                .get_job(&format!("repeat:midnight:{midnight}"))
                .await
                .unwrap()
                .is_none()
    );
    TRIES.store(5, Ordering::Relaxed);
    let changed = application(test, plan);
    start(&changed).await;
    start(&apps[0]).await;
    let opts = queue
        .get_job_scheduler("midnight")
        .await
        .unwrap()
        .unwrap()
        .opts
        .unwrap();
    assert_eq!(
        opts["attempts"], 5,
        "the older process keeps the new settings: {opts}"
    );
    for app in apps.iter().chain([&changed]) {
        stop(app).await;
    }

    queue
        .upsert_job_scheduler(
            "foreign",
            RepeatOptions {
                every: Some(3_600_000),
                ..Default::default()
            },
            Some("rotate"),
            Some(serde_json::json!({ "account": "foreign" })),
            None,
        )
        .await
        .unwrap();
    while entries.try_recv().is_ok() {}
    let app = application(test, |queues| {
        queues.job::<Rotate>();
        queues
            .schedule("sweep", Sweep {}, Repeat::every(2.seconds()))
            .when(false);
    });
    start(&app).await;
    let left: Vec<_> = queue
        .get_job_schedulers(0, -1, true)
        .await
        .unwrap()
        .into_iter()
        .map(|schedule| schedule.key)
        .collect();
    assert!(
        left.contains(&"foreign".to_owned()) && !left.contains(&"sweep".to_owned()),
        "{left:?}"
    );
    expect(&mut entries, "rotate").await;
    assert_eq!(queue.get_failed_count().await.unwrap(), 0);
    stop(&app).await;
}

#[derive(Serialize, Deserialize)]
struct FirstRun {
    test: String,
}

impl Job for FirstRun {
    const NAME: &'static str = "first-run";
    async fn handle(self, _: &Attempt) -> laravel::Result<()> {
        log(&self.test, "start", 0);
        sleep(Duration::from_secs(1)).await;
        log(&self.test, "end", 0);
        Ok(())
    }
}

#[tokio::test]
async fn a_start_job_runs_per_start_unless_one_still_runs() {
    let test = "at-start";
    let mut entries = listen(test);
    let apps = [0, 1, 2].map(|_| {
        application(test, |queues| {
            queues.at_start(FirstRun { test: test.into() });
        })
    });
    start(&apps[0]).await;
    expect(&mut entries, "start").await;
    start(&apps[1]).await;
    expect(&mut entries, "end").await;
    sleep(Duration::from_millis(500)).await;
    assert!(entries.try_recv().is_err());
    start(&apps[1]).await;
    start(&apps[2]).await;
    expect(&mut entries, "start").await;
    expect(&mut entries, "end").await;
    for app in &apps {
        stop(app).await;
    }
    assert!(entries.try_recv().is_err());
}

#[tokio::test]
async fn concurrent_starts_make_one_worker_which_a_stop_ends() {
    let test = "one-worker";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        queues.job::<FirstRun>();
    });
    let dispatch = async || {
        app.scope(async || FirstRun { test: test.into() }.dispatch().await.unwrap())
            .await;
    };
    dispatch().await;
    dispatch().await;
    tokio::join!(start(&app), start(&app));
    for what in ["start", "end", "start", "end"] {
        expect(&mut entries, what).await;
    }
    stop(&app).await;
    start(&app).await;
    dispatch().await;
    sleep(Duration::from_secs(1)).await;
    assert!(entries.try_recv().is_err());
}

/// JSON has no map with keys like these.
#[derive(Default, Serialize, Deserialize)]
struct Unstorable(HashMap<(u8, u8), u8>);

impl Job for Unstorable {
    const NAME: &'static str = "unstorable";
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "this job has nothing to await"
    )]
    async fn handle(self, _: &Attempt) -> laravel::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_wrong_registration_stops_the_application_and_says_what_is_wrong() {
    #[derive(Serialize, Deserialize)]
    struct Untried {}

    impl Job for Untried {
        const NAME: &'static str = "untried";
        fn options() -> JobOptions {
            JobOptions::new().tries(0)
        }
        #[expect(
            clippy::unused_async_trait_impl,
            reason = "this job has nothing to await"
        )]
        async fn handle(self, _: &Attempt) -> laravel::Result<()> {
            Ok(())
        }
    }

    type Case = (fn(&mut Queues), fn(&Error) -> bool);
    let cases: &[Case] = &[
        (
            |queues| {
                queues.queue("cards").concurrency(0);
            },
            |error| {
                matches!(
                    error,
                    Error::InvalidQueue {
                        queue: "cards",
                        limit: QueueLimit::Concurrency
                    }
                )
            },
        ),
        (
            |queues| {
                queues.queue("cards").global_concurrency(0);
            },
            |error| {
                matches!(
                    error,
                    Error::InvalidQueue {
                        queue: "cards",
                        limit: QueueLimit::GlobalConcurrency
                    }
                )
            },
        ),
        (
            |queues| {
                queues.queue("cards").rate_limit(0, 1.seconds());
            },
            |error| {
                matches!(
                    error,
                    Error::InvalidQueue {
                        queue: "cards",
                        limit: QueueLimit::RateLimitJobs
                    }
                )
            },
        ),
        (
            |queues| {
                queues.queue("cards").rate_limit(1, 0.seconds());
            },
            |error| {
                matches!(
                    error,
                    Error::InvalidQueue {
                        queue: "cards",
                        limit: QueueLimit::RateLimitWindow
                    }
                )
            },
        ),
        (
            |queues| {
                queues.queue("cards").lock_for(999.milliseconds());
            },
            |error| {
                matches!(
                    error,
                    Error::InvalidQueue {
                        queue: "cards",
                        limit: QueueLimit::Lock
                    }
                )
            },
        ),
        (
            |queues| {
                queues.queue("cards").max_starts(0);
            },
            |error| {
                matches!(
                    error,
                    Error::InvalidQueue {
                        queue: "cards",
                        limit: QueueLimit::Starts
                    }
                )
            },
        ),
        (
            |queues| {
                queues.job::<Render>().job::<Impostor>();
            },
            |error| {
                matches!(
                    error,
                    Error::DuplicateJob {
                        queue: "cards",
                        job: "render"
                    }
                )
            },
        ),
        (
            |queues| {
                queues.job::<Untried>();
            },
            |error| {
                matches!(
                    error,
                    Error::NoTries {
                        queue: "default",
                        job: "untried"
                    }
                )
            },
        ),
        (
            |queues| {
                queues.at_start(Unstorable([((1, 2), 3)].into()));
            },
            |error| {
                matches!(
                    error,
                    Error::UnserializableJob {
                        queue: "default",
                        job: "unstorable",
                        ..
                    }
                )
            },
        ),
        (
            |queues| {
                for hours in [1, 2] {
                    queues.schedule("sweep", Sweep {}, Repeat::every(hours.hours()));
                }
            },
            |error| matches!(error, Error::DuplicateSchedule { queue: "sweep", schedule } if schedule == "sweep"),
        ),
        (
            |queues| {
                queues.schedule("never", Sweep {}, Repeat::every(0.seconds()));
            },
            |error| matches!(error, Error::ZeroInterval { queue: "sweep", schedule } if schedule == "never"),
        ),
        (
            |queues| {
                let february = Repeat::cron("0 0 30 2 *".parse().unwrap(), Tz::UTC);
                queues.schedule("never", Sweep {}, february);
            },
            |error| matches!(error, Error::UnreachableCron { queue: "sweep", schedule, .. } if schedule == "never"),
        ),
    ];
    for (number, &(configure, expected)) in cases.iter().enumerate() {
        let stopped = application("wrong", configure).boot().await.unwrap_err();
        let error = stopped.downcast_ref::<Error>();
        assert!(error.is_some_and(expected), "case {number}: {stopped:?}");
    }

    let app = Application::configure()
        .replace_env(Env::from_iter([
            ("REDIS_URL", redis().as_str()),
            ("QUEUE_PREFIX", "wrong"),
        ]))
        .with_providers(|providers| {
            providers.add(ServiceProvider::new(|_, _| {
                "0 0 * *".parse::<Cron>()?;

                Ok(())
            }));
        })
        .create();
    assert!(app.boot().await.unwrap_err().is::<CronError>());
}

#[tokio::test]
async fn durations_need_a_unit() {
    let application = |settings: &[(&str, &str)]| {
        let required = [
            ("REDIS_URL", "redis://127.0.0.1:6379"),
            ("QUEUE_PREFIX", "durations"),
        ];
        Application::configure()
            .replace_env(Env::from_iter(required.iter().chain(settings).copied()))
            .with_providers(|providers| {
                providers.add(ServiceProvider::new(|_, _| {}));
            })
            .try_create()
    };
    application(&[
        ("QUEUE_RETENTION_COMPLETED", "90m"),
        ("QUEUE_RETENTION_FAILED", "1d"),
        ("QUEUE_DRAIN_TIMEOUT", "1m 30s"),
        ("QUEUE_REDIS_TIMEOUT", "3s"),
    ])
    .unwrap()
    .scope(async || {
        let config = laravel::config();
        let config = config.section::<laravel_bullmq::Config>();
        assert_eq!(*config.retention_completed, Duration::from_mins(90));
        assert_eq!(*config.retention_failed, Duration::from_hours(24));
        assert_eq!(*config.drain_timeout, Duration::from_secs(90));
        assert_eq!(*config.redis_timeout, Duration::from_secs(3));
    })
    .await;
    for name in [
        "QUEUE_RETENTION_COMPLETED",
        "QUEUE_RETENTION_FAILED",
        "QUEUE_DRAIN_TIMEOUT",
        "QUEUE_REDIS_TIMEOUT",
        "QUEUE_SCHEDULE_INTERVAL",
        "QUEUE_BACKLOG_INTERVAL",
    ] {
        let error = application(&[(name, "86400")]).err().unwrap();
        assert!(error.to_string().contains(name), "{error}");
    }
    let zero = application(&[("QUEUE_SCHEDULE_INTERVAL", "0s")]);
    assert!(zero.is_err());
    let zero = application(&[("QUEUE_REDIS_TIMEOUT", "0s")]).unwrap();
    let error = zero.boot().await.unwrap_err();
    assert!(matches!(error.downcast_ref(), Some(Error::ZeroTimeout)));
}

#[tokio::test]
async fn a_wrong_connection_stops_the_application_and_says_what_is_wrong() {
    type Case<'a> = (&'a [(&'a str, &'a str)], &'a str);
    let nodes = ("REDIS_CLUSTER_NODES", "redis://b:6379,redis://c:6379");
    let sentinels = ("REDIS_SENTINEL_NODES", "redis://b:26379");
    let cases: &[Case] = &[
        (
            &[nodes, sentinels],
            "`REDIS_CLUSTER_NODES` and `REDIS_SENTINEL_NODES` exclude each other",
        ),
        (
            &[sentinels, ("REDIS_URL", "redis+unix:///run/redis.sock")],
            "with `REDIS_SENTINEL_NODES`, `REDIS_URL` has to be a `redis://` or `rediss://` URL",
        ),
        (
            &[
                nodes,
                ("REDIS_URL", "redis+unix:///run/redis.sock"),
                ("QUEUE_PREFIX", "{cards}"),
            ],
            "`REDIS_CLUSTER_NODES` and its `REDIS_URL` have to be `redis://` or `rediss://` URLs",
        ),
        (
            &[
                ("REDIS_CLUSTER_NODES", "b:6379"),
                ("QUEUE_PREFIX", "{cards}"),
            ],
            "`REDIS_CLUSTER_NODES` and its `REDIS_URL` have to be `redis://` or `rediss://` URLs",
        ),
        (
            &[nodes],
            "on a Redis Cluster, `QUEUE_PREFIX` needs a part in braces, such as `{cards}`",
        ),
        (
            &[nodes, ("QUEUE_PREFIX", "{}cards")],
            "on a Redis Cluster, `QUEUE_PREFIX` needs a part in braces, such as `{{}cards}`",
        ),
        (
            &[("REDIS_TLS_CA", "/missing.pem")],
            "the certificate file `/missing.pem` can't be read",
        ),
        (
            &[("REDIS_TLS_CERT", "/missing.pem")],
            "`REDIS_TLS_CERT` and `REDIS_TLS_KEY` need each other",
        ),
        (
            &[("REDIS_TLS_KEY", "/missing.pem")],
            "`REDIS_TLS_CERT` and `REDIS_TLS_KEY` need each other",
        ),
    ];
    for (settings, expected) in cases {
        let required = [("REDIS_URL", "redis://a:6379"), ("QUEUE_PREFIX", "cards")];
        let app = Application::configure()
            .replace_env(Env::from_iter(required.iter().chain(*settings).copied()))
            .with_providers(|providers| {
                providers.add(ServiceProvider::new(|_, _| {}));
            })
            .create();
        let error = app.boot().await.unwrap_err();
        let error = error.downcast_ref::<Error>().unwrap();
        assert_eq!(&error.to_string(), expected);
    }
}

#[tokio::test]
async fn debug_output_hides_the_password_of_redis() {
    let url = "redis://:secret@cache:6379/2";
    let socket = "redis+unix:///run/redis.sock?pass=secret";
    let cases: &[&[(&str, &str)]] = &[
        &[("REDIS_URL", url), ("REDIS_CLUSTER_NODES", url)],
        &[("REDIS_URL", url), ("REDIS_SENTINEL_NODES", url)],
        &[("REDIS_URL", socket)],
        &[("REDIS_URL", "secret, which is no URL")],
    ];
    for settings in cases {
        let app = application_with(settings, "{password}", |_| {});
        let bullmq = app.resolve::<Bullmq>().await;
        let config = app
            .scope(async || {
                format!(
                    "{:?}",
                    laravel::config().section::<laravel_bullmq::Config>()
                )
            })
            .await;
        for text in [config, format!("{:?}", *bullmq)] {
            assert!(!text.contains("secret"), "{text}");
            assert!(text.contains("redis_timeout"), "{text}");
        }
    }
}

/// A crash between two runs leaves a schedule without its next job.
#[tokio::test]
async fn a_schedule_that_lost_its_next_run_gets_a_new_one() {
    let app = application("lost", |queues| {
        let midnight = Repeat::cron("0 0 * * *".parse().unwrap(), Tz::UTC);
        queues.schedule("nightly", Sweep {}, midnight);
    });
    start(&app).await;
    let queue = app.resolve::<Bullmq>().await.queue("sweep").await.unwrap();
    lose_the_next_run(&queue, "nightly").await;
    assert_eq!(queue.get_delayed_count().await.unwrap(), 0);
    start(&app).await;
    assert_eq!(queue.get_delayed_count().await.unwrap(), 1);
    stop(&app).await;
}

/// Version 2 stored the pattern as it was typed, and Node may store it in its own spelling.
#[tokio::test]
async fn a_schedule_in_another_spelling_is_not_written_again() {
    let configure = |pattern: &'static str| {
        move |queues: &mut Queues| {
            queues.schedule(
                "weekly",
                Sweep {},
                Repeat::cron(pattern.parse().unwrap(), Tz::UTC),
            );
        }
    };
    let app = application("spelling", configure("0 0 * * mon"));
    let queue = app.resolve::<Bullmq>().await.queue("sweep").await.unwrap();
    let typed = RepeatOptions {
        pattern: Some("0 0 * * mon".to_owned()),
        ..Default::default()
    };
    let options = bullmq::JobOptions {
        attempts: Some(1),
        ..Default::default()
    };
    queue
        .upsert_job_scheduler("weekly", typed, Some(Sweep::NAME), None, Some(options))
        .await
        .unwrap();
    let pattern = async || {
        let scheduler = queue.get_job_scheduler("weekly").await.unwrap();
        scheduler.unwrap().pattern.unwrap()
    };

    start(&app).await;
    assert_eq!(pattern().await, "0 0 * * mon");
    stop(&app).await;

    let changed = application("spelling", configure("0 0 * * 2"));
    start(&changed).await;
    assert_eq!(pattern().await, "0 0 * * 2");
    stop(&changed).await;
}

#[tokio::test]
async fn jobs_with_the_same_name_run_on_their_own_queues() {
    #[derive(Clone, Copy, strum::IntoStaticStr)]
    #[strum(serialize_all = "kebab-case")]
    enum Queue {
        Cards,
        Boards,
    }

    #[derive(Serialize, Deserialize)]
    struct Board(u32);

    impl Job for Board {
        const NAME: &'static str = "render";
        fn options() -> JobOptions {
            JobOptions::new().queue(Queue::Boards)
        }
        fn deduplication_id(&self) -> String {
            self.0.to_string()
        }
        #[expect(
            clippy::unused_async_trait_impl,
            reason = "this job has nothing to await"
        )]
        async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
            let job = format!("{} on {}", attempt.name(), attempt.queue());
            log("board-render", job, 0);
            Ok(())
        }
    }

    let mut cards = listen("card-render");
    let mut boards = listen("board-render");
    let app = application("same-name", |queues| {
        queues.job::<Render>().job::<Board>();
        queues.queue(Queue::Boards).global_concurrency(3);
    });
    app.scope(async || {
        render("card-render", 1, 2)
            .dispatch()
            .unique()
            .await
            .unwrap();
        Board(1).dispatch().unique().await.unwrap();
    })
    .await;
    let bullmq = app.resolve::<Bullmq>().await;
    for (queue, name) in [(Queue::Cards, "cards"), (Queue::Boards, "boards")] {
        let queue = bullmq.queue(queue).await.unwrap();
        assert_eq!(queue.name(), name);
        let waiting = queue.get_waiting(0, -1).await.unwrap();
        assert_eq!(waiting.len(), 1);
        assert_eq!(waiting[0].name(), "render");
        assert_eq!(
            queue
                .get_deduplication_job_id("render:1")
                .await
                .unwrap()
                .as_deref(),
            Some(waiting[0].id())
        );
    }
    start(&app).await;
    expect(&mut cards, "start 2").await;
    expect(&mut boards, "render on boards").await;
    let boards = bullmq.queue("boards").await.unwrap();
    assert_eq!(boards.get_global_concurrency().await.unwrap(), Some(3));
    stop(&app).await;
}

#[tokio::test]
async fn schedules_with_the_same_id_and_job_name_run_on_their_own_queues() {
    #[derive(strum::Display)]
    #[strum(serialize_all = "kebab-case")]
    enum Plan {
        Refresh,
    }

    #[derive(Serialize, Deserialize)]
    struct Group {}

    impl Job for Group {
        const NAME: &'static str = "render";
        fn options() -> JobOptions {
            JobOptions::new().queue("groups")
        }
        #[expect(
            clippy::unused_async_trait_impl,
            reason = "this job has nothing to await"
        )]
        async fn handle(self, _: &Attempt) -> laravel::Result<()> {
            log("scheduled-group", "group", 0);
            Ok(())
        }
    }

    let mut cards = listen("scheduled-card");
    let mut groups = listen("scheduled-group");
    let app = application("same-schedule", |queues| {
        queues.schedule(
            Plan::Refresh,
            render("scheduled-card", 1, 3),
            Repeat::every(2.seconds()),
        );
        queues.schedule(Plan::Refresh, Group {}, Repeat::every(2.seconds()));
    });
    start(&app).await;
    let bullmq = app.resolve::<Bullmq>().await;
    for name in ["cards", "groups"] {
        let queue = bullmq.queue(name).await.unwrap();
        let schedule = queue.get_job_scheduler("refresh").await.unwrap().unwrap();
        assert_eq!(schedule.name, "render");
    }
    expect(&mut cards, "start 3").await;
    expect(&mut groups, "group").await;
    stop(&app).await;
}

#[derive(Serialize, Deserialize)]
struct Impostor {}

impl Job for Impostor {
    const NAME: &'static str = "render";
    fn options() -> JobOptions {
        JobOptions::new().queue("cards")
    }
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "this job has nothing to await"
    )]
    async fn handle(self, _: &Attempt) -> laravel::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_dispatch_says_what_it_fails_with() {
    let bare = Application::configure().create();
    bare.scope(async || {
        let missing = render("bare", 1, 1).dispatch().await.unwrap_err();
        assert!(matches!(missing, Error::Container(_)), "{missing:?}");
    })
    .await;

    let app = application("impostor", |queues| {
        queues.job::<Render>();
    });
    app.scope(async || {
        let refused = Impostor {}.dispatch().await.unwrap_err();
        assert!(
            matches!(
                refused,
                Error::UnknownJob {
                    queue: "cards",
                    job: "render"
                }
            ),
            "{refused:?}"
        );
        let bullmq = laravel::resolve::<Bullmq>().await.unwrap();
        let unknown = bullmq.queue("boards").await.err().unwrap();
        assert!(
            matches!(unknown, Error::UnknownQueue("boards")),
            "{unknown:?}"
        );
    })
    .await;
}

/// The work of a job in a flow, which logs when it starts and ends, and what its ignored children failed with.
#[derive(Serialize, Deserialize)]
struct Step {
    test: String,
    name: String,
    ms: u64,
    fails: bool,
}

impl Step {
    async fn run(self, attempt: &Attempt) -> laravel::Result<()> {
        log(&self.test, format!("start {}", self.name), attempt.number());
        for failure in attempt
            .job()
            .get_ignored_children_failures()
            .await?
            .values()
        {
            log(&self.test, format!("ignored {failure}"), 0);
        }
        sleep(Duration::from_millis(self.ms)).await;
        if self.fails {
            return Err(laravel::Error::msg(format!("{} is down", self.name)));
        }
        log(&self.test, format!("end {}", self.name), attempt.number());
        Ok(())
    }
}

fn step(test: &str, name: &str) -> Step {
    Step {
        test: test.into(),
        name: name.into(),
        ms: 0,
        fails: false,
    }
}

#[derive(Serialize, Deserialize)]
struct Top(Step);

impl Job for Top {
    const NAME: &'static str = "top";
    fn options() -> JobOptions {
        JobOptions::new().queue("top")
    }
    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        self.0.run(attempt).await
    }
}

#[derive(Serialize, Deserialize)]
struct Middle(Step);

impl Job for Middle {
    const NAME: &'static str = "middle";
    fn options() -> JobOptions {
        JobOptions::new().queue("middle").tries(3)
    }
    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        self.0.run(attempt).await
    }
}

#[derive(Serialize, Deserialize)]
struct Leaf(Step);

impl Job for Leaf {
    const NAME: &'static str = "leaf";
    fn options() -> JobOptions {
        JobOptions::new()
            .queue("leaves")
            .tries(2)
            .exponential_backoff(100.milliseconds())
    }
    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        self.0.run(attempt).await
    }
}

fn flows(queues: &mut Queues) {
    queues.job::<Top>().job::<Middle>().job::<Leaf>();
    queues.queue("leaves").concurrency(5);
}

#[tokio::test]
async fn a_flow_runs_every_child_before_its_parent() {
    let test = "flow-order";
    let mut entries = listen(test);
    let app = application(test, flows);
    start(&app).await;
    let leaf = |name| {
        Leaf(Step {
            ms: 200,
            ..step(test, name)
        })
        .dispatch()
    };
    app.scope(async || {
        Top(step(test, "top"))
            .dispatch()
            .after(
                Middle(step(test, "middle"))
                    .dispatch()
                    .after(leaf("a"))
                    .after(leaf("b")),
            )
            .after(leaf("c"))
            .await
            .unwrap();
    })
    .await;
    let mut seen = Vec::new();
    for _ in 0..10 {
        seen.push(next(&mut entries).await.0);
    }
    let at = |what: String| seen.iter().position(|entry| *entry == what).unwrap();
    for (child, parent) in [
        ("a", "middle"),
        ("b", "middle"),
        ("middle", "top"),
        ("c", "top"),
    ] {
        assert!(
            at(format!("end {child}")) < at(format!("start {parent}")),
            "{seen:?}"
        );
    }
    assert!(
        at("start a".into()) < at("end b".into()) && at("start b".into()) < at("end a".into()),
        "{seen:?}"
    );
    stop(&app).await;
}

#[tokio::test]
async fn a_child_that_fails_for_good_fails_its_parents_without_running_them() {
    let test = "flow-failure";
    let mut entries = listen(test);
    let app = application(test, flows);
    start(&app).await;
    app.scope(async || {
        let bad = Leaf(Step {
            fails: true,
            ..step(test, "bad")
        });
        let slow = Leaf(Step {
            ms: 600,
            ..step(test, "slow")
        });
        Top(step(test, "top"))
            .dispatch()
            .after(
                Middle(step(test, "middle"))
                    .dispatch()
                    .after(bad.dispatch()),
            )
            .after(slow.dispatch())
            .await
            .unwrap();
    })
    .await;
    settle(&app, "top", [0, 1, 0, 0]).await;
    settle(&app, "middle", [0, 1, 0, 0]).await;
    settle(&app, "leaves", [1, 1, 0, 0]).await;
    for queue in ["top", "middle"] {
        let queue = app.resolve::<Bullmq>().await.queue(queue).await.unwrap();
        let failed = queue.get_failed(0, 0).await.unwrap();
        let reason = failed[0].failed_reason();
        assert!(
            reason.starts_with("child ") && reason.ends_with(" failed"),
            "{reason}"
        );
    }
    let mut seen = Vec::new();
    while let Ok(entry) = entries.try_recv() {
        seen.push(entry.0);
    }
    seen.sort();
    assert_eq!(seen, ["end slow", "start bad", "start bad", "start slow"]);
    stop(&app).await;
}

#[tokio::test]
async fn an_ignored_child_that_fails_for_good_lets_its_parent_run() {
    let test = "flow-ignored";
    let mut entries = listen(test);
    let app = application(test, flows);
    start(&app).await;
    app.scope(async || {
        let bad = Leaf(Step {
            fails: true,
            ..step(test, "bad")
        });
        Top(step(test, "top"))
            .dispatch()
            .after_any(bad.dispatch())
            .after(Leaf(step(test, "good")).dispatch())
            .await
            .unwrap();
    })
    .await;
    let mut seen = Vec::new();
    for _ in 0..7 {
        seen.push(next(&mut entries).await.0);
    }
    assert_eq!(
        seen[4..],
        ["start top", "ignored bad is down", "end top"],
        "{seen:?}"
    );
    stop(&app).await;
}

#[tokio::test]
async fn each_job_of_a_flow_is_stored_with_its_own_retries_and_the_configured_retention() {
    let test = "flow-options";
    let url = redis();
    let settings = [
        ("REDIS_URL", url.as_str()),
        ("QUEUE_RETENTION_COMPLETED", "2h"),
        ("QUEUE_RETENTION_FAILED", "3h"),
    ];
    let app = application_with(&settings, test, flows);
    app.scope(async || {
        Top(step(test, "top"))
            .dispatch()
            .after(
                Middle(step(test, "middle"))
                    .dispatch()
                    .after(Leaf(step(test, "leaf")).dispatch()),
            )
            .await
            .unwrap();
        let bullmq = laravel::resolve::<Bullmq>().await.unwrap();
        let top = bullmq.queue("top").await.unwrap();
        let middle = bullmq.queue("middle").await.unwrap();
        let leaves = bullmq.queue("leaves").await.unwrap();
        let jobs = [
            (top.get_waiting_children(0, -1).await.unwrap(), 1),
            (middle.get_waiting_children(0, -1).await.unwrap(), 3),
            (leaves.get_waiting(0, -1).await.unwrap(), 2),
        ];
        for (jobs, tries) in &jobs {
            let options = jobs[0].opts();
            assert_eq!(options.attempts, Some(*tries));
            assert!(
                matches!(
                    (&options.remove_on_complete, &options.remove_on_fail),
                    (
                        Some(RemoveOnFinish::Options(KeepJobs {
                            age: Some(7200),
                            ..
                        })),
                        Some(RemoveOnFinish::Options(KeepJobs {
                            age: Some(10800),
                            ..
                        }))
                    )
                ),
                "{options:?}"
            );
        }
        assert!(jobs[0].0[0].opts().backoff.is_none());
        assert!(matches!(
            jobs[2].0[0].opts().backoff,
            Some(BackoffStrategy::Exponential(100))
        ));
    })
    .await;
}

#[tokio::test]
async fn a_flow_with_a_job_that_a_dispatch_refuses_stores_nothing() {
    static TRIES: AtomicU32 = AtomicU32::new(1);

    #[derive(Serialize, Deserialize)]
    struct Untried {}

    impl Job for Untried {
        const NAME: &'static str = "untried";
        fn options() -> JobOptions {
            JobOptions::new().tries(TRIES.load(Ordering::SeqCst))
        }
        #[expect(
            clippy::unused_async_trait_impl,
            reason = "this job has nothing to await"
        )]
        async fn handle(self, _: &Attempt) -> laravel::Result<()> {
            Ok(())
        }
    }

    fn around<J: Job>(test: &str, child: PendingDispatch<J>) -> PendingDispatch<Top> {
        Top(step(test, "top"))
            .dispatch()
            .after(Leaf(step(test, "sibling")).dispatch())
            .after(Middle(step(test, "middle")).dispatch().after(child))
    }

    let test = "flow-refused";
    let app = application(test, |queues| {
        flows(queues);
        queues.job::<Untried>().job::<Unstorable>();
    });
    app.resolve::<Bullmq>().await;
    TRIES.store(0, Ordering::SeqCst);
    let mut connection = redis::Client::open(redis())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let pattern = format!("{test}-{}:*", std::process::id());
    app.scope(async || {
        let unknown = around(test, Impostor {}.dispatch()).await.unwrap_err();
        assert!(
            matches!(
                unknown,
                Error::UnknownJob {
                    queue: "cards",
                    job: "render"
                }
            ),
            "{unknown:?}"
        );
        let untried = around(test, Untried {}.dispatch()).await.unwrap_err();
        assert!(
            matches!(
                untried,
                Error::NoTries {
                    queue: "default",
                    job: "untried"
                }
            ),
            "{untried:?}"
        );
        let unstorable = Unstorable([((1, 2), 3)].into()).dispatch();
        let unstorable = around(test, unstorable).await.unwrap_err();
        assert!(
            matches!(
                unstorable,
                Error::UnserializableJob {
                    queue: "default",
                    job: "unstorable",
                    ..
                }
            ),
            "{unstorable:?}"
        );
        let keys: Vec<String> = connection.keys(&pattern).await.unwrap();
        assert!(keys.is_empty(), "{keys:?}");

        around(test, Leaf(step(test, "leaf")).dispatch())
            .await
            .unwrap();
        let keys: Vec<String> = connection.keys(&pattern).await.unwrap();
        assert_ne!(keys, Vec::<String>::new());
    })
    .await;
}

#[tokio::test]
async fn a_flow_drops_no_duplicate_and_only_a_delay_holds_its_jobs_back() {
    let test = "flow-duplicates";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        flows(queues);
        queues.job::<Render>();
    });
    start(&app).await;
    let began = Instant::now();
    app.scope(async || {
        for _ in 0..2 {
            // `Render` debounces in its own options.
            Top(step(test, "top"))
                .dispatch()
                .throttle_for(5.seconds())
                .after(Leaf(step(test, "leaf")).dispatch().unique())
                .after(render(test, 1, 1).dispatch())
                .await
                .unwrap();
        }
    })
    .await;
    let rendered = loop {
        let entry = next(&mut entries).await;
        if entry.0 == "start 1" {
            break entry.2;
        }
    };
    assert!(rendered - began < Duration::from_millis(400));
    for queue in ["top", "leaves", "cards"] {
        settle(&app, queue, [2, 0, 0, 0]).await;
    }
    assert!(began.elapsed() < Duration::from_secs(4));
    while entries.try_recv().is_ok() {}

    let began = Instant::now();
    app.scope(async || {
        Top(step(test, "parent"))
            .dispatch()
            .delay(800.milliseconds())
            .after(
                Leaf(step(test, "child"))
                    .dispatch()
                    .delay(800.milliseconds()),
            )
            .await
            .unwrap();
    })
    .await;
    let started = next(&mut entries).await;
    assert_eq!(started.0, "start child");
    assert!(started.2 - began >= Duration::from_millis(780));
    let ended = next(&mut entries).await;
    assert_eq!(ended.0, "end child");
    let parent = next(&mut entries).await;
    assert_eq!(parent.0, "start parent");
    assert!(parent.2 - ended.2 >= Duration::from_millis(780));
    expect(&mut entries, "end parent").await;
    stop(&app).await;
}

#[tokio::test]
async fn a_flow_gives_up_when_redis_hangs() {
    let test = "flow-hang";
    let url = proxy(Fault::Hang {
        text: "",
        hangs: Arc::new(AtomicBool::new(true)),
        pause: Duration::from_secs(2),
    })
    .await;
    let settings = [("REDIS_URL", url.as_str()), ("QUEUE_REDIS_TIMEOUT", "1s")];
    let app = application_with(&settings, test, flows);
    app.scope(async || {
        let flow = Top(step(test, "top"))
            .dispatch()
            .after(Leaf(step(test, "leaf")).dispatch());
        let error = timeout(Duration::from_millis(1800), flow)
            .await
            .expect("the limit of the settings holds")
            .unwrap_err();
        assert!(
            matches!(
                error,
                Error::Timeout {
                    operation: Operation::DispatchJob {
                        queue: "top",
                        job: "top"
                    },
                    ..
                }
            ),
            "{error:?}"
        );
    })
    .await;
}

/// What a [`Task`] does after it logged its start.
#[derive(Clone, Copy, Serialize, Deserialize)]
enum Act {
    Finish,
    Sleep,
    Error,
    Fail,
    FailAndError,
    ReleaseAndFail,
    Release,
    ReleaseAndComplete,
    LimitQueue,
    Unschedule,
    Report,
}

#[derive(Serialize, Deserialize)]
struct Task {
    test: String,
    name: String,
    act: Act,
}

impl Job for Task {
    const NAME: &'static str = "task";
    fn options() -> JobOptions {
        JobOptions::new()
            .queue("tasks")
            .tries(4)
            .backoff([100.milliseconds(), 700.milliseconds()])
    }
    fn deduplication_id(&self) -> String {
        self.name.clone()
    }
    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        log(&self.test, &self.name, attempt.number());
        match self.act {
            Act::Finish => {}
            Act::Sleep => sleep(Duration::from_millis(700)).await,
            Act::Error => return Err(laravel::Error::msg("down")),
            Act::Fail => attempt.fail(laravel::Error::msg("refused")),
            Act::FailAndError => {
                attempt.fail(laravel::Error::msg("refused"));
                return Err(laravel::Error::msg("down"));
            }
            Act::ReleaseAndFail => {
                attempt.release(0.seconds());
                attempt.fail(laravel::Error::msg("refused"));
            }
            Act::Release => attempt.release(0.seconds()),
            Act::ReleaseAndComplete => {
                attempt.release(0.seconds());
                attempt.complete_with("done")?;
            }
            Act::LimitQueue => {
                if attempt.job().attempts_started() == 1 {
                    attempt.rate_limit(1.seconds()).await?;
                }
            }
            Act::Unschedule => {
                let bullmq = laravel::resolve::<Bullmq>().await?;
                bullmq.unschedule("tasks", &self.name).await?;
            }
            Act::Report => {
                attempt.log("began").await?;
                attempt.progress(50).await?;
                attempt.log("ended").await?;
                attempt.complete_with("done")?;
            }
        }
        Ok(())
    }
}

fn task(test: &str, name: &str, act: Act) -> Task {
    Task {
        test: test.into(),
        name: name.into(),
        act,
    }
}

fn tasks(queues: &mut Queues) {
    queues.job::<Task>();
}

#[tokio::test]
async fn a_backoff_waits_through_its_list_and_repeats_the_last_delay() {
    let test = "backoff-list";
    let mut entries = listen(test);
    let app = application(test, tasks);
    start(&app).await;
    app.scope(async || task(test, "bad", Act::Error).dispatch().await.unwrap())
        .await;
    let mut runs = Vec::new();
    for number in 1..=4 {
        let run = next(&mut entries).await;
        assert_eq!(run.1, number);
        runs.push(run.2);
    }
    let gaps: Vec<_> = runs
        .windows(2)
        .map(|pair| (pair[1] - pair[0]).as_millis())
        .collect();
    assert!(
        (80..600).contains(&gaps[0]) && gaps[1] >= 680 && gaps[2] >= 680 && gaps[2] < 1300,
        "{gaps:?}"
    );
    settle(&app, "tasks", [0, 1, 0, 0]).await;
    stop(&app).await;
}

#[tokio::test]
async fn a_job_that_fails_itself_is_not_tried_again() {
    let test = "fail";
    let mut entries = listen(test);
    let app = application(test, tasks);
    start(&app).await;
    let acts = [Act::Fail, Act::FailAndError, Act::ReleaseAndFail];
    app.scope(async || {
        for act in acts {
            task(test, "refused", act).dispatch().await.unwrap();
        }
    })
    .await;
    settle(&app, "tasks", [0, 3, 0, 0]).await;
    for _ in acts {
        assert_eq!(next(&mut entries).await.1, 1);
    }
    let queue = app.resolve::<Bullmq>().await.queue("tasks").await.unwrap();
    for failed in queue.get_failed(0, -1).await.unwrap() {
        assert_eq!(failed.failed_reason(), "refused");
    }
    app.scope(async || {
        task(test, "done", Act::ReleaseAndComplete)
            .dispatch()
            .await
            .unwrap();
    })
    .await;
    settle(&app, "tasks", [1, 3, 0, 0]).await;
    stop(&app).await;
    expect(&mut entries, "done").await;
    assert!(entries.try_recv().is_err());
}

#[tokio::test]
async fn a_paused_queue_keeps_its_jobs_and_runs_them_in_their_order_after_it() {
    let test = "order";
    let mut entries = listen(test);
    let app = application(test, tasks);
    let bullmq = app.resolve::<Bullmq>().await;
    start(&app).await;
    bullmq.pause("tasks").await.unwrap();
    assert!(bullmq.is_paused("tasks").await.unwrap());
    app.scope(async || {
        let dispatch = |name| task(test, name, Act::Finish).dispatch();
        dispatch("less urgent").priority(5).await.unwrap();
        dispatch("urgent").priority(1).await.unwrap();
        dispatch("first").await.unwrap();
        dispatch("second").priority(0).await.unwrap();
        dispatch("last").lifo().await.unwrap();
        dispatch("later").delay(1.hours()).await.unwrap();
    })
    .await;
    sleep(Duration::from_millis(500)).await;
    assert!(entries.try_recv().is_err());
    let sizes = bullmq.sizes("tasks").await.unwrap();
    assert_eq!((sizes.pending, sizes.delayed, sizes.reserved), (5, 1, 0));

    bullmq.resume("tasks").await.unwrap();
    assert!(!bullmq.is_paused("tasks").await.unwrap());
    for name in ["last", "first", "second", "urgent", "less urgent"] {
        expect(&mut entries, name).await;
    }
    stop(&app).await;
}

#[tokio::test]
async fn once_per_drops_duplicates_for_its_window_also_after_the_first_finished() {
    let test = "once-per";
    let mut entries = listen(test);
    let app = application(test, tasks);
    start(&app).await;
    app.scope(async || {
        let dispatch = async |name, window: Duration| {
            let window = i64::try_from(window.as_millis()).unwrap().milliseconds();
            let sent = task(test, name, Act::Finish).dispatch().once_per(window);
            sent.await.unwrap();
        };
        let window = Duration::from_millis(1500);
        let began = Instant::now();
        dispatch("a", window).await;
        expect(&mut entries, "a").await;
        settle(&app, "tasks", [1, 0, 0, 0]).await;
        dispatch("a", window).await;
        dispatch("b", window).await;
        expect(&mut entries, "b").await;
        sleep((window + Duration::from_millis(200)).saturating_sub(began.elapsed())).await;
        dispatch("a", window).await;
        expect(&mut entries, "a").await;

        dispatch("c", Duration::ZERO).await;
        dispatch("c", Duration::ZERO).await;
        expect(&mut entries, "c").await;
        expect(&mut entries, "c").await;
    })
    .await;
    settle(&app, "tasks", [5, 0, 0, 0]).await;
    stop(&app).await;
    assert!(entries.try_recv().is_err());
}

#[tokio::test]
async fn a_job_is_removed_by_its_id_unless_it_runs() {
    let test = "job-id";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        queues.job::<Task>();
        flows(queues);
    });
    let bullmq = app.resolve::<Bullmq>().await;
    start(&app).await;
    app.scope(async || {
        let child = Leaf(step(test, "child")).dispatch().delay(1.hours());
        let parent = Top(step(test, "parent")).dispatch().id("flow-a");
        parent.after(child).await.unwrap();
        assert_eq!(bullmq.sizes("top").await.unwrap().waiting_children, 1);
        assert!(bullmq.remove("top", "flow-a").await.unwrap());
        assert_eq!(bullmq.sizes("top").await.unwrap().waiting_children, 0);
        assert_eq!(bullmq.sizes("leaves").await.unwrap().delayed, 0);

        for _ in 0..2 {
            let reminder = task(test, "reminder", Act::Finish).dispatch();
            reminder.delay(1.hours()).id("reminder-a").await.unwrap();
        }
        assert_eq!(bullmq.sizes("tasks").await.unwrap().delayed, 1);
        assert!(bullmq.remove("tasks", "reminder-a").await.unwrap());
        assert_eq!(bullmq.sizes("tasks").await.unwrap().delayed, 0);

        let running = task(test, "running", Act::Sleep).dispatch();
        running.id("running-a").await.unwrap();
        expect(&mut entries, "running").await;
        assert!(!bullmq.remove("tasks", "running-a").await.unwrap());
        settle(&app, "tasks", [1, 0, 0, 0]).await;

        let dispatch = |id: &str| task(test, "refused", Act::Finish).dispatch().id(id);
        let refused = dispatch("7").await;
        assert!(matches!(refused, Err(Error::Bullmq(_))), "{refused:?}");
        for id in ["meta", "a:b"] {
            let refused = dispatch(id).await;
            assert!(
                matches!(refused, Err(Error::ReservedId { .. })),
                "{refused:?}"
            );
            let flow = Top(step(test, "parent")).dispatch().after(dispatch(id));
            let refused = flow.await;
            assert!(
                matches!(refused, Err(Error::ReservedId { .. })),
                "{refused:?}"
            );
        }
        bullmq.pause("tasks").await.unwrap();
        for id in ["meta", "delayed", "id"] {
            assert!(bullmq.find("tasks", id).await.unwrap().is_none());
            assert!(!bullmq.prioritize("tasks", id, 1).await.unwrap());
            bullmq.remove("tasks", id).await.unwrap();
        }
        assert!(bullmq.is_paused("tasks").await.unwrap());
    })
    .await;
    stop(&app).await;
}

#[tokio::test]
async fn a_bulk_dispatch_runs_every_job_by_its_rule_for_duplicates() {
    let test = "bulk";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        queues.job::<Task>().job::<Render>();
        queues.queue("cards").concurrency(5);
    });
    app.scope(async || {
        bulk(["a", "b", "c"].map(|name| task(test, name, Act::Finish)))
            .await
            .unwrap();
        bulk([(1, 1), (1, 2), (2, 3)].map(|(card, version)| render(test, card, version)))
            .await
            .unwrap();
        bulk(Vec::<Render>::new()).await.unwrap();
        let unknown = bulk([Sweep {}]).await.unwrap_err();
        assert!(
            matches!(unknown, Error::UnknownJob { queue: "sweep", .. }),
            "{unknown:?}"
        );
    })
    .await;
    start(&app).await;
    settle(&app, "tasks", [3, 0, 0, 0]).await;
    settle(&app, "cards", [2, 0, 0, 0]).await;
    stop(&app).await;
    let mut seen = Vec::new();
    while let Ok(entry) = entries.try_recv() {
        seen.push(entry.0);
    }
    seen.sort();
    assert_eq!(
        seen,
        ["a", "b", "c", "end 2", "end 3", "start 2", "start 3"]
    );
}

#[tokio::test]
async fn a_parent_reads_the_results_and_the_errors_of_its_children() {
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Size {
        bytes: u64,
    }

    #[derive(Serialize, Deserialize)]
    struct Measure(Option<u64>);

    impl Job for Measure {
        const NAME: &'static str = "measure";
        #[expect(
            clippy::unused_async_trait_impl,
            reason = "this job has nothing to await"
        )]
        async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
            match self.0 {
                Some(0) => Err(laravel::Error::msg("empty")),
                Some(bytes) => Ok(attempt.complete_with(Size { bytes })?),
                None => Ok(()),
            }
        }
    }

    #[derive(Serialize, Deserialize)]
    struct Total {
        test: String,
    }

    impl Job for Total {
        const NAME: &'static str = "total";
        async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
            let sizes = attempt.child_results::<Size>().await?;
            assert_eq!(sizes.len(), 2);
            let bytes: u64 = sizes.iter().map(|size| size.bytes).sum();
            log(&self.test, bytes.to_string(), 0);
            log(&self.test, attempt.child_failures().await?.join(","), 0);
            let unreadable = attempt.child_results::<String>().await.unwrap_err();
            log(&self.test, unreadable.to_string(), 0);
            let unstorable = HashMap::from([((1, 2), 3)]);
            let refused = attempt.complete_with(unstorable).unwrap_err();
            log(&self.test, refused.to_string(), 0);

            Ok(())
        }
    }

    let test = "results";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        queues.job::<Measure>().job::<Total>();
    });
    start(&app).await;
    app.scope(async || {
        Total { test: test.into() }
            .dispatch()
            .after(Measure(Some(3)).dispatch())
            .after(Measure(Some(4)).dispatch())
            .after(Measure(None).dispatch())
            .after_any(Measure(Some(0)).dispatch())
            .await
            .unwrap();
    })
    .await;
    for text in [
        "7",
        "empty",
        "a child's result can't be read by the job `total` on the queue `default`",
        "a value of the job `total` on the queue `default` can't be stored as JSON",
    ] {
        expect(&mut entries, text).await;
    }
    settle(&app, "default", [4, 1, 0, 0]).await;
    stop(&app).await;
}

#[tokio::test]
async fn a_job_saves_its_progress_and_continues_from_its_updated_data() {
    #[derive(Serialize, Deserialize)]
    struct Import {
        test: String,
        row: u32,
    }

    impl Job for Import {
        const NAME: &'static str = "import";
        fn options() -> JobOptions {
            JobOptions::new().tries(2)
        }
        async fn handle(mut self, attempt: &Attempt) -> laravel::Result<()> {
            log(&self.test, self.row.to_string(), attempt.number());
            if self.row == 0 {
                self.row = 40;
                attempt.update(&self).await?;
                let other = attempt.update(&render(&self.test, 1, 1)).await;
                assert!(matches!(other, Err(Error::OtherJob { .. })), "{other:?}");
                attempt.progress(40).await?;
                attempt.log("Read 40 rows.").await?;
                return Err(laravel::Error::msg("down"));
            }
            attempt.log("Read the rest.").await?;
            Ok(())
        }
    }

    async fn progress(events: &QueueEvents) -> (String, serde_json::Value) {
        loop {
            let entry = events.next_event().await.unwrap();
            if let QueueEvent::Progress { job_id, data } = entry.event {
                return (job_id, data);
            }
        }
    }

    let test = "import";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        queues.job::<Import>();
    });
    let bullmq = app.resolve::<Bullmq>().await;
    let unknown = bullmq.events("boards").await.err().unwrap();
    assert!(matches!(unknown, Error::UnknownQueue("boards")));
    let events = bullmq.events("default").await.unwrap();
    sleep(Duration::from_millis(300)).await;
    start(&app).await;
    app.scope(async || {
        let test = test.into();
        let import = Import { test, row: 0 }.dispatch();
        import.id("import-a").await.unwrap();
    })
    .await;
    for run in [("0", 1), ("40", 2)] {
        let entry = next(&mut entries).await;
        assert_eq!((entry.0.as_str(), entry.1), run);
    }
    let reported = timeout(Duration::from_secs(5), progress(&events)).await;
    assert_eq!(reported.unwrap(), ("import-a".into(), 40.into()));
    events.close().await;
    settle(&app, "default", [1, 0, 0, 0]).await;

    let queue = bullmq.queue("default").await.unwrap();
    let job = queue.get_job("import-a").await.unwrap().unwrap();
    let kept = match job.progress() {
        JobProgress::Number(number) => *number,
        JobProgress::Object(value) => value.as_f64().unwrap(),
    };
    assert!((kept - 40.0).abs() < f64::EPSILON);
    let redis = redis::Client::open(redis()).unwrap();
    let mut redis = redis.get_multiplexed_async_connection().await.unwrap();
    let key = format!("{}:logs", queue.keys().job_key("import-a"));
    let lines: Vec<String> = redis.lrange(key, 0, -1).await.unwrap();
    assert_eq!(lines, ["Read 40 rows.", "Read the rest."]);
    stop(&app).await;
}

#[tokio::test]
async fn a_job_holds_back_its_queue_without_using_up_a_try() {
    let test = "hold-back";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        queues.job::<Task>();
        queues.queue("tasks").rate_limit(100, 1.seconds());
    });
    start(&app).await;
    app.scope(async || {
        let limits = task(test, "limits", Act::LimitQueue).dispatch();
        limits.await.unwrap();
        let limited = next(&mut entries).await;
        assert_eq!(limited.0, "limits");
        sleep(Duration::from_millis(200)).await;
        task(test, "other", Act::Finish).dispatch().await.unwrap();
        let mut seen = Vec::new();
        for _ in 0..2 {
            let run = next(&mut entries).await;
            let waited = (run.2 - limited.2).as_millis();
            assert!((950..4000).contains(&waited), "{waited}");
            seen.push((run.0, run.1));
        }
        seen.sort();
        assert_eq!(seen, [("limits".into(), 1), ("other".into(), 1)]);
    })
    .await;
    settle(&app, "tasks", [2, 0, 0, 0]).await;
    stop(&app).await;

    let app = application("hold-back-unlimited", tasks);
    start(&app).await;
    app.scope(async || {
        let limits = task(test, "limits", Act::LimitQueue).dispatch();
        limits.await.unwrap();
    })
    .await;
    // The second run doesn't ask again, so the job ends well.
    settle(&app, "tasks", [1, 0, 0, 0]).await;
    let queue = app.resolve::<Bullmq>().await.queue("tasks").await.unwrap();
    assert_eq!(
        queue.get_completed(0, 0).await.unwrap()[0].attempts_made(),
        2
    );
    stop(&app).await;
}

#[tokio::test]
async fn failed_jobs_run_again_with_all_of_their_tries() {
    let test = "retry-failed";
    let mut entries = listen(test);
    let app = application(test, tasks);
    let bullmq = app.resolve::<Bullmq>().await;
    start(&app).await;
    app.scope(async || task(test, "bad", Act::Error).dispatch().await.unwrap())
        .await;
    for tries in [0, 1] {
        for number in 1..=4 {
            assert_eq!(next(&mut entries).await.1, number);
        }
        settle(&app, "tasks", [0, 1, 0, 0]).await;
        if tries == 0 {
            assert_eq!(bullmq.sizes("tasks").await.unwrap().failed, 1);
            assert_eq!(bullmq.retry_failed("tasks").await.unwrap(), 1);
        }
    }
    stop(&app).await;
    assert_eq!(
        bullmq.retry_failed("cards").await.unwrap_err().to_string(),
        "the queue `cards` isn't registered"
    );
}

#[tokio::test]
async fn clearing_a_queue_leaves_its_schedules() {
    let test = "clear";
    let _entries = listen(test);
    let app = application(test, |queues| {
        let hourly = Repeat::every(1.hours());
        queues.schedule("hourly", task(test, "hourly", Act::Finish), hourly);
    });
    let bullmq = app.resolve::<Bullmq>().await;
    start(&app).await;
    stop(&app).await;
    app.scope(async || {
        let dispatch = |name| task(test, name, Act::Finish).dispatch();
        dispatch("pending").await.unwrap();
        dispatch("urgent").priority(1).await.unwrap();
        dispatch("later").delay(1.hours()).await.unwrap();
    })
    .await;
    let sizes = bullmq.sizes("tasks").await.unwrap();
    assert_eq!((sizes.pending, sizes.delayed), (2, 2));
    bullmq.clear("tasks").await.unwrap();
    let sizes = bullmq.sizes("tasks").await.unwrap();
    assert_eq!((sizes.pending, sizes.delayed), (0, 1));

    app.scope(async || {
        let pending = task(test, "pending", Act::Finish).dispatch();
        pending.id("pending").await.unwrap();
    })
    .await;
    let queue = bullmq.queue("tasks").await.unwrap();
    let due = queue.get_delayed(0, -1).await.unwrap().remove(0);
    due.promote().await.unwrap();
    bullmq.clear("tasks").await.unwrap();
    let left = page(&bullmq, JobState::Pending, 0..10).await;
    assert_eq!(left, [due.id()], "the due run of the schedule");
    assert!(bullmq.find("tasks", "pending").await.unwrap().is_none());

    bullmq.unschedule("tasks", "hourly").await.unwrap();
    assert_eq!(bullmq.state("tasks", due.id()).await.unwrap(), None);
}

#[tokio::test]
async fn a_queue_limits_the_starts_of_a_job_and_how_long_it_keeps_finished_ones() {
    let test = "starts";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        queues.job::<Task>().job::<Middle>();
        queues
            .queue("tasks")
            .max_starts(3)
            .keep_completed_for(0.seconds());
        queues.queue("middle").keep_failed_for(0.seconds());
    });
    start(&app).await;
    app.scope(async || {
        task(test, "loop", Act::Release).dispatch().await.unwrap();
        for _ in 0..3 {
            expect(&mut entries, "loop").await;
        }
        settle(&app, "tasks", [0, 1, 0, 0]).await;

        task(test, "done", Act::Finish).dispatch().await.unwrap();
        expect(&mut entries, "done").await;
        settle(&app, "tasks", [0, 1, 0, 0]).await;

        Middle(step(test, "good")).dispatch().await.unwrap();
        let bad = Step {
            fails: true,
            ..step(test, "bad")
        };
        Middle(bad).dispatch().await.unwrap();
    })
    .await;
    for what in [
        "start good",
        "end good",
        "start bad",
        "start bad",
        "start bad",
    ] {
        expect(&mut entries, what).await;
    }
    settle(&app, "middle", [1, 0, 0, 0]).await;
    stop(&app).await;
    assert!(entries.try_recv().is_err());
}

#[tokio::test]
async fn a_queue_limits_how_often_a_job_may_lose_its_process() {
    for (test, stalls, expected) in [
        ("no-stall", 0, [0, 1, 0, 0]),
        ("one-stall", 1, [1, 0, 0, 0]),
    ] {
        let mut entries = listen(test);
        let app = application(test, move |queues| {
            queues.job::<Task>();
            queues
                .queue("tasks")
                .lock_for(1.seconds())
                .max_stalls(stalls);
        });
        app.scope(async || {
            task(test, "lost", Act::Finish).dispatch().await.unwrap();
        })
        .await;
        let options = bullmq::WorkerOptions {
            connection: bullmq::options::RedisConnectionOptions::new().url(redis()),
            prefix: format!("{test}-{}", std::process::id()),
            lock_duration: 1000,
            autorun: false,
            ..Default::default()
        };
        let crashed = bullmq::Worker::with_options(
            "tasks",
            async |_: bullmq::Job, _| Ok(serde_json::Value::Null),
            options,
        )
        .await
        .unwrap();
        assert!(crashed.get_next_job("crashed").await.unwrap().is_some());

        start(&app).await;
        settle(&app, "tasks", expected).await;
        stop(&app).await;
        assert_eq!(entries.try_recv().is_ok(), stalls == 1);
    }
}

#[tokio::test]
async fn a_running_application_adds_a_schedule_that_its_job_ends() {
    let test = "runtime-schedule";
    let mut entries = listen(test);
    let app = application(test, tasks);
    let bullmq = app.resolve::<Bullmq>().await;
    start(&app).await;
    let next_run = async |id: &str| {
        let queue = bullmq.queue("tasks").await.unwrap();
        let scheduler = queue.get_job_scheduler(id).await.unwrap();
        scheduler.map(|scheduler| scheduler.next.unwrap())
    };
    let hourly = async |repeat| {
        let job = task(test, "hourly", Act::Finish);
        bullmq.schedule("hourly", job, repeat).await
    };
    hourly(Repeat::every(1.hours())).await.unwrap();
    let planned = next_run("hourly").await;
    assert!(planned.is_some());
    sleep(Duration::from_millis(50)).await;
    hourly(Repeat::every(1.hours())).await.unwrap();
    assert_eq!(next_run("hourly").await, planned);
    hourly(Repeat::every(2.hours())).await.unwrap();
    assert_ne!(next_run("hourly").await, planned);
    bullmq.unschedule("tasks", "hourly").await.unwrap();
    assert_eq!(next_run("hourly").await, None);
    let refused = hourly(Repeat::every(0.seconds())).await.unwrap_err();
    assert!(matches!(refused, Error::ZeroInterval { .. }), "{refused:?}");
    let every = Repeat::every(1.hours());
    let unknown = bullmq.schedule("sweep", Sweep {}, every).await.unwrap_err();
    assert!(matches!(unknown, Error::UnknownJob { .. }), "{unknown:?}");

    let once = task(test, "once", Act::Unschedule);
    let soon = Repeat::every(300.milliseconds());
    bullmq.schedule("once", once, soon).await.unwrap();
    expect(&mut entries, "once").await;
    settle(&app, "tasks", [1, 0, 0, 0]).await;
    assert_eq!(next_run("once").await, None);
    sleep(Duration::from_millis(700)).await;
    stop(&app).await;
    assert!(entries.try_recv().is_err());
}

#[tokio::test]
async fn a_schedule_keeps_the_options_of_its_job_and_is_not_written_again() {
    #[derive(Serialize, Deserialize)]
    struct Newest {}

    impl Job for Newest {
        const NAME: &'static str = "newest";
        fn options() -> JobOptions {
            JobOptions::new()
                .queue("tasks")
                .backoff([1.seconds()])
                .lifo()
        }
        #[expect(
            clippy::unused_async_trait_impl,
            reason = "this job has nothing to await"
        )]
        async fn handle(self, _: &Attempt) -> laravel::Result<()> {
            Ok(())
        }
    }

    #[derive(Serialize, Deserialize)]
    struct Urgent {}

    impl Job for Urgent {
        const NAME: &'static str = "urgent";
        fn options() -> JobOptions {
            JobOptions::new()
                .queue("tasks")
                .backoff([1.seconds(), 5.seconds()])
                .priority(3)
        }
        #[expect(
            clippy::unused_async_trait_impl,
            reason = "this job has nothing to await"
        )]
        async fn handle(self, _: &Attempt) -> laravel::Result<()> {
            Ok(())
        }
    }

    let configure = |queues: &mut Queues| {
        queues.schedule("newest", Newest {}, Repeat::every(1.hours()));
        queues.schedule("urgent", Urgent {}, Repeat::every(1.hours()));
    };
    let mut stored = Vec::new();
    for _ in 0..2 {
        let app = application("schedule-options", configure);
        start(&app).await;
        let queue = app.resolve::<Bullmq>().await.queue("tasks").await.unwrap();
        let mut jobs = queue.get_delayed(0, -1).await.unwrap();
        jobs.sort_by(|a, b| a.name().cmp(b.name()));
        assert_eq!(jobs[1].priority(), 3);
        stored.push(jobs.iter().map(bullmq::Job::timestamp).collect::<Vec<_>>());
        stop(&app).await;
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(stored[0], stored[1]);
}

/// The ids on one page of the queue `tasks`.
async fn page(bullmq: &Bullmq, state: JobState, page: Range<usize>) -> Vec<String> {
    let jobs = bullmq.jobs("tasks", state, page).await.unwrap();

    jobs.iter().map(|job| job.id().to_owned()).collect()
}

#[tokio::test]
async fn a_stored_job_is_found_and_moved_by_its_id() {
    let test = "stored";
    let mut entries = listen(test);
    let app = application(test, tasks);
    let bullmq = app.resolve::<Bullmq>().await;
    app.scope(async || {
        let dispatch = |name| task(test, name, Act::Finish).dispatch().id(name);
        dispatch("first").await.unwrap();
        dispatch("second").await.unwrap();
        dispatch("low").priority(9).await.unwrap();
        dispatch("high").priority(2).await.unwrap();
        dispatch("soon").delay(1.hours()).await.unwrap();
        dispatch("later").delay(2.hours()).await.unwrap();
    })
    .await;
    let found = bullmq.find("tasks", "later").await.unwrap().unwrap();
    assert_eq!(found.data()["name"], "later");
    for (id, state) in [
        ("first", Some(JobState::Pending)),
        ("high", Some(JobState::Pending)),
        ("later", Some(JobState::Delayed)),
        ("missing", None),
    ] {
        assert_eq!(bullmq.state("tasks", id).await.unwrap(), state, "{id}");
    }
    assert!(bullmq.find("tasks", "missing").await.unwrap().is_none());

    for paused in [false, true] {
        if paused {
            bullmq.pause("tasks").await.unwrap();
        }
        for (range, expected) in [
            (0..10, &["first", "second", "high", "low"][..]),
            (1..3, &["second", "high"]),
            (3..10, &["low"]),
            (4..10, &[]),
            (2..2, &[]),
        ] {
            let ids = page(&bullmq, JobState::Pending, range.clone()).await;
            assert_eq!(ids, expected, "{range:?} of a queue with paused = {paused}");
        }
    }
    bullmq.resume("tasks").await.unwrap();
    assert_eq!(page(&bullmq, JobState::Delayed, 1..2).await, ["later"]);

    let prioritize = async |id, priority| bullmq.prioritize("tasks", id, priority).await.unwrap();
    assert!(prioritize("low", 1).await);
    assert!(prioritize("first", 5).await);
    assert!(!prioritize("missing", 5).await);
    assert_eq!(
        page(&bullmq, JobState::Pending, 0..10).await,
        ["second", "low", "high", "first"]
    );
    let reschedule = async |id, delay: Duration| {
        let rescheduled = bullmq.reschedule("tasks", id, delay).await;
        rescheduled.unwrap()
    };
    assert!(reschedule("later", Duration::from_mins(30)).await);
    assert!(!reschedule("first", Duration::ZERO).await);
    assert!(!reschedule("missing", Duration::ZERO).await);
    assert_eq!(
        page(&bullmq, JobState::Delayed, 0..10).await,
        ["later", "soon"]
    );

    start(&app).await;
    for name in ["second", "low", "high", "first"] {
        expect(&mut entries, name).await;
    }
    assert!(reschedule("soon", Duration::ZERO).await);
    expect(&mut entries, "soon").await;
    settle(&app, "tasks", [5, 0, 0, 1]).await;
    stop(&app).await;
    assert_eq!(
        page(&bullmq, JobState::Completed, 0..2).await,
        ["soon", "first"]
    );
    assert_eq!(page(&bullmq, JobState::Completed, 4..9).await, ["second"]);
    assert!(!bullmq.retry("tasks", "first").await.unwrap());
    assert!(!bullmq.retry("tasks", "missing").await.unwrap());
}

#[tokio::test]
async fn a_finished_job_shows_what_it_did_until_it_is_pruned() {
    let test = "finished";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        queues.job::<Task>();
        queues.queue("tasks").keep_completed(2).keep_failed(1);
    });
    let bullmq = app.resolve::<Bullmq>().await;
    start(&app).await;
    app.scope(async || {
        for (name, act) in [
            ("one", Act::Finish),
            ("bad", Act::Fail),
            ("two", Act::Finish),
            ("worse", Act::Fail),
            ("three", Act::Report),
        ] {
            task(test, name, act).dispatch().id(name).await.unwrap();
            expect(&mut entries, name).await;
        }
    })
    .await;
    settle(&app, "tasks", [2, 1, 0, 0]).await;
    assert_eq!(
        page(&bullmq, JobState::Completed, 0..9).await,
        ["three", "two"]
    );
    assert_eq!(page(&bullmq, JobState::Failed, 0..9).await, ["worse"]);
    assert_eq!(bullmq.sizes("tasks").await.unwrap().completed, 2);

    let done = bullmq.find("tasks", "three").await.unwrap().unwrap();
    assert_eq!(done.returnvalue(), "\"done\"");
    assert_eq!(serde_json::to_value(done.progress()).unwrap(), 50.0);
    assert_eq!(
        bullmq.logs("tasks", "three").await.unwrap(),
        ["began", "ended"]
    );
    let unlogged = bullmq.logs("tasks", "two").await.unwrap();
    assert_eq!(unlogged, Vec::<String>::new());

    assert!(bullmq.retry("tasks", "worse").await.unwrap());
    expect(&mut entries, "worse").await;
    settle(&app, "tasks", [2, 1, 0, 0]).await;

    let completed = async |age: Duration| bullmq.prune_completed("tasks", age).await.unwrap();
    assert_eq!(completed(Duration::from_hours(1)).await, 0);
    assert_eq!(bullmq.prune_failed("tasks", 0.seconds()).await.unwrap(), 1);
    settle(&app, "tasks", [2, 0, 0, 0]).await;
    assert_eq!(completed(Duration::ZERO).await, 2);
    settle(&app, "tasks", [0, 0, 0, 0]).await;
    stop(&app).await;
}

#[tokio::test]
async fn a_duplicate_runs_after_the_rule_for_it_is_forgotten() {
    let test = "forget";
    let app = application(test, tasks);
    let bullmq = app.resolve::<Bullmq>().await;
    let dispatch = async |name| {
        let job = task(test, name, Act::Finish).dispatch();
        job.unique().delay(1.hours()).await.unwrap();
        bullmq.sizes("tasks").await.unwrap().delayed
    };
    let forget = async |name| {
        let job = task(test, name, Act::Finish);
        bullmq.forget_duplicates(&job).await.unwrap()
    };
    app.scope(async || {
        assert!(!forget("card").await);
        assert_eq!(dispatch("card").await, 1);
        assert!(!forget("board").await);
        assert_eq!(dispatch("card").await, 1);
        assert!(forget("card").await);
        assert_eq!(dispatch("card").await, 2);
        assert_eq!(dispatch("card").await, 2);
    })
    .await;
}

#[tokio::test]
async fn an_obliterated_queue_stops_its_jobs_and_keeps_its_registration() {
    let test = "obliterate";
    let mut entries = listen(test);
    let app = application(test, move |queues| {
        queues
            .schedule("hourly", render(test, 9, 9), Repeat::every(1.hours()))
            .limit(5);
        queues
            .queue("cards")
            .lock_for(1.seconds())
            .global_concurrency(1)
            .rate_limit(100, 1.seconds());
    });
    let bullmq = app.resolve::<Bullmq>().await;
    start(&app).await;
    app.scope(async || {
        let dispatch = |card| render(test, card, card).dispatch();
        dispatch(1).delay(0.seconds()).id("card").await.unwrap();
        expect(&mut entries, "start 1").await;
        dispatch(2).delay(0.seconds()).await.unwrap();
        dispatch(3).delay(1.hours()).await.unwrap();
        bullmq
            .schedule("extra", render(test, 4, 4), Repeat::every(1.hours()))
            .await
            .unwrap();
        bullmq.pause("cards").await.unwrap();

        bullmq.obliterate("cards").await.unwrap();
        sleep(Duration::from_millis(1500)).await;
        assert!(entries.try_recv().is_err(), "the running job was stopped");
        assert!(bullmq.find("cards", "card").await.unwrap().is_none());
        assert_eq!(counts(&app, "cards").await, [0, 0, 0, 1]);
        assert!(!bullmq.is_paused("cards").await.unwrap());
        let schedules = bullmq.schedules("cards").await.unwrap();
        let [hourly] = schedules.as_slice() else {
            panic!("{schedules:?}");
        };
        assert_eq!((hourly.key.as_str(), hourly.limit), ("hourly", Some(5)));
        let queue = bullmq.queue("cards").await.unwrap();
        assert_eq!(queue.get_global_concurrency().await.unwrap(), Some(1));
        assert_eq!(
            queue.get_global_rate_limit().await.unwrap(),
            Some((100, 1000))
        );

        dispatch(5).delay(0.seconds()).await.unwrap();
        expect(&mut entries, "start 5").await;
        expect(&mut entries, "end 5").await;
    })
    .await;
    stop(&app).await;
}

#[tokio::test]
async fn an_obliterated_queue_forgets_its_waiting_parents_and_leaves_their_children() {
    let test = "obliterate-parent";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        flows(queues);
        queues.queue("top").rate_limit(1, 1.seconds());
    });
    let bullmq = app.resolve::<Bullmq>().await;
    start(&app).await;
    app.scope(async || {
        let child = Leaf(step(test, "child")).dispatch().delay(1.hours());
        let parent = Top(step(test, "parent")).dispatch();
        parent.after(child.id("child")).await.unwrap();
        let queue = bullmq.queue("top").await.unwrap();
        queue.rate_limit(3_600_000).await.unwrap();

        bullmq.obliterate("top").await.unwrap();
        assert_eq!(bullmq.sizes("top").await.unwrap().waiting_children, 0);
        let hold = queue.get_rate_limit_ttl(Some(1)).await.unwrap();
        assert!(hold <= 0, "{hold}");
        let run = bullmq.reschedule("leaves", "child", 0.seconds()).await;
        assert!(run.unwrap());
        for what in ["start child", "end child"] {
            expect(&mut entries, what).await;
        }
        settle(&app, "leaves", [1, 0, 0, 0]).await;
        settle(&app, "top", [0, 0, 0, 0]).await;
    })
    .await;
    stop(&app).await;
    assert!(entries.try_recv().is_err());
}

/// Leaves the schedule without its planned run, as a crash between two runs does.
async fn lose_the_next_run(queue: &bullmq::Queue, schedule: &str) {
    let scheduler = queue.get_job_scheduler(schedule).await.unwrap().unwrap();
    let id = format!("repeat:{schedule}:{}", scheduler.next.unwrap());
    let redis = redis::Client::open(redis()).unwrap();
    let mut redis = redis.get_multiplexed_async_connection().await.unwrap();
    let removed: usize = redis.zrem(queue.keys().delayed(), &id).await.unwrap();
    let deleted: usize = redis.del(queue.keys().job_key(&id)).await.unwrap();
    assert_eq!((removed, deleted), (1, 1));
}

#[tokio::test]
async fn a_schedule_ends_after_its_limit_also_when_a_run_was_lost() {
    let test = "schedule-limit";
    let mut entries = listen(test);
    let plan = move |queues: &mut Queues| {
        let second = Repeat::every(1.seconds());
        queues
            .schedule("few", task(test, "few", Act::Finish), second)
            .limit(3);
    };
    let app = application(test, plan);
    let bullmq = app.resolve::<Bullmq>().await;
    start(&app).await;
    expect(&mut entries, "few").await;
    settle(&app, "tasks", [1, 0, 0, 1]).await;
    lose_the_next_run(&bullmq.queue("tasks").await.unwrap(), "few").await;
    start(&app).await;
    expect(&mut entries, "few").await;
    expect(&mut entries, "few").await;
    settle(&app, "tasks", [3, 0, 0, 0]).await;
    start(&app).await;
    stop(&app).await;

    let restarted = application(test, plan);
    let bullmq = restarted.resolve::<Bullmq>().await;
    start(&restarted).await;
    sleep(Duration::from_millis(1500)).await;
    assert!(entries.try_recv().is_err(), "the limit holds after a start");

    let few = |limit| {
        let second = Repeat::every(1.seconds());
        let job = task(test, "few", Act::Finish);
        bullmq.schedule("few", job, second).limit(limit)
    };
    few(3).await.unwrap();
    sleep(Duration::from_millis(1500)).await;
    assert!(entries.try_recv().is_err(), "the same settings do nothing");
    few(1).await.unwrap();
    expect(&mut entries, "few").await;
    sleep(Duration::from_millis(1500)).await;
    assert!(entries.try_recv().is_err(), "the count started again");
    let refused = few(0).await.unwrap_err();
    assert!(matches!(refused, Error::NoRuns { .. }), "{refused:?}");
    stop(&restarted).await;
}

/// `BullMQ` plans the next run after the last one ended, so a crash can come between the two.
#[tokio::test]
async fn a_run_that_ended_without_a_next_one_is_not_repeated() {
    let test = "schedule-crash";
    let mut entries = listen(test);
    let app = application(test, move |queues| {
        let second = Repeat::every(1.seconds());
        queues
            .schedule("few", task(test, "few", Act::Finish), second)
            .limit(2);
    });
    let bullmq = app.resolve::<Bullmq>().await;
    start(&app).await;
    expect(&mut entries, "few").await;
    settle(&app, "tasks", [1, 0, 0, 1]).await;
    let queue = bullmq.queue("tasks").await.unwrap();
    lose_the_next_run(&queue, "few").await;
    let ended = page(&bullmq, JobState::Completed, 0..1).await.remove(0);
    let ended: u64 = ended.rsplit(':').next().unwrap().parse().unwrap();
    let redis = redis::Client::open(redis()).unwrap();
    let mut redis = redis.get_multiplexed_async_connection().await.unwrap();
    let schedules = queue.keys().repeat();
    let _: usize = redis.zadd(&schedules, "few", ended).await.unwrap();
    let _: usize = redis
        .hset(format!("{schedules}:few"), "ic", 1)
        .await
        .unwrap();

    start(&app).await;
    expect(&mut entries, "few").await;
    settle(&app, "tasks", [2, 0, 0, 0]).await;
    let schedules = bullmq.schedules("tasks").await.unwrap();
    assert_eq!(schedules[0].iteration_count, 2);
    start(&app).await;
    sleep(Duration::from_millis(1500)).await;
    stop(&app).await;
    assert!(
        entries.try_recv().is_err(),
        "the limit counts the first run"
    );
}

#[tokio::test]
async fn a_schedule_plans_its_runs_between_its_dates() {
    let test = "schedule-dates";
    let mut entries = listen(test);
    let app = application(test, tasks);
    let bullmq = app.resolve::<Bullmq>().await;
    start(&app).await;
    let next_run = async || {
        let schedules = bullmq.schedules("tasks").await.unwrap();
        let planned = schedules.iter().find(|schedule| schedule.key == "dated");
        planned.and_then(|schedule| schedule.next)
    };
    let millis = |time: Timestamp| u64::try_from(time.as_millisecond()).unwrap();
    let dated = |repeat| bullmq.schedule("dated", task(test, "dated", Act::Finish), repeat);
    let midnight = || Repeat::cron("0 0 * * *".parse().unwrap(), Tz::UTC);
    let first = "2100-01-01T00:00:00Z".parse::<Timestamp>().unwrap();
    let second = "2100-01-02T00:00:00Z".parse::<Timestamp>().unwrap();

    for _ in 0..2 {
        dated(midnight()).from(first).await.unwrap();
        assert_eq!(next_run().await, Some(millis(first)), "a match at the date");
    }
    let past = first + 1.seconds();
    dated(midnight()).from(past).await.unwrap();
    assert_eq!(next_run().await, Some(millis(second)));
    dated(midnight()).await.unwrap();
    assert!(next_run().await.unwrap() < millis(first), "without a date");

    let hourly = || Repeat::every(1.hours());
    for _ in 0..2 {
        dated(hourly()).from(first).await.unwrap();
        assert_eq!(next_run().await, Some(millis(first)));
    }
    dated(hourly()).from(second).await.unwrap();
    assert_eq!(next_run().await, Some(millis(second)));
    dated(hourly()).await.unwrap();
    assert!(next_run().await.unwrap() < millis(first), "without a date");
    settle(&app, "tasks", [0, 0, 0, 1]).await;

    let end = Timestamp::now() + 1500.milliseconds();
    let soon = Repeat::every(600.milliseconds());
    dated(soon.clone()).until(end).await.unwrap();
    expect(&mut entries, "dated").await;
    expect(&mut entries, "dated").await;
    sleep(Duration::from_millis(1500)).await;
    assert!(entries.try_recv().is_err(), "no run after the end");
    dated(soon).until(end).await.unwrap();
    assert_eq!(next_run().await, None, "an ended schedule is removed");
    stop(&app).await;
}

/// Adds its children during its first run, one with a known name after that has finished, and logs what it knows about them in each run.
#[derive(Serialize, Deserialize)]
struct Order {
    test: String,
    ignores: bool,
    children: Vec<(String, Act)>,
}

impl Job for Order {
    const NAME: &'static str = "order";
    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        let results: Vec<String> = attempt.child_results().await?;
        let failures = attempt.child_failures().await?;
        let known = format!("order {} {failures:?}", results.len());
        log(&self.test, known, attempt.number());
        if attempt.job().attempts_started() == 1 {
            let bullmq = laravel::resolve::<Bullmq>().await?;
            for (name, act) in &self.children {
                while let Some(JobState::Pending | JobState::Reserved) =
                    bullmq.state("tasks", name).await?
                {
                    sleep(Duration::from_millis(10)).await;
                }
                let child = task(&self.test, name, *act).dispatch().id(name);
                if self.ignores {
                    attempt.after_any(child).await?;
                } else {
                    attempt.after(child).await?;
                }
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn a_job_runs_again_after_the_children_that_it_added() {
    let test = "added-children";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        queues.job::<Order>().job::<Task>();
    });
    start(&app).await;
    let order = async |ignores, children: &[(&str, Act)]| {
        let children = children.iter().map(|(name, act)| ((*name).into(), *act));
        let order = Order {
            test: test.into(),
            ignores,
            children: children.collect(),
        };
        app.scope(async || order.dispatch().id("order").await.unwrap())
            .await;
    };
    let (pack, send) = (("pack", Act::Report), ("send", Act::Report));
    order(false, &[pack, send, pack]).await;
    for what in ["order 0 []", "pack", "send"] {
        expect(&mut entries, what).await;
    }
    let again = next(&mut entries).await;
    assert_eq!((again.0.as_str(), again.1), ("order 2 []", 1));
    settle(&app, "default", [1, 0, 0, 0]).await;

    let bullmq = app.resolve::<Bullmq>().await;
    assert!(bullmq.remove("default", "order").await.unwrap());
    order(true, &[("pack", Act::Fail), ("pack", Act::Fail)]).await;
    for what in ["order 0 []", "pack", "order 0 [\"refused\"]"] {
        expect(&mut entries, what).await;
    }
    settle(&app, "default", [1, 0, 0, 0]).await;

    assert!(bullmq.remove("default", "order").await.unwrap());
    order(false, &[("pack", Act::Fail)]).await;
    for what in ["order 0 []", "pack"] {
        expect(&mut entries, what).await;
    }
    settle(&app, "default", [0, 1, 0, 0]).await;
    let flow = bullmq.flow("default", "order").await.unwrap().unwrap();
    assert!(flow.children.is_none(), "without the one that failed it");

    app.scope(async || {
        let stray = task(test, "stray", Act::Fail).dispatch().id("stray");
        stray.await.unwrap();
    })
    .await;
    expect(&mut entries, "stray").await;
    while bullmq.state("tasks", "stray").await.unwrap() != Some(JobState::Failed) {
        sleep(Duration::from_millis(10)).await;
    }
    assert!(bullmq.remove("default", "order").await.unwrap());
    order(true, &[("stray", Act::Fail)]).await;
    expect(&mut entries, "order 0 []").await;
    settle(&app, "default", [0, 1, 0, 0]).await;
    let refused = bullmq.find("default", "order").await.unwrap().unwrap();
    assert_eq!(
        refused.failed_reason(),
        "the id `stray` on the queue `tasks` belongs to another job"
    );

    app.scope(async || {
        let stray = || task(test, "stray", Act::Fail).dispatch().id("stray");
        let flow = |id: &str| task(test, "flow", Act::Finish).dispatch().id(id);
        let refused = flow("flow").after_any(stray()).await;
        assert!(matches!(refused, Err(Error::TakenId { .. })), "{refused:?}");
        assert!(bullmq.find("tasks", "flow").await.unwrap().is_none());

        let child = || task(test, "child", Act::Finish).dispatch().id("child");
        for _ in 0..2 {
            flow("flow").after(child()).await.unwrap();
        }
        for what in ["child", "flow"] {
            expect(&mut entries, what).await;
        }
        flow("flow").after(child()).await.unwrap();
        let other = flow("other").after(child()).await;
        assert!(matches!(other, Err(Error::TakenId { .. })), "{other:?}");
    })
    .await;
    stop(&app).await;
    assert!(entries.try_recv().is_err());
}

/// The URL of a Redis that only talks TLS with clients that show a certificate of this authority.
async fn over_tls(authority: &CertifiedIssuer<'_, KeyPair>) -> String {
    let (listener, url, address) = in_front_of_redis().await;
    let key = KeyPair::generate().unwrap();
    let certificate = CertificateParams::new(["127.0.0.1".to_owned()]).unwrap();
    let certificate = certificate.signed_by(&key, authority).unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(authority.der().clone()).unwrap();
    let provider = Arc::new(aws_lc_rs::default_provider());
    let clients = WebPkiClientVerifier::builder_with_provider(roots.into(), provider.clone());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_client_cert_verifier(clients.build().unwrap())
        .with_single_cert(
            vec![certificate.der().clone()],
            PrivateKeyDer::try_from(key.serialize_der()).unwrap(),
        )
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let (acceptor, address) = (acceptor.clone(), address.clone());
            tokio::spawn(async move {
                let Ok(mut client) = acceptor.accept(client).await else {
                    return;
                };
                let mut server = TcpStream::connect(address).await.unwrap();
                let _ = copy_bidirectional(&mut client, &mut server).await;
            });
        }
    });

    url
}

#[tokio::test]
async fn a_connection_over_tls_uses_the_configured_certificates() {
    let test = "tls";
    let mut entries = listen(test);
    let mut authority = CertificateParams::default();
    authority.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let authority = CertifiedIssuer::self_signed(authority, KeyPair::generate().unwrap()).unwrap();
    let key = KeyPair::generate().unwrap();
    let certificate = CertificateParams::default().signed_by(&key, &authority);
    let file = |name: &str, text: String| {
        let path = format!("{}/tls-{name}.pem", env!("CARGO_TARGET_TMPDIR"));
        std::fs::write(&path, text).unwrap();
        path
    };
    let ca = file("ca", authority.pem());
    let cert = file("cert", certificate.unwrap().pem());
    let key = file("key", key.serialize_pem());
    let url = over_tls(&authority).await;
    let secure = url.replacen("redis:", "rediss:", 1);

    let settings = [
        ("REDIS_URL", url.as_str()),
        ("REDIS_TLS_CA", &ca),
        ("REDIS_TLS_CERT", &cert),
        ("REDIS_TLS_KEY", &key),
    ];
    let app = application_with(&settings, test, tasks);
    start(&app).await;
    app.scope(async || task(test, "sealed", Act::Finish).dispatch().await.unwrap())
        .await;
    expect(&mut entries, "sealed").await;
    settle(&app, "tasks", [1, 0, 0, 0]).await;
    stop(&app).await;

    for incomplete in [
        &[("REDIS_URL", secure.as_str())][..],
        &[("REDIS_URL", &secure), ("REDIS_TLS_CA", &ca)],
        &[
            ("REDIS_URL", &secure),
            ("REDIS_TLS_CERT", &cert),
            ("REDIS_TLS_KEY", &key),
        ],
    ] {
        let mut settings = vec![("QUEUE_REDIS_TIMEOUT", "1s")];
        settings.extend(incomplete);
        let app = application_with(&settings, test, tasks);
        let refused = app.resolve::<Bullmq>().await.sizes("tasks").await;
        assert!(refused.is_err(), "{incomplete:?}");
    }
}

/// Runs as soon as a child fails, and then removes the others or waits for them.
#[derive(Serialize, Deserialize)]
struct Watch {
    test: String,
    cancels: bool,
}

impl Job for Watch {
    const NAME: &'static str = "watch";
    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        let failures = attempt.child_failures().await?;
        log(&self.test, format!("watch {failures:?}"), 0);
        if self.cancels {
            attempt.cancel_children().await?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn a_parent_runs_at_once_when_a_child_fails_and_waits_for_the_others_or_removes_them() {
    let test = "unless-failed";
    let mut entries = listen(test);
    let app = application(test, |queues| {
        queues.job::<Watch>().job::<Task>();
    });
    let bullmq = app.resolve::<Bullmq>().await;
    start(&app).await;
    let watch = async |cancels| {
        let watch = Watch {
            test: test.into(),
            cancels,
        };
        let bad = task(test, "bad", Act::Fail).dispatch();
        let late = task(test, "late", Act::Finish).dispatch().delay(1.hours());
        app.scope(async || {
            watch
                .dispatch()
                .id("watch")
                .after_unless_failed(bad.id("bad"))
                .after_unless_failed(late.id("late"))
                .await
                .unwrap();
        })
        .await;
    };
    watch(false).await;
    expect(&mut entries, "bad").await;
    expect(&mut entries, "watch [\"refused\"]").await;
    let began = Instant::now();
    while bullmq.state("default", "watch").await.unwrap() != Some(JobState::WaitingChildren) {
        assert!(began.elapsed() < Duration::from_secs(5));
        sleep(Duration::from_millis(20)).await;
    }
    let flow = bullmq.flow("default", "watch").await.unwrap().unwrap();
    let children = flow.children.iter().flatten();
    let children: Vec<_> = children.map(|child| child.job.id()).collect();
    assert_eq!(children, ["late", "bad"]);
    assert!(bullmq.flow("default", "none").await.unwrap().is_none());
    assert!(
        bullmq
            .reschedule("tasks", "late", 0.seconds())
            .await
            .unwrap()
    );
    expect(&mut entries, "late").await;
    expect(&mut entries, "watch [\"refused\"]").await;
    settle(&app, "default", [1, 0, 0, 0]).await;

    assert!(bullmq.remove("default", "watch").await.unwrap());
    assert_eq!(bullmq.state("tasks", "bad").await.unwrap(), None);
    watch(true).await;
    expect(&mut entries, "bad").await;
    expect(&mut entries, "watch [\"refused\"]").await;
    settle(&app, "default", [1, 0, 0, 0]).await;
    assert_eq!(bullmq.state("tasks", "late").await.unwrap(), None);
    stop(&app).await;
    assert!(entries.try_recv().is_err());
}

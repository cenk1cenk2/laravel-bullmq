use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use laravel::Application;
use laravel::config::Env;
use laravel::time::ToSpan;
use laravel_bullmq::{Attempt, Bullmq, BullmqServiceProvider, Job, JobOptions, Queues};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::sleep;

type Entry = (String, u32, Instant);

static LOGS: LazyLock<Mutex<std::collections::HashMap<String, UnboundedSender<Entry>>>> =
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
    tokio::time::timeout(Duration::from_secs(12), entries.recv())
        .await
        .expect("a job ran")
        .unwrap()
}

async fn expect(entries: &mut UnboundedReceiver<Entry>, what: &str) {
    assert_eq!(next(entries).await.0, what);
}

fn application(
    test: &str,
    configure: impl Fn(&mut Queues) + Clone + Send + Sync + 'static,
) -> Application {
    application_on(
        &std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned()),
        test,
        configure,
    )
}

fn application_on(
    url: &str,
    test: &str,
    configure: impl Fn(&mut Queues) + Clone + Send + Sync + 'static,
) -> Application {
    let prefix = format!("{test}-{}", std::process::id());
    Application::configure()
        .replace_env(Env::from_iter([
            ("REDIS_URL", url),
            ("QUEUE_PREFIX", prefix.as_str()),
        ]))
        .with_providers(move |providers| {
            providers.add(BullmqServiceProvider(move |queues: &mut Queues, _: &_| {
                configure(queues)
            }));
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
            .unwrap()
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

/// Releases three times, fails `fails` times, then finishes.
#[derive(Serialize, Deserialize)]
struct Flaky {
    test: String,
    releases: u32,
    fails: u32,
    panics: bool,
}

static STARTS: Mutex<u32> = Mutex::new(0);

impl Job for Flaky {
    const NAME: &'static str = "flaky";
    fn options() -> JobOptions {
        JobOptions::new()
            .tries(3)
            .exponential_backoff(500.milliseconds())
    }
    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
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
            return Err(laravel::Error::msg("down"));
        }
        Ok(())
    }
}

#[tokio::test]
async fn a_release_uses_no_try_and_errors_back_off_until_the_last_try() {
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
        assert!(entries.try_recv().is_err());
    })
    .await;
    stop(&app).await;
}

/// Runs until shutdown.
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
            laravel::config()
                .section::<laravel_bullmq::BullmqConfig>()
                .drain
                .as_secs()
                .to_string(),
            attempt.number(),
        );
        tokio::select! {
            () = attempt.stopping() => attempt.release(0.seconds()),
            () = sleep(Duration::from_millis(self.ms)) => {}
        }
        Ok(())
    }
}

async fn counts(app: &Application, queue: &str) -> [u64; 4] {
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

async fn settle(app: &Application, queue: &str, expected: [u64; 4]) {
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
            .unwrap()
        })
        .await;
    assert_eq!(next(&mut entries).await.1, 1);
    start(&apps[1]).await;
    let began = Instant::now();
    stop(&apps[0]).await;
    assert!(began.elapsed() < Duration::from_secs(1));
    assert_eq!(next(&mut entries).await.1, 1);
    settle(&apps[1], "default", [1, 0, 0, 0]).await;
    apps[0]
        .scope(async || assert!(!laravel::resolve::<Bullmq>().await.unwrap().is_ready()))
        .await;
    stop(&apps[1]).await;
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
            .unwrap()
        })
        .await;
        next(&mut entries).await;
        sleep(Duration::from_secs(5)).await;
        assert!(entries.try_recv().is_err(), "the lock was renewed");
    });
    crashed.shutdown_background();
    let app = application(test, configure);
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        start(&app).await;
        next(&mut entries).await;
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

const FOREVER: Duration = Duration::from_secs(600);

fn redis() -> String {
    let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
    url.trim_start_matches("redis://")
        .split('/')
        .next()
        .unwrap()
        .to_owned()
}

/// A Redis that stops answering without closing the connection, so nothing fails on its own. While `hangs` is set, a connection pauses before each request that contains `text`, and after each answer that does.
async fn hanging_redis(text: &'static str, hangs: Arc<AtomicBool>, pause: Duration) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("redis://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let hangs = Arc::clone(&hangs);
            tokio::spawn(async move {
                let mut server = tokio::net::TcpStream::connect(redis()).await.unwrap();
                let (mut request, mut answer) = (vec![0; 65536], vec![0; 65536]);
                let silent = |bytes: &[u8]| {
                    hangs.load(Ordering::SeqCst) && String::from_utf8_lossy(bytes).contains(text)
                };
                loop {
                    tokio::select! {
                        Ok(size @ 1..) = client.read(&mut request) => {
                            if silent(&request[..size]) {
                                sleep(pause).await;
                            }
                            server.write_all(&request[..size]).await.unwrap();
                        }
                        Ok(size @ 1..) = server.read(&mut answer) => {
                            if client.write_all(&answer[..size]).await.is_err() {
                                return;
                            }
                            if silent(&answer[..size]) {
                                sleep(pause).await;
                            }
                        }
                        else => return,
                    }
                }
            });
        }
    });
    url
}

#[tokio::test]
async fn the_start_recovers_when_redis_hangs_while_a_worker_connects() {
    let test = "hang-start";
    let mut entries = listen(test);
    let hangs = Arc::new(AtomicBool::new(true));
    let url = hanging_redis("SETNAME", Arc::clone(&hangs), FOREVER).await;
    let app = application_on(&url, test, |queues| {
        queues.job::<Beat>();
    });
    app.scope(async || {
        let bullmq = laravel::resolve::<Bullmq>().await.unwrap();
        let error = bullmq.start().await.unwrap_err();
        assert!(error.to_string().contains("prepare the workers"), "{error}");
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
async fn a_job_does_not_start_when_its_lock_is_not_confirmed() {
    let test = "hang-fetch";
    let mut entries = listen(test);
    let configure = |queues: &mut Queues| {
        queues.job::<Beat>();
        queues.queue("default").lock_for(3.seconds());
    };
    let url = hanging_redis("\"test\"", Arc::new(AtomicBool::new(true)), FOREVER).await;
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
    let slow = Arc::new(AtomicBool::new(true));
    let url = hanging_redis("\"test\"", slow, Duration::from_secs(2)).await;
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
    let url = hanging_redis("", Arc::clone(&hangs), FOREVER).await;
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

#[tokio::test]
async fn global_limits_hold_across_processes_and_each_job_has_its_own_context() {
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

/// Has no data, which BullMQ stores as nothing.
#[derive(Serialize, Deserialize)]
struct Sweep {}

impl Job for Sweep {
    const NAME: &'static str = "sweep";
    fn options() -> JobOptions {
        JobOptions::new().queue("sweep")
    }
    async fn handle(self, _: &Attempt) -> laravel::Result<()> {
        log("schedules", "sweep", 0);
        Ok(())
    }
}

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
    async fn handle(self, _: &Attempt) -> laravel::Result<()> {
        log("schedules", "rotate", 0);
        Ok(())
    }
}

#[tokio::test]
async fn schedules_run_once_across_processes_and_repair_themselves() {
    let test = "schedules";
    let mut entries = listen(test);
    let plan = |queues: &mut Queues| {
        queues.schedule("sweep", Sweep {}).every(2.seconds());
        queues
            .schedule(
                "midnight",
                Rotate {
                    account: "gitlab".into(),
                },
            )
            .cron("0 0 * * *")
            .timezone("Europe/Vienna");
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
            laravel_bullmq::bullmq::job_scheduler::RepeatOptions {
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
            .schedule("sweep", Sweep {})
            .every(2.seconds())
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
            .await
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

#[tokio::test]
async fn wrong_settings_are_refused_before_redis_changes() {
    let app = application("settings", |queues| {
        queues.queue("cards").global_concurrency(3);
        queues.schedule("sweep", Sweep {}).every(1.hours());
        queues.schedule("sweep", Sweep {}).every(2.hours());
    });
    app.scope(async || {
        let bullmq = laravel::resolve::<Bullmq>().await.unwrap();
        let error = bullmq.start().await.unwrap_err();
        assert!(
            error.to_string().contains("two schedules `sweep`"),
            "{error}"
        );
        let limit = bullmq.queue("cards").await.unwrap();
        assert_eq!(limit.get_global_concurrency().await.unwrap(), None);
    })
    .await;
    for (pattern, zone) in [("0 0 * *", "Europe/Vienna"), ("0 0 * * *", "Europe/Wien")] {
        let app = application("cron", move |queues| {
            queues.queue("cards").global_concurrency(3);
            queues
                .schedule("sweep", Sweep {})
                .cron(pattern)
                .timezone(zone);
        });
        app.scope(async || {
            let bullmq = laravel::resolve::<Bullmq>().await.unwrap();
            let error = bullmq.start().await.unwrap_err();
            assert!(error.to_string().contains("invalid"), "{error}");
            let limit = bullmq.queue("cards").await.unwrap();
            assert_eq!(limit.get_global_concurrency().await.unwrap(), None);
        })
        .await;
    }
}

/// A crash between two runs leaves a schedule without its next job.
#[tokio::test]
async fn a_schedule_that_lost_its_next_run_gets_a_new_one() {
    let app = application("lost", |queues| {
        queues
            .schedule(
                "nightly",
                Rotate {
                    account: "a".into(),
                },
            )
            .cron("0 0 * * *");
    });
    start(&app).await;
    app.scope(async || {
        let queue = laravel::resolve::<Bullmq>()
            .await
            .unwrap()
            .queue("sweep")
            .await
            .unwrap();
        let id = format!(
            "repeat:nightly:{}",
            queue
                .get_job_scheduler("nightly")
                .await
                .unwrap()
                .unwrap()
                .next
                .unwrap()
        );
        let prefix = format!("lost-{}:sweep", std::process::id());
        let mut connection = tokio::net::TcpStream::connect(redis()).await.unwrap();
        connection
            .write_all(format!("ZREM {prefix}:delayed {id}\r\nDEL {prefix}:{id}\r\n").as_bytes())
            .await
            .unwrap();
        assert_eq!(connection.read(&mut [0; 64]).await.unwrap() % 4, 0);
        sleep(Duration::from_millis(100)).await;
        assert_eq!(queue.get_delayed_count().await.unwrap(), 0);
        laravel::resolve::<Bullmq>()
            .await
            .unwrap()
            .start()
            .await
            .unwrap();
        assert_eq!(queue.get_delayed_count().await.unwrap(), 1);
    })
    .await;
    stop(&app).await;
}

/// Has the name of `Render`, but isn't registered.
#[derive(Serialize, Deserialize)]
struct Impostor {}

impl Job for Impostor {
    const NAME: &'static str = "render";
    async fn handle(self, _: &Attempt) -> laravel::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn an_unregistered_job_is_refused_at_dispatch() {
    let app = application("unregistered", |_| {});
    app.scope(async || {
        let error = render("unregistered", 1, 1).dispatch().await.unwrap_err();
        assert!(
            error.to_string().contains("`render` isn't registered"),
            "{error}"
        );
    })
    .await;
    let app = application("impostor", |queues| {
        queues.job::<Render>();
    });
    app.scope(async || assert!(Impostor {}.dispatch().await.is_err()))
        .await;
}

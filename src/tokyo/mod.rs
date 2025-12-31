pub mod task;
pub mod time;
mod utils;
pub use task::spawn;

use crate::tokyo::{
    self,
    task::Task,
    time::{SleepManager, TOKYO_SLEEPER, TOKYO_SLEEPER_SENDER},
};
use std::{
    cell::LazyCell,
    pin::Pin,
    sync::{
        Arc, LazyLock,
        atomic::AtomicBool,
        mpsc::{self},
    },
};

type PinnedFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

pub struct Tokyo {
    list_to_poll: mpsc::Receiver<Arc<Task>>,
    sender: mpsc::Sender<Arc<Task>>,
}

struct TokyoData {
    sender: mpsc::Sender<Arc<Task>>,
}

thread_local! {
    static TOKYO_INSTANCE: LazyCell<Tokyo> = LazyCell::new(||{
        if !INIT_TOKEN.load(std::sync::atomic::Ordering::Acquire) {
            panic!("Tokyo runtime is not initialized, please call `tokyo::init()` first");
        }
        Tokyo::new()
    });
}

static TOKYO_DATA: LazyLock<TokyoData> = LazyLock::new(|| {
    let sender = TOKYO_INSTANCE.with(|tokyo| tokyo.sender.clone());
    TokyoData { sender }
});

static INIT_TOKEN: AtomicBool = AtomicBool::new(false);

pub fn init() {
    INIT_TOKEN.store(true, std::sync::atomic::Ordering::Release);
    TOKYO_INSTANCE.with(|tokyo| {
        LazyCell::force(tokyo);
    });
    LazyLock::force(&TOKYO_DATA);
    // NOTICE: the thread may not actually run even after init() returns
    // we use `park` and `AtomicBool` to ensure it is running before init() returns
    let handle = std::thread::current();
    let status = Arc::new(AtomicBool::new(false));
    let s = status.clone();
    std::thread::spawn(move || {
        TOKYO_SLEEPER.with(|tokyo| {
            LazyCell::force(tokyo);
        });
        LazyLock::force(&TOKYO_SLEEPER_SENDER);
        s.store(true, std::sync::atomic::Ordering::Release);
        handle.unpark();
        let mut sleep_manager = SleepManager::new();
        sleep_manager.run();
    });
    while !status.load(std::sync::atomic::Ordering::Acquire) {
        std::thread::park();
    }
}

pub fn block_run<F>(future: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    // let join_state = Arc::new(JoinState::new());
    let handle = tokyo::task::spawn(future);
    while !handle.is_finished()
        && let Ok(task) = TOKYO_INSTANCE.with(|tokyo| tokyo.list_to_poll.recv())
    {
        task.unschedule();
        if task.poll() {
            // TOKYO_DATA
            //     .counter
            //     .fetch_sub(1, std::sync::atomic::Ordering::Release);
        }
    }
    handle.get_data().unwrap()
}

impl Tokyo {
    fn new() -> Self {
        let (sender, list_to_poll) = mpsc::channel();
        Self {
            list_to_poll,
            sender,
        }
    }
}

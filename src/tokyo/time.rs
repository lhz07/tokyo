use std::{
    cell::LazyCell,
    collections::BinaryHeap,
    sync::{
        LazyLock,
        atomic::AtomicU8,
        mpsc::{self, RecvError},
    },
    task::{Poll, Waker},
    time::{Duration, Instant},
};

use crate::tokyo::INIT_TOKEN;
static SLEEPER_COUNT: AtomicU8 = AtomicU8::new(0);

thread_local! {
    pub static TOKYO_SLEEPER: LazyCell<SleepData> = LazyCell::new(||{
        if SLEEPER_COUNT.fetch_add(1, std::sync::atomic::Ordering::AcqRel) > 0 {
            panic!("Only one Tokyo sleep manager is allowed globally");
        }
        if !INIT_TOKEN.load(std::sync::atomic::Ordering::Acquire) {
            panic!("Tokyo runtime is not initialized, please call `tokyo::init()` first");
        }
        SleepData::new()
    });
}

pub static TOKYO_SLEEPER_SENDER: LazyLock<mpsc::Sender<SleepTask>> =
    LazyLock::new(|| TOKYO_SLEEPER.with(|sleeper| sleeper.sender.clone()));

pub struct SleepTask {
    instant: Instant,
    waker: Waker,
}

impl PartialEq for SleepTask {
    fn eq(&self, other: &Self) -> bool {
        self.instant == other.instant
    }
}

impl Eq for SleepTask {}

impl Ord for SleepTask {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other.instant.cmp(&self.instant)
    }
}

impl PartialOrd for SleepTask {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

pub(in crate::tokyo) struct SleepManager {
    ins_list: BinaryHeap<SleepTask>,
}

impl SleepManager {
    pub(in crate::tokyo) fn new() -> Self {
        Self {
            ins_list: BinaryHeap::new(),
        }
    }
    pub(in crate::tokyo) fn run(&mut self) {
        loop {
            let mut now = Instant::now();
            while let Some(task) = self.ins_list.peek() {
                now = Instant::now();
                if task.instant <= now {
                    task.waker.wake_by_ref();
                    self.ins_list.pop();
                } else {
                    break;
                }
            }
            match self.ins_list.pop() {
                Some(task) => match SleepData::recv_timeout(task.instant - now) {
                    // current task is not finished yet, it is interrupted by a new task
                    // push the new task and push back the current task
                    Ok(new_task) => {
                        self.ins_list.push(new_task);
                        self.ins_list.push(task);
                    }
                    // current task is finished
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        task.waker.wake_by_ref();
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        return;
                    }
                },
                // no task in the list, just wait for new tasks
                None => {
                    loop {
                        // receive all new tasks first
                        match SleepData::try_recv() {
                            Ok(task) => {
                                self.ins_list.push(task);
                            }
                            // already receivied all new tasks, now block wait for new tasks
                            Err(mpsc::TryRecvError::Empty) => {
                                if !self.ins_list.is_empty() {
                                    // alreay have new tasks, go back to the outer loop
                                    break;
                                }
                                match SleepData::recv() {
                                    Ok(new_task) => {
                                        self.ins_list.push(new_task);
                                        break;
                                    }
                                    Err(_) => {
                                        return;
                                    }
                                }
                            }
                            Err(mpsc::TryRecvError::Disconnected) => {
                                return;
                            }
                        }
                    }
                }
            }
        }
    }
}

pub(in crate::tokyo) struct SleepData {
    sender: mpsc::Sender<SleepTask>,
    receiver: mpsc::Receiver<SleepTask>,
}

impl SleepData {
    fn new() -> Self {
        let (sender, receiver) = mpsc::channel();
        Self { sender, receiver }
    }

    fn recv() -> Result<SleepTask, RecvError> {
        TOKYO_SLEEPER.with(|sleeper| sleeper.receiver.recv())
    }

    fn recv_timeout(duration: Duration) -> Result<SleepTask, mpsc::RecvTimeoutError> {
        TOKYO_SLEEPER.with(|sleeper| sleeper.receiver.recv_timeout(duration))
    }
    fn try_recv() -> Result<SleepTask, mpsc::TryRecvError> {
        TOKYO_SLEEPER.with(|sleeper| sleeper.receiver.try_recv())
    }
}

pub struct Sleeper {
    instant: Instant,
}

impl Sleeper {
    fn sleep_until(instant: Instant) -> Self {
        Self { instant }
    }
}

impl Future for Sleeper {
    type Output = ();
    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        if Instant::now() >= self.instant {
            Poll::Ready(())
        } else {
            let waker = cx.waker().clone();
            let task = SleepTask {
                waker,
                instant: self.instant,
            };
            let _ = TOKYO_SLEEPER_SENDER.send(task);
            Poll::Pending
        }
    }
}

pub async fn sleep(duration: Duration) {
    let time = Instant::now() + duration;
    Sleeper::sleep_until(time).await;
}

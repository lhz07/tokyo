use std::{
    cell::UnsafeCell,
    pin::Pin,
    sync::{Arc, atomic::AtomicBool, mpsc},
    task::{Context, Poll, Wake, Waker},
};

use crate::tokyo::{PinnedFuture, TOKYO_DATA, utils::cas_guard::CASGuard};

pub struct Task {
    future: CASGuard<Option<PinnedFuture>>,
    queued: AtomicBool,
    executor: mpsc::Sender<Arc<Task>>,
    join_state: Arc<JoinState>,
}

pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let join_state = Arc::new(JoinState::new());
    let handle = JoinHandle::new(join_state.clone());
    let handle_clone = handle.clone();
    let future = async move {
        let output = future.await;
        handle_clone.complete(output);
    };
    let task = Task {
        future: CASGuard::new(Some(Box::pin(future))),
        queued: AtomicBool::new(false),
        executor: TOKYO_DATA.sender.clone(),
        join_state,
    };
    let task = Arc::new(task);
    let _ = TOKYO_DATA.sender.send(task.clone());
    handle
    // TOKYO_DATA
    //     .counter
    //     .fetch_add(1, std::sync::atomic::Ordering::Release);
}

impl Task {
    pub fn schedule(self: &Arc<Self>) {
        if self
            .queued
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Relaxed,
            )
            .is_ok()
        {
            let _ = self.executor.send(self.clone());
        }
    }

    pub fn unschedule(&self) {
        self.queued
            .store(false, std::sync::atomic::Ordering::Release);
    }

    pub fn poll(self: Arc<Self>) -> bool {
        let waker = Waker::from(self.clone());
        let mut cx = Context::from_waker(&waker);
        // assume there is no other async runtime
        // and our runtime is single threaded
        let mut fut = self.future.lock().unwrap();
        match &mut *fut {
            Some(future) => {
                if future.as_mut().poll(&mut cx).is_ready() {
                    *fut = None;
                    self.join_state
                        .finished
                        .store(true, std::sync::atomic::Ordering::Release);
                    let mut waker = self.join_state.waker.lock().unwrap();
                    if let Some(w) = waker.take() {
                        w.wake();
                    }
                    true
                } else {
                    false
                }
            }
            None => true,
        }
    }
}

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        self.schedule();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.schedule();
    }
}

// JoinHandle and JoinState
// ----------------------------------------

pub struct JoinState {
    waker: CASGuard<Option<Waker>>,
    finished: AtomicBool,
}

impl JoinState {
    pub fn new() -> Self {
        Self {
            waker: CASGuard::new(None),
            finished: AtomicBool::new(false),
        }
    }
}

pub struct JoinHandle<T> {
    state: Arc<JoinState>,
    data: Arc<UnsafeCell<Option<T>>>,
}

unsafe impl<T: Send> Sync for JoinHandle<T> {}
unsafe impl<T: Send> Send for JoinHandle<T> {}

impl<T> Clone for JoinHandle<T> {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
            data: self.data.clone(),
        }
    }
}

impl<T> JoinHandle<T> {
    fn new(state: Arc<JoinState>) -> Self {
        Self {
            state,
            data: Arc::new(UnsafeCell::new(None)),
        }
    }
    fn complete(&self, data: T) {
        unsafe {
            *self.data.get() = Some(data);
        }
    }
    pub(in crate::tokyo) fn get_data(&self) -> Option<T> {
        if self
            .state
            .finished
            .load(std::sync::atomic::Ordering::Acquire)
        {
            unsafe { self.data.get().replace(None) }
        } else {
            None
        }
    }
    pub fn is_finished(&self) -> bool {
        self.state
            .finished
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl<T: Unpin> Future for JoinHandle<T> {
    type Output = T;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self
            .state
            .finished
            .load(std::sync::atomic::Ordering::Acquire)
        {
            unsafe {
                let data = self.data.get().replace(None).unwrap();
                Poll::Ready(data)
            }
        } else {
            // there is only one runtime
            let mut guard = self.state.waker.lock().unwrap();
            if guard.is_none() {
                let waker = cx.waker().clone();
                *guard = Some(waker);
            }
            Poll::Pending
        }
    }
}

use std::time::{Duration, Instant};

use tokyo::tokyo::{self};

fn main() {
    tokyo::init();
    let ins = Instant::now();
    let s = tokyo::block_run(async_main());
    println!("all {s}");
    println!("cost: {:?}", ins.elapsed());
}

async fn async_main() -> String {
    let ins = Instant::now();
    // for _ in 0..5 {
    // let handle = tokyo::spawn(sleep(Duration::from_secs(5)));
    // handle.await;
    tokyo::time::sleep(Duration::from_millis(1)).await;
    // }
    println!("async_main cost: {:?} expected: 1ms", ins.elapsed());
    // futures::future::join(
    //     tokyo::time::sleep(Duration::from_millis(2)),
    //     tokyo::time::sleep(Duration::from_millis(4)),
    // )
    // .await;
    // let handle = tokyo::spawn(output("123".to_string(), "456"));
    // let s = handle.await;
    // println!("s: {s}");
    "done".to_string()
}

// #[tokio::main]
// async fn main() {
//     let total = Instant::now();
//     // let mut handles = Vec::with_capacity(5);
//     let ins = Instant::now();
//     // for _ in 0..5 {
//     //     let handle = tokio::spawn(tokio::time::sleep(Duration::from_secs(1)));
//     //     tokio::time::sleep(Duration::from_secs(1)).await;
//     //     handles.push(handle);
//     // }
//     tokio::time::sleep(Duration::from_millis(1)).await;
//     println!("async_main cost: {:?} expected: 1ms", ins.elapsed());
//     let ins = Instant::now();
//     futures::future::join(
//         tokio::time::sleep(Duration::from_millis(2)),
//         tokio::time::sleep(Duration::from_millis(4)),
//     )
//     .await;
//     println!("join cost: {:?} expected: 4ms", ins.elapsed());
//     // futures::future::join_all(handles).await;
//     println!("total cost: {:?}", total.elapsed());
// }

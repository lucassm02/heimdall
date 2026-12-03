//! Benchmark utility: count cl100k_base tokens in an actual HTTP response body.
use std::io::{self, Read};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut body = String::new();
    io::stdin().read_to_string(&mut body)?;
    let tokenizer = tiktoken_rs::cl100k_base()?;
    println!("{}", tokenizer.count_ordinary(&body));
    Ok(())
}

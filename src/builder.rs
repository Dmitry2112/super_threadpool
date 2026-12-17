use std::io;

use crate::pool::{self, ThreadPool};

#[derive(Debug, Clone)]
pub struct ThreadPoolBuilder {
    size: Option<usize>,
    name_prefix: String,
    stack_size: Option<usize>,
}

impl Default for ThreadPoolBuilder {
    fn default() -> Self {
        Self {
            size: None,
            name_prefix: String::from("worker"),
            stack_size: None,
        }
    }
}

impl ThreadPoolBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn size(mut self, size: usize) -> Self {
        self.size = Some(size);
        self
    }

    pub fn name_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.name_prefix = prefix.into();
        self
    }

    pub fn stack_size(mut self, stack_size: usize) -> Self {
        self.stack_size = Some(stack_size);
        self
    }

    pub fn build(self) -> io::Result<ThreadPool> {
        let size = self.size.unwrap_or_else(default_thread_count);
        pool::build_pool(size, &self.name_prefix, self.stack_size)
    }
}

fn default_thread_count() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
}

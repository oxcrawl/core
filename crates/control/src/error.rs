use thiserror::Error;

#[derive(Debug, Error)]
pub enum ControlError {
    #[error("{0}")]
    Message(String),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

impl ControlError {
    pub fn msg(text: impl Into<String>) -> Self {
        Self::Message(text.into())
    }
}

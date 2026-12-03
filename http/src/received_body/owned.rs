use super::ReceivedBody;
use crate::{BodySource, Conn, Headers};
use atomic_waker::AtomicWaker;
use futures_lite::{AsyncRead, future::poll_fn};
use std::{
    fmt, io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

struct ReturnState<T: 'static> {
    body: Mutex<Option<ReceivedBody<'static, T>>>,
    waker: AtomicWaker,
}

pub(crate) struct ReturnBody<T: 'static>(Arc<ReturnState<T>>);

/// An owned request stream. Reading it to EOF or dropping it returns buffered
/// bytes and framing state to its connection before the next request is parsed.
pub struct OwnedRequestBody<T: 'static> {
    body: Option<ReceivedBody<'static, T>>,
    returned: Arc<ReturnState<T>>,
    trailers: Option<Headers>,
}

impl<T: 'static> fmt::Debug for OwnedRequestBody<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedRequestBody")
            .field("body", &self.body)
            .finish_non_exhaustive()
    }
}

impl<T: 'static> OwnedRequestBody<T> {
    /// Send and flush a pending `100 Continue` before final response headers.
    pub async fn send_continue(&mut self) -> io::Result<()>
    where
        T: AsyncRead + futures_lite::AsyncWrite + Send + Sync + Unpin,
    {
        if let Some(body) = self
            .body
            .as_mut()
            .filter(|body| body.send_100_continue_offset.is_some())
        {
            poll_fn(|cx| body.poll_continue(cx)).await?;
            poll_fn(|cx| Pin::new(body.transport.as_deref_mut().unwrap()).poll_flush(cx)).await?;
        }
        Ok(())
    }
    /// Set the maximum number of request bytes accepted by this reader.
    pub fn set_max_len(&mut self, max_len: u64) {
        if let Some(body) = &mut self.body {
            body.set_max_len(max_len);
        }
    }
    pub(crate) fn new(body: ReceivedBody<'static, T>) -> (Self, ReturnBody<T>) {
        let returned = Arc::new(ReturnState {
            body: Mutex::new(None),
            waker: AtomicWaker::new(),
        });
        (
            Self {
                body: Some(body),
                returned: returned.clone(),
                trailers: None,
            },
            ReturnBody(returned),
        )
    }

    fn restore(&mut self) {
        if let Some(body) = self.body.take() {
            self.trailers.clone_from(&body.trailers);
            *self.returned.body.lock().unwrap() = Some(body);
            self.returned.waker.wake();
        }
    }
}

impl<T: 'static> Drop for OwnedRequestBody<T> {
    fn drop(&mut self) {
        self.restore();
    }
}

impl<T: AsyncRead + futures_lite::AsyncWrite + Send + Sync + Unpin + 'static> AsyncRead
    for OwnedRequestBody<T>
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let Some(body) = self.body.as_mut() else {
            return Poll::Ready(Ok(0));
        };
        let result = Pin::new(body).poll_read(cx, buf);
        if matches!(result, Poll::Ready(Ok(0) | Err(_))) {
            self.restore();
        }
        result
    }
}

impl<T: AsyncRead + futures_lite::AsyncWrite + Send + Sync + Unpin + 'static> BodySource
    for OwnedRequestBody<T>
{
    fn trailers(mut self: Pin<&mut Self>) -> Option<Headers> {
        self.trailers.take()
    }
}

impl<T: 'static> ReturnBody<T> {
    pub(crate) async fn restore(self, conn: &mut Conn<T>) {
        let body = poll_fn(|cx| {
            self.0.waker.register(cx.waker());
            self.0
                .body
                .lock()
                .unwrap()
                .take()
                .map_or(Poll::Pending, Poll::Ready)
        })
        .await;
        conn.inner.buffer = body.buffer.unwrap_owned();
        conn.inner.request_body_state = body.state.unwrap_owned();
        conn.inner.request_trailers = body.trailers.unwrap_owned();
    }
}

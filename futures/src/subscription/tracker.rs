use crate::subscription::{Event, Hasher, Recipe};
use crate::{BoxFuture, MaybeSend};

use futures::channel::mpsc;
use futures::sink::{Sink, SinkExt};
use futures::stream::Stream;
use rustc_hash::FxHashMap;

use std::hash::Hasher as _;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

/// A registry of subscription streams.
///
/// If you have an application that continuously returns a [`Subscription`],
/// you can use a [`Tracker`] to keep track of the different recipes and keep
/// its executions alive.
///
/// [`Subscription`]: crate::Subscription
#[derive(Debug, Default)]
pub struct Tracker {
    subscriptions: FxHashMap<u64, Execution>,
    deliveries: Arc<Deliveries>,
}

#[derive(Debug)]
pub struct Execution {
    _cancel: futures::channel::oneshot::Sender<()>,
    listener: Option<mpsc::Sender<(Event, u64)>>,
}

/// The events broadcast to subscription listeners that their recipes are not
/// done with yet.
///
/// A delivery counts from the moment it is enqueued to a listener. It
/// settles exactly once:
///
/// - when its recipe polls its events again after taking it without making
///   an output from it (a filter that declined it),
/// - when the output its recipe made from it was sent to the runtime, or
///   dropped unsent,
/// - when the recipe drops its events, for a delivery still queued,
/// - when the forwarding of the recipe's outputs ends, is cancelled, or is
///   dropped, for the delivery taken last and not settled yet.
///
/// So once [`outstanding`](Self::outstanding) is observed at zero, every
/// output made from the events delivered before has reached the runtime.
/// This holds for recipes that make at most one output per event and send
/// it before they take another event: a recipe that buffers events has its
/// earlier deliveries settled before their outputs exist.
///
/// Deliveries of tagged events are also counted per tag and recipe, which is
/// how [`outstanding_tagged`](Self::outstanding_tagged) can name what holds
/// them.
#[derive(Debug, Default)]
pub struct Deliveries {
    outstanding: AtomicUsize,
    dropped: AtomicUsize,
    tagged: Mutex<Tagged>,
}

#[derive(Debug, Default)]
struct Tagged {
    outstanding: FxHashMap<Delivery, usize>,
    dropped: Vec<Delivery>,
}

/// A tagged event delivered to one recipe.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Delivery {
    /// The tag the event was broadcast with.
    pub tag: u64,
    /// The identity of the recipe: the hash the [`Tracker`] keys it by.
    pub recipe: u64,
}

impl Deliveries {
    /// The deliveries not settled yet.
    pub fn outstanding(&self) -> usize {
        self.outstanding.load(Ordering::SeqCst)
    }

    /// The events a listener refused because its queue was full.
    pub fn dropped(&self) -> usize {
        self.dropped.load(Ordering::SeqCst)
    }

    /// The tagged deliveries not settled yet, with how many of each.
    pub fn outstanding_tagged(&self) -> Vec<(Delivery, usize)> {
        let tagged = self.tagged.lock().expect("Lock tagged deliveries");

        let mut outstanding: Vec<_> = tagged
            .outstanding
            .iter()
            .map(|(delivery, count)| (*delivery, *count))
            .collect();

        outstanding.sort();
        outstanding
    }

    /// The tagged events a listener refused because its queue was full.
    pub fn dropped_tagged(&self) -> Vec<Delivery> {
        self.tagged
            .lock()
            .expect("Lock tagged deliveries")
            .dropped
            .clone()
    }

    fn reserve(&self, delivery: Delivery) {
        if delivery.tag != 0 {
            *self
                .tagged
                .lock()
                .expect("Lock tagged deliveries")
                .outstanding
                .entry(delivery)
                .or_default() += 1;
        }

        let _ = self.outstanding.fetch_add(1, Ordering::SeqCst);
    }

    fn settle(&self, delivery: Delivery) {
        if delivery.tag != 0 {
            let mut tagged = self.tagged.lock().expect("Lock tagged deliveries");

            if let Some(count) = tagged.outstanding.get_mut(&delivery) {
                *count -= 1;

                if *count == 0 {
                    let _ = tagged.outstanding.remove(&delivery);
                }
            }
        }

        let _ = self.outstanding.fetch_sub(1, Ordering::SeqCst);
    }

    fn refuse(&self, delivery: Delivery, is_full: bool) {
        if is_full {
            if delivery.tag != 0 {
                self.tagged
                    .lock()
                    .expect("Lock tagged deliveries")
                    .dropped
                    .push(delivery);
            }

            let _ = self.dropped.fetch_add(1, Ordering::SeqCst);
        }

        self.settle(delivery);
    }
}

/// The delivery a recipe took last and has not settled yet.
///
/// The counted stream and the future forwarding the recipe's output share it
/// (they run in one task, so it is never contended).
#[derive(Debug, Default)]
struct Taken {
    is_taken: AtomicBool,
    tag: AtomicU64,
}

impl Taken {
    fn take(&self) -> Option<u64> {
        self.is_taken
            .swap(false, Ordering::SeqCst)
            .then(|| self.tag.load(Ordering::SeqCst))
    }
}

/// The event stream a recipe reads, counting what it takes.
struct Counted {
    receiver: mpsc::Receiver<(Event, u64)>,
    deliveries: Arc<Deliveries>,
    taken: Arc<Taken>,
    recipe: u64,
}

impl Counted {
    fn settle_taken(&self) {
        if let Some(tag) = self.taken.take() {
            self.deliveries.settle(Delivery {
                tag,
                recipe: self.recipe,
            });
        }
    }
}

impl Stream for Counted {
    type Item = Event;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Event>> {
        self.settle_taken();

        match Pin::new(&mut self.receiver).poll_next(cx) {
            Poll::Ready(Some((event, tag))) => {
                self.taken.tag.store(tag, Ordering::SeqCst);
                self.taken.is_taken.store(true, Ordering::SeqCst);

                Poll::Ready(Some(event))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.receiver.close();

        // A broadcast that got in before the close may still be pushing its
        // event: the channel reports it as empty but not closed until it lands.
        loop {
            match self.receiver.try_recv() {
                Ok((_event, tag)) => {
                    self.deliveries.settle(Delivery {
                        tag,
                        recipe: self.recipe,
                    });
                }
                Err(mpsc::TryRecvError::Empty) => std::thread::yield_now(),
                Err(mpsc::TryRecvError::Closed) => break,
            }
        }
    }
}

/// The forwarding of a recipe's outputs, which owns the delivery the recipe
/// took last: a recipe may drop its events and still make an output from
/// the one it took, so that delivery settles only when its output was sent
/// or when the forwarding ends, is cancelled, or is dropped.
struct Forwarding {
    deliveries: Arc<Deliveries>,
    taken: Arc<Taken>,
    recipe: u64,
}

impl Drop for Forwarding {
    fn drop(&mut self) {
        if let Some(tag) = self.taken.take() {
            self.deliveries.settle(Delivery {
                tag,
                recipe: self.recipe,
            });
        }
    }
}

/// A delivery owned by the future forwarding the output made from it.
struct Held<'a> {
    deliveries: &'a Deliveries,
    delivery: Option<Delivery>,
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        if let Some(delivery) = self.delivery.take() {
            self.deliveries.settle(delivery);
        }
    }
}

impl Tracker {
    /// Creates a new empty [`Tracker`].
    pub fn new() -> Self {
        Self::default()
    }

    /// The [`Deliveries`] of the events this [`Tracker`] broadcasts.
    pub fn deliveries(&self) -> Arc<Deliveries> {
        self.deliveries.clone()
    }

    /// Updates the [`Tracker`] with the given [`Subscription`].
    ///
    /// A [`Subscription`] can cause new streams to be spawned or old streams
    /// to be closed.
    ///
    /// The [`Tracker`] keeps track of these streams between calls to this
    /// method:
    ///
    /// - If the provided [`Subscription`] contains a new [`Recipe`] that is
    ///   currently not being run, it will spawn a new stream and keep it alive.
    /// - On the other hand, if a [`Recipe`] is currently in execution and the
    ///   provided [`Subscription`] does not contain it anymore, then the
    ///   [`Tracker`] will close and drop the relevant stream.
    ///
    /// It returns a list of futures that need to be spawned to materialize
    /// the [`Tracker`] changes.
    ///
    /// [`Recipe`]: crate::subscription::Recipe
    /// [`Subscription`]: crate::Subscription
    pub fn update<Message, Receiver>(
        &mut self,
        recipes: impl Iterator<Item = Box<dyn Recipe<Output = Message>>>,
        receiver: Receiver,
    ) -> Vec<BoxFuture<()>>
    where
        Message: 'static + MaybeSend,
        Receiver: 'static + Sink<Message, Error = mpsc::SendError> + Unpin + MaybeSend + Clone,
    {
        self.update_with(recipes, receiver, None)
    }

    /// Updates the [`Tracker`] like [`update`](Self::update), passing every
    /// output a recipe makes from a tagged event through `tag`, together
    /// with the tag of that event.
    ///
    /// See [`broadcast_tagged`](Self::broadcast_tagged).
    pub fn update_tagged<Message, Receiver>(
        &mut self,
        recipes: impl Iterator<Item = Box<dyn Recipe<Output = Message>>>,
        receiver: Receiver,
        tag: fn(Message, u64) -> Message,
    ) -> Vec<BoxFuture<()>>
    where
        Message: 'static + MaybeSend,
        Receiver: 'static + Sink<Message, Error = mpsc::SendError> + Unpin + MaybeSend + Clone,
    {
        self.update_with(recipes, receiver, Some(tag))
    }

    fn update_with<Message, Receiver>(
        &mut self,
        recipes: impl Iterator<Item = Box<dyn Recipe<Output = Message>>>,
        receiver: Receiver,
        tag: Option<fn(Message, u64) -> Message>,
    ) -> Vec<BoxFuture<()>>
    where
        Message: 'static + MaybeSend,
        Receiver: 'static + Sink<Message, Error = mpsc::SendError> + Unpin + MaybeSend + Clone,
    {
        use futures::stream::StreamExt;

        let mut futures: Vec<BoxFuture<()>> = Vec::new();
        let mut alive = std::collections::HashSet::new();

        for recipe in recipes {
            let id = {
                let mut hasher = Hasher::default();
                recipe.hash(&mut hasher);

                hasher.finish()
            };

            let _ = alive.insert(id);

            if self.subscriptions.contains_key(&id) {
                continue;
            }

            let (cancel, mut canceled) = futures::channel::oneshot::channel();

            // TODO: Use bus if/when it supports async
            let (event_sender, event_receiver) = mpsc::channel(100);
            let taken = Arc::new(Taken::default());
            let deliveries = self.deliveries.clone();

            let mut receiver = receiver.clone();
            let mut stream = recipe.stream(
                Counted {
                    receiver: event_receiver,
                    deliveries: deliveries.clone(),
                    taken: taken.clone(),
                    recipe: id,
                }
                .boxed(),
            );

            let forwarding = Forwarding {
                deliveries: deliveries.clone(),
                taken: taken.clone(),
                recipe: id,
            };

            let future = async move {
                let _forwarding = forwarding;

                loop {
                    let select = futures::future::select(&mut canceled, stream.next());

                    match select.await {
                        futures::future::Either::Left(_)
                        | futures::future::Either::Right((None, _)) => break,
                        futures::future::Either::Right((Some(message), _)) => {
                            let held = Held {
                                deliveries: &deliveries,
                                delivery: taken.take().map(|tag| Delivery { tag, recipe: id }),
                            };

                            let message = match (tag, held.delivery) {
                                (Some(tag), Some(delivery)) if delivery.tag != 0 => {
                                    tag(message, delivery.tag)
                                }
                                _ => message,
                            };

                            let _ = receiver.send(message).await;

                            drop(held);
                        }
                    }
                }
            };

            let _ = self.subscriptions.insert(
                id,
                Execution {
                    _cancel: cancel,
                    listener: if event_sender.is_closed() {
                        None
                    } else {
                        Some(event_sender)
                    },
                },
            );

            futures.push(Box::pin(future));
        }

        self.subscriptions.retain(|id, _| alive.contains(id));

        futures
    }

    /// Broadcasts an event to the subscriptions currently alive.
    ///
    /// A subscription's [`Recipe::stream`] always receives a stream of events
    /// as input. This stream can be used by some subscription to listen to
    /// shell events.
    ///
    /// This method publishes the given event to all the subscription streams
    /// currently open.
    ///
    /// [`Recipe::stream`]: crate::subscription::Recipe::stream
    pub fn broadcast(&mut self, event: Event) {
        self.broadcast_tagged(event, 0);
    }

    /// Broadcasts an event like [`broadcast`](Self::broadcast), with a tag
    /// that every output a recipe makes from it carries (0 is no tag).
    ///
    /// The tag reaches the output through the function given to
    /// [`update_tagged`](Self::update_tagged).
    pub fn broadcast_tagged(&mut self, event: Event, tag: u64) {
        let deliveries = &self.deliveries;

        for (recipe, execution) in &mut self.subscriptions {
            let Some(listener) = execution.listener.as_mut() else {
                continue;
            };

            let delivery = Delivery {
                tag,
                recipe: *recipe,
            };

            deliveries.reserve(delivery);

            if let Err(error) = listener.try_send((event.clone(), tag)) {
                deliveries.refuse(delivery, error.is_full());

                log::warn!("Error sending event to subscription: {error:?}");
            }
        }
    }
}

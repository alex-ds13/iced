//! A headless emulator dispatches like a window and knows when its input has
//! settled.
use iced_test::Emulator;
use iced_test::core::event;
use iced_test::core::keyboard::{self, key};
use iced_test::core::layout;
use iced_test::core::mouse;
use iced_test::core::renderer;
use iced_test::core::time::{Duration, Instant};
use iced_test::core::widget::{self, Tree};
use iced_test::core::window;
use iced_test::core::{
    Element, Event, Layout, Length, Point, Rectangle, Settings, Shell, Size, Theme, Widget,
};
use iced_test::emulator::{self, Unsettled};
use iced_test::futures::backend::native::thread_pool;
use iced_test::futures::futures::channel::{mpsc, oneshot};
use iced_test::futures::futures::{self, StreamExt, stream};
use iced_test::futures::subscription::{self, EventStream, Hasher, Recipe};
use iced_test::futures::{BoxStream, Subscription};
use iced_test::instruction::{self, Instruction};
use iced_test::program::Program;
use iced_test::runtime::Task;

use iced_widget::{Column, text_input};

use std::future::Future;
use std::hash::Hash;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

const TIMEOUT: Duration = Duration::from_secs(10);
const SIZE: Size = Size::new(400.0, 300.0);
const GROWN: Size = Size::new(320.0, 240.0);

#[derive(Debug, Clone)]
enum Message {
    Start,
    Done,
    Close,
    Typed(String),
    LateTyped(String),
    Seen(String, event::Status),
    Late,
    Pressed(usize),
    Sleep,
    Unsubscribe,
    StuckClose,
    ChainA,
    ChainB,
    ChainC,
    Yield,
    Yielded,
    Go,
    Mount,
    Redrawn,
    Burst,
    Grow,
    KnowWindow(window::Id),
    Maximize,
    Flood,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Redraw {
    #[default]
    Quiet,
    Once,
    Always,
    Grow,
    Ask,
    Maximize,
}

#[derive(Default)]
struct State {
    modal: bool,
    late: bool,
    stall: bool,
    paused: bool,
    sleepy: bool,
    stuck: bool,
    one_shot: bool,
    watch_keys: bool,
    redraw: Redraw,
    log: Vec<&'static str>,
    input: String,
    late_input: String,
    seen: Vec<(String, event::Status)>,
    closes: usize,
    pressed: Vec<usize>,
    mounted: bool,
    redrawn: usize,
    bursts: usize,
    grown: bool,
    window: Option<window::Id>,
    maximize_sent: bool,
}

/// A door a task or a recipe waits behind until the test opens it.
#[derive(Clone, Default)]
struct Gate(Arc<Mutex<GateState>>);

#[derive(Default)]
struct GateState {
    is_open: bool,
    waiters: Vec<oneshot::Sender<()>>,
}

impl Gate {
    fn wait(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        let (sender, receiver) = oneshot::channel();
        let mut state = self.0.lock().unwrap();

        if state.is_open {
            let _ = sender.send(());
        } else {
            state.waiters.push(sender);
        }

        async move {
            let _ = receiver.await;
        }
    }

    fn open(&self) {
        let mut state = self.0.lock().unwrap();
        state.is_open = true;

        for waiter in state.waiters.drain(..) {
            let _ = waiter.send(());
        }
    }
}

#[derive(Clone, Default)]
struct Gates {
    late: Gate,
    stall: Gate,
    sleepy: Gate,
    task: Gate,
    chain_a: Gate,
    chain_b: Gate,
    one_shot: Gate,
    flood: Gate,
    made: Arc<AtomicUsize>,
    views: Arc<AtomicUsize>,
    flood_dropped: Arc<AtomicBool>,
}

struct App {
    setup: fn(&mut State),
    gates: Gates,
}

impl App {
    fn new(setup: fn(&mut State)) -> Self {
        Self {
            setup,
            gates: Gates::default(),
        }
    }
}

fn character(event: &subscription::Event) -> Option<String> {
    match event {
        subscription::Event::Interaction {
            event:
                Event::Keyboard(keyboard::Event::KeyPressed {
                    key: keyboard::Key::Character(character),
                    ..
                }),
            ..
        } => Some(character.to_string()),
        _ => None,
    }
}

/// Takes its key and sends `Late` once its gate opens.
struct Late {
    key: &'static str,
    gate: Gate,
}

impl Recipe for Late {
    type Output = Message;

    fn hash(&self, state: &mut Hasher) {
        ("late", self.key).hash(state);
    }

    fn stream(self: Box<Self>, input: EventStream) -> BoxStream<Message> {
        let Late { key, gate } = *self;

        input
            .filter_map(move |event| futures::future::ready(character(&event).filter(|c| c == key)))
            .then(move |_| {
                let wait = gate.wait();

                async move {
                    wait.await;
                    Message::Late
                }
            })
            .boxed()
    }
}

/// Answers every `p` with `Pressed(n)`, counting what it made.
struct Counter(Arc<AtomicUsize>);

impl Recipe for Counter {
    type Output = Message;

    fn hash(&self, state: &mut Hasher) {
        "counter".hash(state);
    }

    fn stream(self: Box<Self>, input: EventStream) -> BoxStream<Message> {
        let made = self.0;

        input
            .filter_map(|event| futures::future::ready(character(&event).filter(|c| c == "p")))
            .map(move |_| Message::Pressed(made.fetch_add(1, Ordering::SeqCst) + 1))
            .boxed()
    }
}

/// Does not read its events until its gate opens.
struct Sleepy(Gate);

impl Recipe for Sleepy {
    type Output = Message;

    fn hash(&self, state: &mut Hasher) {
        "sleepy".hash(state);
    }

    fn stream(self: Box<Self>, input: EventStream) -> BoxStream<Message> {
        let gate = self.0;

        stream::once(async move {
            gate.wait().await;
            input
        })
        .flatten()
        .filter_map(|event| futures::future::ready(character(&event).map(|_| Message::Late)))
        .boxed()
    }
}

/// Takes one `o`, drops its events, and answers the key once its gate
/// opens.
struct OneShot(Gate);

impl Recipe for OneShot {
    type Output = Message;

    fn hash(&self, state: &mut Hasher) {
        "one-shot".hash(state);
    }

    fn stream(self: Box<Self>, input: EventStream) -> BoxStream<Message> {
        let gate = self.0;

        stream::once(async move {
            let mut input = input;

            while let Some(event) = input.next().await {
                if character(&event).as_deref() == Some("o") {
                    break;
                }
            }

            drop(input);
            gate.wait().await;

            Message::Start
        })
        .boxed()
    }
}

/// Sets its flag when the stream holding it is dropped.
struct Sentinel(Arc<AtomicBool>);

impl Drop for Sentinel {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Takes one `k`, answers it, and never reads its events again.
struct Stuck;

impl Recipe for Stuck {
    type Output = Message;

    fn hash(&self, state: &mut Hasher) {
        "stuck".hash(state);
    }

    fn stream(self: Box<Self>, input: EventStream) -> BoxStream<Message> {
        input
            .filter_map(|event| {
                futures::future::ready(
                    character(&event)
                        .filter(|c| c == "k")
                        .map(|_| Message::StuckClose),
                )
            })
            .take(1)
            .chain(stream::pending())
            .boxed()
    }
}

fn modal_key(event: keyboard::Event) -> Option<Message> {
    match event {
        keyboard::Event::KeyPressed {
            key: keyboard::Key::Named(key::Named::Enter),
            ..
        } => Some(Message::Start),
        keyboard::Event::KeyPressed {
            key: keyboard::Key::Named(key::Named::Escape),
            ..
        } => Some(Message::Close),
        _ => None,
    }
}

fn seen_window(event: Event, status: event::Status, _window: window::Id) -> Option<Message> {
    let what = match event {
        Event::Window(window::Event::CloseRequested) => "close requested",
        Event::Window(window::Event::Focused) => "focused",
        Event::Window(window::Event::Unfocused) => "unfocused",
        _ => return None,
    };

    Some(Message::Seen(what.to_owned(), status))
}

fn seen_key(event: Event, status: event::Status, _window: window::Id) -> Option<Message> {
    match event {
        Event::Keyboard(keyboard::Event::KeyPressed {
            key: keyboard::Key::Character(character),
            ..
        }) => Some(Message::Seen(format!("key {character}"), status)),
        _ => None,
    }
}

/// A task that is pending once, then ready.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = Message;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Message> {
        if self.0 {
            Poll::Ready(Message::Yielded)
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

impl Program for App {
    type State = State;
    type Message = Message;
    type Theme = Theme;
    type Renderer = iced_test::renderer::Renderer;
    type Executor = thread_pool::Executor;

    fn name() -> &'static str {
        "headless"
    }

    fn settings(&self) -> Settings {
        Settings::default()
    }

    fn window(&self) -> Option<window::Settings> {
        None
    }

    fn boot(&self) -> (State, Task<Message>) {
        let mut state = State::default();
        (self.setup)(&mut state);

        (state, Task::none())
    }

    fn update(&self, state: &mut State, message: Message) -> Task<Message> {
        match message {
            Message::Start => {
                state.log.push("start");

                let wait = self.gates.task.wait();

                Task::future(async move {
                    wait.await;
                    Message::Done
                })
            }
            Message::Done => {
                state.log.push("done");
                Task::none()
            }
            Message::Close => {
                state.modal = false;
                state.closes += 1;
                Task::none()
            }
            Message::Typed(value) => {
                state.input = value;
                Task::none()
            }
            Message::LateTyped(value) => {
                state.late_input = value;
                Task::none()
            }
            Message::Seen(what, status) => {
                state.seen.push((what, status));
                Task::none()
            }
            Message::Late => {
                state.log.push("late");
                Task::none()
            }
            Message::Pressed(count) => {
                state.pressed.push(count);
                Task::none()
            }
            Message::Sleep => {
                state.sleepy = true;
                Task::none()
            }
            Message::Unsubscribe => {
                state.late = false;
                state.stall = false;
                state.paused = false;
                state.sleepy = false;
                state.stuck = false;
                Task::none()
            }
            Message::StuckClose => {
                state.stuck = false;
                state.closes += 1;
                Task::none()
            }
            Message::ChainA => {
                state.log.push("a");

                let wait = self.gates.chain_a.wait();

                Task::future(async move {
                    wait.await;
                    Message::ChainB
                })
            }
            Message::ChainB => {
                state.log.push("b");

                let wait = self.gates.chain_b.wait();

                Task::future(async move {
                    wait.await;
                    Message::ChainC
                })
            }
            Message::ChainC => {
                state.log.push("c");
                Task::none()
            }
            Message::Yield => {
                state.log.push("yield");
                Task::future(YieldOnce(false))
            }
            Message::Yielded => {
                state.log.push("yielded");
                Task::none()
            }
            Message::Go => Task::batch([
                Task::done(Message::Mount),
                iced_test::runtime::widget::operation::focus("late"),
            ]),
            Message::Mount => {
                state.mounted = true;
                Task::none()
            }
            Message::Redrawn => {
                state.redrawn += 1;
                Task::none()
            }
            Message::Burst => {
                state.log.push("burst");
                state.bursts += 1;
                Task::none()
            }
            Message::Grow => {
                state.grown = true;

                iced_test::runtime::window::oldest()
                    .and_then(|id| iced_test::runtime::window::resize(id, GROWN))
            }
            Message::KnowWindow(id) => {
                state.window = Some(id);
                Task::none()
            }
            Message::Maximize => {
                state.maximize_sent = true;

                let id = state.window.expect("The window is known");
                iced_test::runtime::window::maximize(id, true)
            }
            Message::Flood => {
                let wait = self.gates.flood.wait();
                let sentinel = Sentinel(self.gates.flood_dropped.clone());

                let flood = stream::unfold(
                    (sentinel, Some(wait), 0),
                    |(sentinel, wait, count)| async move {
                        if let Some(wait) = wait {
                            wait.await;
                        }

                        Some((Message::Pressed(count), (sentinel, None, count + 1)))
                    },
                );

                Task::run(flood, |message| message)
            }
        }
    }

    fn view<'a>(
        &self,
        state: &'a State,
        _window: window::Id,
    ) -> impl Widget<Message, Theme, Self::Renderer> + 'a {
        let _ = self.gates.views.fetch_add(1, Ordering::SeqCst);

        let announce = match state.redraw {
            Redraw::Once if state.redrawn == 0 => Announce::publish(Message::Redrawn),
            Redraw::Always => Announce::publish(Message::Burst),
            Redraw::Grow if !state.grown => Announce::publish(Message::Grow),
            Redraw::Maximize if !state.maximize_sent => Announce::publish(Message::Maximize),
            Redraw::Ask => Announce {
                message: None,
                ask: true,
            },
            _ => Announce {
                message: None,
                ask: false,
            },
        };

        let mut children: Vec<Element<'a, Message, Theme, Self::Renderer>> = vec![
            text_input("", &state.input)
                .id("field")
                .on_input(Message::Typed)
                ._boxed(),
        ];

        if state.mounted {
            children.push(
                text_input("", &state.late_input)
                    .id("late")
                    .on_input(Message::LateTyped)
                    ._boxed(),
            );
        }

        children.push(announce._boxed());

        Column::with_children(children)
    }

    fn subscription(&self, state: &State) -> Subscription<Message> {
        let mut subscriptions = vec![iced_test::futures::event::listen_with(seen_window)];

        if state.watch_keys {
            subscriptions.push(iced_test::futures::event::listen_with(seen_key));
        }

        if state.modal {
            subscriptions.push(iced_test::futures::keyboard::listen().filter_map(modal_key));
        }

        if state.late {
            subscriptions.push(subscription::from_recipe(Late {
                key: "l",
                gate: self.gates.late.clone(),
            }));
        }

        if state.stall {
            subscriptions.push(subscription::from_recipe(Late {
                key: "s",
                gate: self.gates.stall.clone(),
            }));
        }

        if state.paused {
            subscriptions.push(subscription::from_recipe(Counter(self.gates.made.clone())));
        }

        if state.sleepy {
            subscriptions.push(subscription::from_recipe(Sleepy(self.gates.sleepy.clone())));
        }

        if state.stuck {
            subscriptions.push(subscription::from_recipe(Stuck));
        }

        if state.one_shot {
            subscriptions.push(subscription::from_recipe(OneShot(
                self.gates.one_shot.clone(),
            )));
        }

        Subscription::batch(subscriptions)
    }
}

/// Publishes its message on every redraw, and asks for the next frame when
/// told to.
struct Announce {
    message: Option<Message>,
    ask: bool,
}

impl Announce {
    fn publish(message: Message) -> Self {
        Self {
            message: Some(message),
            ask: false,
        }
    }
}

impl widget::Meta for Announce {}

impl<Renderer> Widget<Message, Theme, Renderer> for Announce
where
    Renderer: iced_test::core::Renderer,
{
    fn size(&self) -> Size<Length> {
        Size::new(Length::Fixed(10.0), Length::Fixed(10.0))
    }

    fn layout(&mut self, tree: &mut Tree, _renderer: &Renderer, limits: &layout::Limits) {
        tree.size = layout::atomic(limits, Length::Fixed(10.0), Length::Fixed(10.0));
    }

    fn draw(
        &self,
        _tree: &Tree,
        _renderer: &mut Renderer,
        _theme: &Theme,
        _style: &renderer::Style,
        _layout: Layout,
        _cursor: mouse::Cursor,
        _viewport: &Rectangle,
    ) {
    }

    fn update(
        &mut self,
        _tree: &mut Tree,
        event: &Event,
        _layout: Layout,
        _cursor: mouse::Cursor,
        _renderer: &Renderer,
        shell: &mut Shell<'_, Message>,
        _viewport: &Rectangle,
    ) {
        if let Event::Window(window::Event::RedrawRequested(_)) = event {
            if let Some(message) = &self.message {
                shell.publish(message.clone());
            }

            if self.ask {
                shell.request_redraw();
            }
        }
    }
}

fn boot(app: &App) -> Emulator<App> {
    Emulator::headless(app, SIZE)
}

fn draw(emulator: &mut Emulator<App>, app: &App) {
    let _ = emulator.redraw(app, Instant::now());
}

fn settle(emulator: &mut Emulator<App>, app: &App) {
    emulator
        .settle(app, &[], TIMEOUT, draw)
        .expect("The emulator settles");
}

fn press(key: keyboard::Key) -> Event {
    let text = match &key {
        keyboard::Key::Character(character) => Some(character.clone()),
        _ => None,
    };

    Event::Keyboard(keyboard::Event::KeyPressed {
        key: key.clone(),
        modified_key: key,
        physical_key: key::Physical::Unidentified(key::NativeCode::Unidentified),
        location: keyboard::Location::Standard,
        modifiers: keyboard::Modifiers::default(),
        text,
        repeat: false,
    })
}

fn character_key(character: &str) -> Event {
    press(keyboard::Key::Character(character.into()))
}

fn named_key(named: key::Named) -> Event {
    press(keyboard::Key::Named(named))
}

fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + TIMEOUT;

    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::yield_now();
    }
}

#[test]
fn a_key_a_subscription_takes_reaches_update_before_the_input_fence_completes() {
    let app = App::new(|state| state.modal = true);
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    let id = emulator.dispatch(&app, named_key(key::Named::Enter));

    assert!(emulator.state().log.is_empty());

    settle(&mut emulator, &app);

    assert_eq!(emulator.state().log, ["start"]);
    assert_eq!(emulator.pending_tasks(id), 1);
}

#[test]
fn a_late_consumer_is_seen_by_the_input_fence() {
    let app = App::new(|state| state.late = true);
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    let id = emulator.dispatch(&app, character_key("l"));

    let gate = app.gates.late.clone();
    let mut held = None;

    emulator
        .settle(&app, &[], TIMEOUT, |emulator, app| {
            if held.is_none() {
                held = Some(emulator.outstanding(&[]).by_recipe);
                gate.open();
            }

            draw(emulator, app);
        })
        .expect("The emulator settles");

    let held = held.expect("A frame was drawn");

    assert!(held.iter().any(|(delivery, _)| delivery.tag == id));
    assert_eq!(emulator.state().log, ["late"]);
}

#[test]
fn a_key_the_top_modal_filters_out_completes() {
    let app = App::new(|state| state.modal = true);
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    let _ = emulator.dispatch(&app, character_key("a"));
    settle(&mut emulator, &app);

    assert!(emulator.state().modal);
    assert_eq!(emulator.state().closes, 0);
    assert!(emulator.state().log.is_empty());
}

#[test]
fn escape_that_closes_the_modal_its_subscription_took_it_from_completes_with_one_close() {
    let app = App::new(|state| state.modal = true);
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    let _ = emulator.dispatch(&app, named_key(key::Named::Escape));
    settle(&mut emulator, &app);

    assert!(!emulator.state().modal);
    assert_eq!(emulator.state().closes, 1);

    let _ = emulator.dispatch(&app, named_key(key::Named::Escape));
    settle(&mut emulator, &app);

    assert_eq!(emulator.state().closes, 1);
}

#[test]
fn several_events_in_one_dispatch_share_one_update_of_the_user_interface() {
    let app = App::new(|_| {});
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    for event in [
        Event::Mouse(mouse::Event::CursorMoved {
            position: Point::new(10.0, 10.0),
        }),
        Event::Mouse(mouse::Event::ButtonPressed(mouse::Button::Left)),
        Event::Mouse(mouse::Event::ButtonReleased(mouse::Button::Left)),
    ] {
        let _ = emulator.dispatch(&app, event);
        settle(&mut emulator, &app);
    }

    let views = app.gates.views.load(Ordering::SeqCst);
    let id = emulator.dispatch_all(&app, &[character_key("a"), character_key("b")]);

    assert_eq!(app.gates.views.load(Ordering::SeqCst) - views, 1);

    settle(&mut emulator, &app);

    assert_eq!(emulator.state().input, "ab");
    assert_eq!(emulator.pending_tasks(id), 0);
}

#[test]
fn a_recipe_cancelled_with_an_event_still_queued_completes() {
    let app = App::new(|_| {});
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    let _ = emulator.send(&app, Message::Sleep);
    let id = emulator.dispatch(&app, character_key("z"));

    assert!(
        emulator
            .outstanding(&[])
            .by_recipe
            .iter()
            .any(|(delivery, _)| delivery.tag == id)
    );

    let _ = emulator.send(&app, Message::Unsubscribe);
    settle(&mut emulator, &app);

    assert_eq!(emulator.outstanding_deliveries(), 0);
    assert!(emulator.state().log.is_empty());
}

#[test]
fn a_recipe_cancelled_after_forwarding_its_output_and_before_its_next_poll_completes() {
    let app = App::new(|state| state.stuck = true);
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    let _ = emulator.dispatch(&app, character_key("k"));
    let _ = emulator.dispatch(&app, character_key("k"));
    settle(&mut emulator, &app);

    assert!(!emulator.state().stuck);
    assert_eq!(emulator.state().closes, 1);
    assert_eq!(emulator.outstanding_deliveries(), 0);
}

#[test]
fn a_send_paused_across_the_removal_of_its_subscription_reaches_update_once() {
    let app = App::new(|state| state.paused = true);
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    emulator.set_queue_capacity(1);

    let _ = emulator.dispatch(&app, character_key("p"));
    let _ = emulator.dispatch(&app, character_key("p"));

    wait_until(
        "the first output queued and only the second one held",
        || {
            app.gates.made.load(Ordering::SeqCst) == 2
                && emulator.queued() == 1
                && emulator.outstanding_deliveries() == 1
        },
    );

    assert_eq!(emulator.outstanding(&[]).by_recipe.len(), 1);

    let _ = emulator.send(&app, Message::Unsubscribe);
    assert!(!emulator.state().paused);

    settle(&mut emulator, &app);

    assert_eq!(emulator.state().pressed, [1, 2]);
    assert_eq!(emulator.outstanding_deliveries(), 0);
}

#[test]
fn a_recipe_that_stalls_after_taking_an_event_holds_the_fence_and_is_named() {
    let app = App::new(|state| state.stall = true);
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    let id = emulator.dispatch(&app, character_key("s"));

    let error = emulator
        .settle(&app, &[], Duration::from_millis(300), draw)
        .expect_err("A stalled recipe holds the fence");

    let Unsettled::Deadline { outstanding, .. } = &error else {
        panic!("Expected a deadline, got {error}");
    };

    let (held, count) = outstanding
        .by_recipe
        .iter()
        .find(|(delivery, _)| delivery.tag == id)
        .expect("The key is held");

    assert_eq!(*count, 1);
    assert!(
        outstanding
            .by_recipe
            .iter()
            .all(|(delivery, _)| delivery.recipe == held.recipe)
    );
    assert!(
        error
            .to_string()
            .contains(&format!("dispatch {id} held by recipe"))
    );
    assert!(emulator.state().log.is_empty());
}

#[test]
fn a_full_listener_queue_fails_the_fence_as_dropped_input() {
    let app = App::new(|_| {});
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    let _ = emulator.send(&app, Message::Sleep);

    for _ in 0..110 {
        let _ = emulator.dispatch(&app, character_key("z"));
    }

    let error = emulator
        .settle(&app, &[], TIMEOUT, draw)
        .expect_err("A dropped event fails the fence");

    let Unsettled::Dropped { outstanding } = &error else {
        panic!("Expected dropped input, got {error}");
    };

    assert!(outstanding.dropped > 0);
    assert_eq!(outstanding.dropped, outstanding.dropped_by_recipe.len());
}

#[test]
fn a_key_whose_message_starts_a_delayed_task_keeps_a_negative_check_waiting() {
    let app = App::new(|state| state.modal = true);
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    let id = emulator.dispatch(&app, named_key(key::Named::Enter));

    let gate = app.gates.task.clone();
    let mut pending = None;

    emulator
        .settle(&app, &[id], TIMEOUT, |emulator, app| {
            if pending.is_none() && emulator.state().log == ["start"] {
                pending = Some(emulator.pending_tasks(id));
                gate.open();
            }

            draw(emulator, app);
        })
        .expect("The emulator settles");

    assert_eq!(pending, Some(1));
    assert_eq!(emulator.state().log, ["start", "done"]);
    assert_eq!(emulator.pending_tasks(id), 0);
}

#[test]
fn a_tasks_final_output_that_starts_another_task_under_the_same_id_keeps_it_pending() {
    let app = App::new(|_| {});
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    let id = emulator.send(&app, Message::ChainA);

    let gates = app.gates.clone();
    let mut seen = Vec::new();

    emulator
        .settle(&app, &[id], TIMEOUT, |emulator, app| {
            let log = emulator.state().log.clone();
            seen.push((log.clone(), emulator.pending_tasks(id)));

            match log.as_slice() {
                ["a"] => gates.chain_a.open(),
                ["a", "b"] => gates.chain_b.open(),
                _ => {}
            }

            draw(emulator, app);
        })
        .expect("The emulator settles");

    assert_eq!(emulator.state().log, ["a", "b", "c"]);
    assert_eq!(emulator.pending_tasks(id), 0);
    assert!(
        seen.iter()
            .any(|(log, pending)| log == &["a", "b"] && *pending >= 1)
    );
    assert!(
        seen.iter()
            .filter(|(log, _)| log.len() < 3)
            .all(|(_, pending)| *pending >= 1)
    );
}

#[test]
fn a_ready_later_batch_cannot_overtake_a_frame() {
    let app = App::new(|_| {});
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    let _ = emulator.send(&app, Message::Yield);

    wait_until("the output and the end of the task", || {
        emulator.queued() == 2
    });

    let mut frames = Vec::new();

    emulator
        .settle(&app, &[], TIMEOUT, |emulator, app| {
            frames.push(emulator.state().log.clone());
            draw(emulator, app);
        })
        .expect("The emulator settles");

    assert_eq!(frames, [vec!["yield"], vec!["yield", "yielded"]]);
}

#[test]
fn an_operation_finds_its_target_mounted_by_ready_output_of_the_same_batch() {
    let app = App::new(|_| {});
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    let _ = emulator.send(&app, Message::Go);
    settle(&mut emulator, &app);

    assert!(emulator.state().mounted);

    let _ = emulator.dispatch(&app, character_key("x"));
    settle(&mut emulator, &app);

    assert_eq!(emulator.state().late_input, "x");
    assert_eq!(emulator.state().input, "");
}

#[test]
fn window_events_go_through_the_user_interface_and_the_subscriptions_with_their_status() {
    let app = App::new(|state| state.watch_keys = true);
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    for event in [
        window::Event::CloseRequested,
        window::Event::Unfocused,
        window::Event::Focused,
    ] {
        let _ = emulator.dispatch(&app, Event::Window(event));
        settle(&mut emulator, &app);
    }

    let _ = emulator.dispatch(&app, character_key("a"));
    settle(&mut emulator, &app);

    for event in [
        Event::Mouse(mouse::Event::CursorMoved {
            position: Point::new(10.0, 10.0),
        }),
        Event::Mouse(mouse::Event::ButtonPressed(mouse::Button::Left)),
        Event::Mouse(mouse::Event::ButtonReleased(mouse::Button::Left)),
    ] {
        let _ = emulator.dispatch(&app, event);
        settle(&mut emulator, &app);
    }

    let _ = emulator.dispatch(&app, character_key("b"));
    settle(&mut emulator, &app);

    let seen: Vec<_> = emulator
        .state()
        .seen
        .iter()
        .map(|(what, status)| (what.as_str(), *status))
        .collect();

    assert_eq!(
        seen,
        [
            ("close requested", event::Status::Ignored),
            ("unfocused", event::Status::Ignored),
            ("focused", event::Status::Captured),
            ("key a", event::Status::Ignored),
            ("key b", event::Status::Captured),
        ]
    );
    assert_eq!(emulator.state().input, "b");
}

#[test]
fn a_message_published_by_a_redraw_reaches_update() {
    let app = App::new(|state| state.redraw = Redraw::Once);
    let mut emulator = boot(&app);

    let frame = emulator.redraw(&app, Instant::now());

    assert_eq!(frame.messages, 1);
    assert_eq!(emulator.state().redrawn, 1);
    assert!(!emulator.frame_owed());
}

#[test]
fn a_resize_started_during_a_redraw_lands_after_that_draw() {
    let app = App::new(|state| state.redraw = Redraw::Grow);
    let mut emulator = boot(&app);

    let _ = emulator.redraw(&app, Instant::now());

    assert!(emulator.state().grown);
    assert_eq!(emulator.size(), SIZE);

    settle(&mut emulator, &app);

    assert_eq!(emulator.size(), GROWN);
}

#[test]
fn the_next_redraw_is_what_the_user_interface_asked_for() {
    let app = App::new(|state| state.redraw = Redraw::Ask);
    let mut emulator = boot(&app);

    let frame = emulator.redraw(&app, Instant::now());

    assert_eq!(frame.next, window::RedrawRequest::NextFrame);
    assert_eq!(emulator.redraw_request(), window::RedrawRequest::NextFrame);

    let app = App::new(|_| {});
    let mut emulator = boot(&app);

    let frame = emulator.redraw(&app, Instant::now());

    assert_eq!(frame.next, window::RedrawRequest::Wait);
    assert_eq!(emulator.redraw_request(), window::RedrawRequest::Wait);
}

#[test]
fn the_redraw_round_cap_leaves_messages_for_the_next_batch_and_keeps_the_frame_owed() {
    let app = App::new(|state| state.redraw = Redraw::Always);
    let mut emulator = boot(&app);

    let frame = emulator.redraw(&app, Instant::now());

    assert_eq!(frame.messages, 3);
    assert_eq!(emulator.state().bursts, 2);
    assert!(emulator.frame_owed());

    let batch = emulator.drain_batch(&app);

    assert_eq!(batch.messages, 1);
    assert_eq!(emulator.state().bursts, 3);
    assert!(emulator.frame_owed());
}

#[test]
fn an_instruction_goes_through_the_subscriptions_of_a_caller_driven_emulator() {
    let app = App::new(|state| state.modal = true);
    let (sender, mut receiver) = mpsc::channel(16);
    let mut emulator = Emulator::new(sender, &app, emulator::Mode::Zen, SIZE);

    let mut is_ready = false;

    let mut pump = |emulator: &mut Emulator<App>, is_ready: &mut bool| match receiver.try_recv() {
        Ok(emulator::Event::Action(action)) => emulator.perform(&app, action),
        Ok(emulator::Event::Ready) => *is_ready = true,
        Ok(emulator::Event::Failed(instruction)) => panic!("{instruction} failed"),
        Err(_) => std::thread::yield_now(),
    };

    let deadline = Instant::now() + TIMEOUT;

    while !is_ready {
        assert!(Instant::now() < deadline, "timed out booting");
        pump(&mut emulator, &mut is_ready);
    }

    is_ready = false;

    emulator.run(
        &app,
        &Instruction::Interact(instruction::Interaction::Keyboard(
            instruction::Keyboard::Press(instruction::Key::Escape),
        )),
    );

    while !is_ready || emulator.state().closes == 0 {
        assert!(Instant::now() < deadline, "timed out running");
        pump(&mut emulator, &mut is_ready);
    }

    assert!(!emulator.state().modal);
    assert_eq!(emulator.state().closes, 1);
}

#[test]
fn a_recipe_that_drops_its_events_holds_the_key_it_took_until_its_output_is_sent() {
    let app = App::new(|state| state.one_shot = true);
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    let id = emulator.dispatch(&app, character_key("o"));

    let error = emulator
        .settle(&app, &[], Duration::from_millis(300), draw)
        .expect_err("The key is held until its output is sent");

    let Unsettled::Deadline { outstanding, .. } = &error else {
        panic!("Expected a deadline, got {error}");
    };

    assert!(
        outstanding
            .by_recipe
            .iter()
            .any(|(delivery, _)| delivery.tag == id)
    );
    assert!(emulator.state().log.is_empty());

    app.gates.one_shot.open();
    settle(&mut emulator, &app);

    assert_eq!(emulator.state().log, ["start"]);
    assert_eq!(emulator.pending_tasks(id), 1);
}

#[test]
fn a_sender_waiting_on_a_full_queue_ends_when_the_emulator_goes() {
    let app = App::new(|_| {});
    let mut emulator = boot(&app);
    settle(&mut emulator, &app);

    emulator.set_queue_capacity(4);

    let _ = emulator.send(&app, Message::Flood);
    app.gates.flood.open();

    wait_until("a full queue", || emulator.queued() >= 4);

    drop(emulator);

    wait_until("the flood to be dropped", || {
        app.gates.flood_dropped.load(Ordering::SeqCst)
    });
}

#[test]
fn a_capped_redraws_leftovers_reach_update_before_a_later_send() {
    let app = App::new(|state| state.redraw = Redraw::Always);
    let mut emulator = boot(&app);

    let _ = emulator.redraw(&app, Instant::now());
    let _ = emulator.send(&app, Message::Late);

    assert_eq!(emulator.state().log, ["burst", "burst", "burst", "late"]);
}

#[test]
fn a_ready_window_setter_started_during_a_redraw_lands_after_that_draw() {
    let app = App::new(|state| state.redraw = Redraw::Maximize);
    let mut emulator = boot(&app);

    let _ = emulator.send(&app, Message::KnowWindow(emulator.window_id()));
    let _ = emulator.redraw(&app, Instant::now());

    assert!(emulator.state().maximize_sent);
    assert!(!emulator.window_state().is_maximized);

    settle(&mut emulator, &app);

    assert!(emulator.window_state().is_maximized);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tagged {
    Clicked,
    Ready,
    Later,
    Sent,
    SentReady,
    Watch,
    Ticked,
}

#[derive(Default)]
struct TaggedState {
    watch: bool,
    seen: Vec<(Tagged, Option<emulator::DispatchId>)>,
}

/// Records the dispatch each message carries into `update`.
#[derive(Default)]
struct Tagging {
    later: Gate,
}

/// Sends `Ticked` once, without taking any event.
struct Eventless;

impl Recipe for Eventless {
    type Output = Tagged;

    fn hash(&self, state: &mut Hasher) {
        "eventless".hash(state);
    }

    fn stream(self: Box<Self>, _input: EventStream) -> BoxStream<Tagged> {
        stream::once(async { Tagged::Ticked }).boxed()
    }
}

impl Program for Tagging {
    type State = TaggedState;
    type Message = Tagged;
    type Theme = Theme;
    type Renderer = iced_test::renderer::Renderer;
    type Executor = thread_pool::Executor;

    fn name() -> &'static str {
        "tagging"
    }

    fn settings(&self) -> Settings {
        Settings::default()
    }

    fn window(&self) -> Option<window::Settings> {
        None
    }

    fn boot(&self) -> (TaggedState, Task<Tagged>) {
        (TaggedState::default(), Task::none())
    }

    fn update(&self, state: &mut TaggedState, message: Tagged) -> Task<Tagged> {
        state.seen.push((message, emulator::current_dispatch()));

        match message {
            Tagged::Clicked => {
                let wait = self.later.wait();

                Task::batch([
                    Task::done(Tagged::Ready),
                    Task::future(async move {
                        wait.await;
                        Tagged::Later
                    }),
                ])
            }
            Tagged::Sent => Task::done(Tagged::SentReady),
            Tagged::Watch => {
                state.watch = true;
                Task::none()
            }
            Tagged::Ready | Tagged::Later | Tagged::SentReady | Tagged::Ticked => Task::none(),
        }
    }

    fn view<'a>(
        &self,
        _state: &'a TaggedState,
        _window: window::Id,
    ) -> impl Widget<Tagged, Theme, Self::Renderer> + 'a {
        iced_widget::button(iced_widget::text("Go"))
            .width(Length::Fill)
            .height(Length::Fill)
            .on_press(Tagged::Clicked)
    }

    fn subscription(&self, state: &TaggedState) -> Subscription<Tagged> {
        if state.watch {
            subscription::from_recipe(Eventless)
        } else {
            Subscription::none()
        }
    }
}

fn drain_until_seen(emulator: &mut Emulator<Tagging>, app: &Tagging, message: Tagged) {
    let deadline = Instant::now() + TIMEOUT;

    while !emulator
        .state()
        .seen
        .iter()
        .any(|(seen, _)| *seen == message)
    {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {message:?}"
        );
        let _ = emulator.wait_for_work(TIMEOUT);
        let _ = emulator.drain_batch(app);
    }
}

#[test]
fn update_sees_the_dispatch_each_message_carries() {
    let app = Tagging::default();
    let mut emulator = Emulator::headless(&app, SIZE);
    emulator
        .settle(&app, &[], TIMEOUT, |emulator, app| {
            let _ = emulator.redraw(app, Instant::now());
        })
        .expect("The emulator settles");

    assert_eq!(emulator::current_dispatch(), None);

    let point = Point::new(5.0, 5.0);
    let _ = emulator.dispatch(
        &app,
        Event::Mouse(mouse::Event::CursorMoved { position: point }),
    );
    let _ = emulator.dispatch(
        &app,
        Event::Mouse(mouse::Event::ButtonPressed(mouse::Button::Left)),
    );
    let clicked = emulator.dispatch(
        &app,
        Event::Mouse(mouse::Event::ButtonReleased(mouse::Button::Left)),
    );

    assert_eq!(emulator.pending_tasks(clicked), 1);
    app.later.open();
    drain_until_seen(&mut emulator, &app, Tagged::Later);

    let sent = emulator.send(&app, Tagged::Sent);
    let watch = emulator.send(&app, Tagged::Watch);
    drain_until_seen(&mut emulator, &app, Tagged::Ticked);

    assert_eq!(
        emulator.state().seen,
        [
            (Tagged::Clicked, Some(clicked)),
            (Tagged::Ready, Some(clicked)),
            (Tagged::Later, Some(clicked)),
            (Tagged::Sent, Some(sent)),
            (Tagged::SentReady, Some(sent)),
            (Tagged::Watch, Some(watch)),
            (Tagged::Ticked, Some(0)),
        ]
    );
    assert_eq!(emulator::current_dispatch(), None);
}

//! Run your application in a headless runtime.
//!
//! An [`Emulator`] has two drivers:
//!
//! - [`Emulator::new`] and [`Emulator::with_preset`] send every runtime
//!   event to a channel the caller owns, and the caller hands each
//!   [`Event::Action`] back through [`Emulator::perform`]. [`Emulator::run`]
//!   executes [instructions](crate::Instruction) on top of it.
//! - [`Emulator::headless`] owns its runtime events and is driven like a
//!   window: [`Emulator::dispatch`] for input, [`Emulator::redraw`] for
//!   frames, and [`Emulator::drain_batch`] for the runtime work that arrives
//!   later. [`Emulator::settle`] is the completion fence built on them.
use crate::core;
use crate::core::font;
use crate::core::mouse;
use crate::core::renderer;
use crate::core::shell;
use crate::core::time::{Duration, Instant};
use crate::core::widget;
use crate::core::window;
use crate::core::{Bytes, InputMethod, Point, Size, Widget};
use crate::instruction;
use crate::program;
use crate::program::Program;
use crate::runtime;
use crate::runtime::futures::futures::channel::mpsc;
use crate::runtime::futures::futures::task::{self as futures_task, Context, Poll, Waker};
use crate::runtime::futures::futures::{Sink, StreamExt, stream};
use crate::runtime::futures::subscription;
use crate::runtime::futures::{BoxStream, Executor, Runtime};
use crate::runtime::task;
use crate::runtime::user_interface;
use crate::runtime::{Task, UserInterface};
use crate::{Instruction, Selector};

use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::pin::Pin;
use std::slice;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};

/// A headless runtime that can run iced applications and execute
/// [instructions](crate::Instruction).
///
/// An [`Emulator`] runs its program as faithfully as possible to the real thing.
/// It will run subscriptions and tasks with the [`Executor`](Program::Executor) of
/// the [`Program`].
///
/// If you want to run a simulation without side effects, use a [`Simulator`](crate::Simulator)
/// instead.
pub struct Emulator<P: Program> {
    state: P::State,
    runtime: Runtime<P::Executor, Outbox<Event<P>>, Event<P>>,
    renderer: P::Renderer,
    mode: Mode,
    size: Size,
    window: core::window::Id,
    cursor: mouse::Cursor,
    cache: Option<user_interface::Cache>,
    pending_tasks: usize,
    deliveries: Arc<subscription::Deliveries>,
    next_dispatch: DispatchId,
    next_frame: bool,
    redraw_at: Option<Instant>,
    input_method: InputMethod,
    mouse_interaction: mouse::Interaction,
    queue: Option<Arc<Queue<Event<P>>>>,
    tasks: HashMap<DispatchId, usize>,
    leftover: Vec<Queued<P::Message>>,
    frame_owed: bool,
}

/// The id of a [dispatch](Emulator::dispatch), a [send](Emulator::send), or a
/// [redraw](Emulator::redraw) of a headless [`Emulator`].
///
/// Every task those start, and every message a subscription makes from the
/// events they broadcast, carries it. Work that no input caused (a recipe
/// that takes no events, such as a timer or a file watcher) carries 0.
pub type DispatchId = u64;

/// What one frame drawn by [`Emulator::redraw`] cost and asked for.
#[derive(Debug, Clone, Copy)]
pub struct Frame {
    /// The dispatch id of the redraw.
    pub id: DispatchId,
    /// The redraw the user interface asked for while drawing this frame.
    pub next: window::RedrawRequest,
    /// The time spent in the program's `view`.
    pub build: Duration,
    /// The time spent in `UserInterface::update` with the redraw event, plus
    /// the program's `update` of the messages it published.
    pub update: Duration,
    /// The time spent building the user interface (diff and layout).
    pub layout: Duration,
    /// The time spent drawing (primitives only).
    pub draw: Duration,
    /// The messages the redraw published.
    pub messages: usize,
}

/// What one call to [`Emulator::drain_batch`] applied.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Batch {
    /// The messages that reached `update`, ready task output included.
    pub messages: usize,
    /// The events the emulator sent back through the user interface (a
    /// [`runtime::Action::Event`], or the `Resized` event of a resize).
    pub events: usize,
    /// The other runtime actions that ran (widget operations, window
    /// actions, ...).
    pub actions: usize,
    /// The tasks that ended.
    pub markers: usize,
}

impl Batch {
    /// Whether the batch found nothing to apply.
    pub fn is_empty(&self) -> bool {
        self.messages == 0 && self.events == 0 && self.actions == 0 && self.markers == 0
    }

    /// Whether the batch changed what a frame would show: anything but task
    /// ends was applied.
    pub fn owes_frame(&self) -> bool {
        self.messages > 0 || self.events > 0 || self.actions > 0
    }
}

/// What keeps a headless [`Emulator`] from settling.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Outstanding {
    /// The deliveries of broadcast events not settled yet.
    pub deliveries: usize,
    /// The deliveries not settled yet, by dispatch (the tag) and recipe,
    /// with how many of each.
    pub by_recipe: Vec<(subscription::Delivery, usize)>,
    /// The follow-up events the emulator reserved and has not queued yet,
    /// by dispatch.
    pub follow_ups: Vec<(DispatchId, usize)>,
    /// The events dropped because a listener's queue was full.
    pub dropped: usize,
    /// The dropped deliveries, by dispatch and recipe.
    pub dropped_by_recipe: Vec<subscription::Delivery>,
    /// The tasks still running, by dispatch.
    pub tasks: Vec<(DispatchId, usize)>,
    /// Whether work was applied after the last frame.
    pub frame_owed: bool,
}

impl fmt::Display for Outstanding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} outstanding deliveries", self.deliveries)?;

        for (delivery, count) in &self.by_recipe {
            write!(
                f,
                "; dispatch {} held by recipe {:#018x} ({count})",
                delivery.tag, delivery.recipe
            )?;
        }

        for (id, count) in &self.follow_ups {
            write!(f, "; dispatch {id} has {count} follow-ups reserved")?;
        }

        if self.dropped > 0 {
            write!(
                f,
                "; {} events dropped by full listener queues",
                self.dropped
            )?;

            for delivery in &self.dropped_by_recipe {
                write!(
                    f,
                    "; dispatch {} dropped by recipe {:#018x}",
                    delivery.tag, delivery.recipe
                )?;
            }
        }

        for (id, count) in &self.tasks {
            write!(f, "; dispatch {id} has {count} tasks running")?;
        }

        if self.frame_owed {
            write!(f, "; a frame is owed")?;
        }

        Ok(())
    }
}

/// Why [`Emulator::settle`] gave up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unsettled {
    /// The deadline passed first.
    Deadline {
        /// The time the fence was given.
        timeout: Duration,
        /// What was still outstanding.
        outstanding: Outstanding,
    },
    /// A listener's queue was full and an event was dropped: input was lost.
    Dropped {
        /// What was still outstanding, the drops included.
        outstanding: Outstanding,
    },
}

impl fmt::Display for Unsettled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Deadline {
                timeout,
                outstanding,
            } => write!(f, "not settled after {timeout:?}: {outstanding}"),
            Self::Dropped { outstanding } => write!(f, "input was dropped: {outstanding}"),
        }
    }
}

impl std::error::Error for Unsettled {}

/// An emulation event.
pub enum Event<P: Program> {
    /// An action that must be [performed](Emulator::perform) by the [`Emulator`].
    Action(Action<P>),
    /// An [`Instruction`] failed to be executed.
    Failed(Instruction),
    /// The [`Emulator`] is ready.
    Ready,
}

/// An action that must be [performed](Emulator::perform) by the [`Emulator`].
pub struct Action<P: Program>(Action_<P>);

enum Action_<P: Program> {
    Runtime(runtime::Action<P::Message>, DispatchId),
    TaskDone(DispatchId),
    CountDown,
}

type Queued<Message> = (Message, DispatchId, Option<shell::Receipt>);

type Started<Message> = (runtime::Action<Message>, DispatchId);

/// How many runtime events may wait for a headless emulator before their
/// senders wait, as in the windowed shell.
const QUEUE_CAPACITY: usize = 100;

/// How long a waiting fence sleeps between looks at the counters, at most.
const POLL: Duration = Duration::from_millis(1);

fn runtime_event<P: Program>(action: runtime::Action<P::Message>, id: DispatchId) -> Event<P> {
    Event::Action(Action(Action_::Runtime(action, id)))
}

fn tag<P: Program>(event: Event<P>, id: DispatchId) -> Event<P> {
    match event {
        Event::Action(Action(Action_::Runtime(action, _))) => runtime_event(action, id),
        event => event,
    }
}

impl<P: Program + 'static> Emulator<P> {
    /// The dispatch id of the boot task of a headless [`Emulator`].
    pub const BOOT: DispatchId = 1;

    /// Creates a new [`Emulator`] of the [`Program`] with the given [`Mode`] and [`Size`].
    ///
    /// The [`Emulator`] will send [`Event`] notifications through the provided [`mpsc::Sender`].
    ///
    /// When the [`Emulator`] has finished booting, an [`Event::Ready`] will be produced.
    pub fn new(sender: mpsc::Sender<Event<P>>, program: &P, mode: Mode, size: Size) -> Emulator<P> {
        Self::with_preset(sender, program, mode, size, None)
    }

    /// Creates a new [`Emulator`] analogously to [`new`](Self::new), but it also takes a
    /// [`program::Preset`] that will be used as the initial state.
    ///
    /// When the [`Emulator`] has finished booting, an [`Event::Ready`] will be produced.
    pub fn with_preset(
        sender: mpsc::Sender<Event<P>>,
        program: &P,
        mode: Mode,
        size: Size,
        preset: Option<&program::Preset<P::State, P::Message>>,
    ) -> Emulator<P> {
        let (mut emulator, task) =
            Self::create(program, mode, size, preset, Outbox::Caller(sender), None);

        emulator.resubscribe(program);
        emulator.wait_for(task);

        emulator
    }

    /// Creates an [`Emulator`] that owns its runtime events and is driven
    /// like a window, for an end-to-end harness.
    ///
    /// Input goes through [`dispatch`](Self::dispatch), frames through
    /// [`redraw`](Self::redraw), and the runtime work that arrives later
    /// through [`drain_batch`](Self::drain_batch). The boot task runs as
    /// dispatch [`BOOT`](Self::BOOT), its ready output applied before this
    /// returns. A first frame is owed.
    pub fn headless(program: &P, size: Size) -> Emulator<P> {
        let queue = Arc::new(Queue::new(QUEUE_CAPACITY));

        let (mut emulator, task) = Self::create(
            program,
            Mode::Immediate,
            size,
            None,
            Outbox::Owned(queue.clone()),
            Some(queue),
        );

        let id = emulator.next_id();
        debug_assert_eq!(id, Self::BOOT);

        emulator.resubscribe(program);

        let mut outputs = VecDeque::new();
        let mut actions = Vec::new();
        emulator.poll_task(task, id, &mut outputs, &mut actions);

        let _ = emulator.apply(program, outputs, actions, false);
        emulator.frame_owed = true;

        emulator
    }

    fn create(
        program: &P,
        mode: Mode,
        size: Size,
        preset: Option<&program::Preset<P::State, P::Message>>,
        outbox: Outbox<Event<P>>,
        queue: Option<Arc<Queue<Event<P>>>>,
    ) -> (Emulator<P>, Task<P::Message>) {
        use renderer::Headless;

        let settings = program.settings();

        for font in &settings.fonts {
            load_font(font.clone()).expect("Font must be valid");
        }

        // TODO: Error handling
        let executor = P::Executor::new().expect("Create emulator executor");

        let backend = std::env::var("ICED_TEST_BACKEND").ok();

        let renderer = executor
            .block_on(P::Renderer::new(
                renderer::Settings::from(&settings),
                backend.as_deref(),
            ))
            .expect("Create emulator renderer");

        let runtime = Runtime::new(executor, outbox);
        let deliveries = runtime.deliveries();

        let (state, task) = runtime.enter(|| {
            if let Some(preset) = preset {
                preset.boot()
            } else {
                program.boot()
            }
        });

        let emulator = Self {
            state,
            runtime,
            renderer,
            mode,
            size,
            cursor: mouse::Cursor::Unavailable,
            window: core::window::Id::unique(),
            cache: Some(user_interface::Cache::default()),
            pending_tasks: 0,
            deliveries,
            next_dispatch: 0,
            next_frame: true,
            redraw_at: None,
            input_method: InputMethod::Disabled,
            mouse_interaction: mouse::Interaction::None,
            queue,
            tasks: HashMap::new(),
            leftover: Vec::new(),
            frame_owed: false,
        };

        (emulator, task)
    }

    /// Updates the state of the [`Emulator`] program.
    ///
    /// This is equivalent to calling the [`Program::update`] function,
    /// resubscribing to any subscriptions, and running the resulting tasks
    /// concurrently.
    ///
    /// It belongs to the caller-owned driver: a headless [`Emulator`] takes
    /// messages through [`send`](Self::send).
    pub fn update(&mut self, program: &P, message: P::Message) {
        let task = self
            .runtime
            .enter(|| program.update(&mut self.state, message));

        self.resubscribe(program);

        match self.mode {
            Mode::Zen if self.pending_tasks > 0 => self.wait_for(task),
            _ => {
                if let Some(stream) = task::into_stream(task) {
                    self.runtime
                        .run(stream.map(|action| runtime_event(action, 0)).boxed());
                }
            }
        }
    }

    /// Performs an [`Action`].
    ///
    /// Whenever an [`Emulator`] sends an [`Event::Action`], this
    /// method must be called to proceed with the execution.
    pub fn perform(&mut self, program: &P, action: Action<P>) {
        match action.0 {
            Action_::CountDown => {
                if self.pending_tasks > 0 {
                    self.pending_tasks -= 1;

                    if self.pending_tasks == 0 {
                        self.runtime.send(Event::Ready);
                    }
                }
            }
            Action_::TaskDone(_) => {}
            Action_::Runtime(action, _) => match action {
                runtime::Action::Output(message) => {
                    self.update(program, message);
                }
                runtime::Action::Widget(operation) => {
                    self.operate(program, vec![operation]);
                }
                runtime::Action::Clipboard(action) => {
                    // TODO
                    dbg!(action);
                }
                runtime::Action::Window(action) => {
                    self.window_action(action, 0);
                }
                runtime::Action::System(action) => {
                    // TODO
                    dbg!(action);
                }
                runtime::Action::Font(action) => {
                    font_action(action);
                }
                runtime::Action::Image(action) => {
                    // TODO
                    dbg!(action);
                }
                runtime::Action::Backend(action) => {
                    // TODO
                    dbg!(action);
                }
                runtime::Action::Event { window, event } => {
                    // TODO
                    dbg!(window, event);
                }
                runtime::Action::Tick => {
                    // TODO
                }
                runtime::Action::Exit => {
                    // TODO
                }
                runtime::Action::Reload => {
                    // TODO
                }
            },
        }
    }

    /// Runs an [`Instruction`].
    ///
    /// If the [`Instruction`] executes successfully, an [`Event::Ready`] will be
    /// produced by the [`Emulator`].
    ///
    /// Otherwise, an [`Event::Failed`] will be triggered.
    ///
    /// An interaction goes through the user interface and the subscriptions
    /// as in [`dispatch`](Self::dispatch), but its messages and tasks are
    /// delivered to the caller-owned channel.
    pub fn run(&mut self, program: &P, instruction: &Instruction) {
        let user_interface = UserInterface::build(
            program.view(&self.state, self.window),
            self.size,
            self.cache.take().unwrap(),
            &mut self.renderer,
        );

        match instruction {
            Instruction::Interact(interaction) => {
                let mut user_interface = user_interface;

                let events = interaction.events(|target| match target {
                    instruction::Target::Id(id) => {
                        use widget::Operation;

                        let mut operation = Selector::find(widget::Id::from(id.to_owned()));

                        user_interface.operate(
                            &self.renderer,
                            &mut widget::operation::black_box(&mut operation),
                        );

                        match operation.finish() {
                            widget::operation::Outcome::Some(widget) => {
                                Some(widget?.visible_bounds()?.center())
                            }
                            _ => None,
                        }
                    }
                    instruction::Target::Text(text) => {
                        use widget::Operation;

                        let mut operation = Selector::find(text.as_str());

                        user_interface.operate(
                            &self.renderer,
                            &mut widget::operation::black_box(&mut operation),
                        );

                        match operation.finish() {
                            widget::operation::Outcome::Some(text) => {
                                Some(text?.visible_bounds()?.center())
                            }
                            _ => None,
                        }
                    }
                    instruction::Target::Point(position) => Some(*position),
                });

                self.cache = Some(user_interface.into_cache());

                let Some(events) = events else {
                    self.runtime.send(Event::Failed(instruction.clone()));
                    return;
                };

                let id = self.next_id();
                let messages = self.interact(program, &events, id);

                let task = self.runtime.enter(|| {
                    Task::batch(messages.into_iter().map(|(message, _id, receipt)| {
                        let task = program.update(&mut self.state, message);
                        drop(receipt);
                        task
                    }))
                });

                self.resubscribe(program);
                self.wait_for(task);
            }
            Instruction::Expect(expectation) => match expectation {
                instruction::Expectation::Text(text) => {
                    use widget::Operation;

                    let mut user_interface = user_interface;
                    let mut operation = Selector::find(text.as_str());

                    user_interface.operate(
                        &self.renderer,
                        &mut widget::operation::black_box(&mut operation),
                    );

                    match operation.finish() {
                        widget::operation::Outcome::Some(Some(_text)) => {
                            self.runtime.send(Event::Ready);
                        }
                        _ => {
                            self.runtime.send(Event::Failed(instruction.clone()));
                        }
                    }

                    self.cache = Some(user_interface.into_cache());
                }
            },
        }
    }

    fn wait_for(&mut self, task: Task<P::Message>) {
        if let Some(stream) = task::into_stream(task) {
            let stream = stream.map(|action| runtime_event(action, 0));

            match self.mode {
                Mode::Zen => {
                    self.pending_tasks += 1;

                    self.runtime.run(
                        stream
                            .chain(stream::once(async {
                                Event::Action(Action(Action_::CountDown))
                            }))
                            .boxed(),
                    );
                }
                Mode::Patient => {
                    self.runtime
                        .run(stream.chain(stream::once(async { Event::Ready })).boxed());
                }
                Mode::Immediate => {
                    self.runtime.run(stream.boxed());
                    self.runtime.send(Event::Ready);
                }
            }
        } else if self.pending_tasks == 0 {
            self.runtime.send(Event::Ready);
        }
    }

    fn resubscribe(&mut self, program: &P) {
        let recipes = subscription::into_recipes(self.runtime.enter(|| {
            program
                .subscription(&self.state)
                .map(|message| runtime_event(runtime::Action::Output(message), 0))
        }));

        self.runtime.track_tagged(recipes, tag::<P>);
    }

    /// Dispatches one window event the way the windowed shell does, and
    /// returns its id. Meant for the harness.
    ///
    /// - The user interface updates with the event and the current cursor,
    ///   and its redraw request, input method, and clipboard requests are
    ///   kept.
    /// - The event is broadcast to the subscriptions with the status the
    ///   user interface gave it, tagged with the dispatch id.
    /// - The published messages reach `update`. Each resulting task is
    ///   polled until it ends or is first pending: its ready output reaches
    ///   `update` in the next wave, and its pending rest is spawned, carrying
    ///   the dispatch id. Waves repeat until no message is left.
    /// - The interface is rebuilt and the widget operations and other
    ///   actions the tasks started run against it, in order.
    ///
    /// It never takes the runtime events that arrive later, such as the
    /// output of a subscription that took the event: that is
    /// [`drain_batch`](Self::drain_batch) and [`settle`](Self::settle).
    /// It owes a frame.
    ///
    /// `CloseRequested`, `Focused`, and `Unfocused` take this path too.
    ///
    /// # Panics
    ///
    /// When the [`Emulator`] was not made with [`headless`](Self::headless).
    pub fn dispatch(&mut self, program: &P, event: core::Event) -> DispatchId {
        self.dispatch_all(program, slice::from_ref(&event))
    }

    /// Dispatches several window events in one update of the user interface,
    /// as the windowed shell does with the events of one loop iteration.
    ///
    /// Every subscription sees all of them before any of their messages
    /// reaches `update`, so a step whose outcome depends on a message closing
    /// a subscription must dispatch one event at a time with
    /// [`dispatch`](Self::dispatch).
    ///
    /// # Panics
    ///
    /// When the [`Emulator`] was not made with [`headless`](Self::headless).
    pub fn dispatch_all(&mut self, program: &P, events: &[core::Event]) -> DispatchId {
        let _ = self.queue("dispatch");

        let id = self.next_id();
        let messages = self.interact(program, events, id);

        let _ = self.apply(program, messages, Vec::new(), false);
        self.frame_owed = true;

        id
    }

    /// Sends a message straight to `update` as a dispatch of its own, with
    /// the same handling of its tasks as [`dispatch`](Self::dispatch), and
    /// returns its id. Meant for setup a user cannot reach, and for messages
    /// a harness delivers by hand.
    ///
    /// # Panics
    ///
    /// When the [`Emulator`] was not made with [`headless`](Self::headless).
    pub fn send(&mut self, program: &P, message: P::Message) -> DispatchId {
        let _ = self.queue("send");

        let id = self.next_id();

        let _ = self.apply(
            program,
            VecDeque::from([(message, id, None)]),
            Vec::new(),
            false,
        );

        id
    }

    /// Draws a frame at the given instant, the way the windowed shell does,
    /// and returns what it cost. Meant for the harness.
    ///
    /// The redraw event goes through the user interface, and the messages it
    /// publishes reach `update` (with their ready task output), then the
    /// interface is rebuilt and updated again, up to three rounds. The
    /// messages of a third round stay for the next
    /// [`drain_batch`](Self::drain_batch), and the frame stays owed. Window
    /// actions started during the redraw are queued, so they land after this
    /// frame. Then the interface is drawn (primitives only) and the redraw is
    /// broadcast to the subscriptions.
    ///
    /// # Panics
    ///
    /// When the [`Emulator`] was not made with [`headless`](Self::headless).
    pub fn redraw(&mut self, program: &P, at: Instant) -> Frame {
        use crate::core::theme::Base;

        let _ = self.queue("redraw");

        let id = self.next_id();
        let event = core::Event::Window(window::Event::RedrawRequested(at));

        self.next_frame = false;

        if self.redraw_at.is_some_and(|redraw_at| redraw_at <= at) {
            self.redraw_at = None;
        }

        let mut frame = Frame {
            id,
            next: window::RedrawRequest::Wait,
            build: Duration::ZERO,
            update: Duration::ZERO,
            layout: Duration::ZERO,
            draw: Duration::ZERO,
            messages: 0,
        };

        let mut messages: VecDeque<Queued<P::Message>> = std::mem::take(&mut self.leftover).into();
        let mut rounds = 0;

        loop {
            let started = Instant::now();
            let view = program.view(&self.state, self.window);
            frame.build += started.elapsed();

            let started = Instant::now();
            let mut user_interface = UserInterface::build(
                view,
                self.size,
                self.cache.take().expect("Take user interface cache"),
                &mut self.renderer,
            );
            frame.layout += started.elapsed();

            let state = loop {
                let count = messages.len();
                let mut published = shell::Bus::new();

                let started = Instant::now();
                let (state, _) = user_interface.update(
                    &window::Headless,
                    &shell::Waker::noop(),
                    slice::from_ref(&event),
                    self.cursor,
                    &mut self.renderer,
                    &mut published,
                );
                frame.update += started.elapsed();

                frame.messages += published.len();
                messages.extend(
                    published
                        .drain()
                        .map(|(message, receipt)| (message, id, Some(receipt))),
                );

                if rounds >= 2 {
                    break Some(state);
                }

                if count == messages.len() {
                    match state {
                        user_interface::State::Outdated => {}
                        user_interface::State::Updated { change, .. } => match change {
                            user_interface::Change::None => break Some(state),
                            user_interface::Change::Overlay => {
                                rounds += 1;
                                continue;
                            }
                            user_interface::Change::Layout => {}
                        },
                    }
                }

                rounds += 1;

                if !messages.is_empty() || matches!(state, user_interface::State::Outdated) {
                    break None;
                }
            };

            let Some(state) = state else {
                self.cache = Some(user_interface.into_cache());

                let started = Instant::now();
                let _ = self.apply(program, std::mem::take(&mut messages), Vec::new(), true);
                frame.update += started.elapsed();

                continue;
            };

            let theme = program
                .theme(&self.state, self.window)
                .unwrap_or_else(|| <P::Theme as Base>::default(core::theme::Mode::default()));
            let style = program.style(&self.state, &theme);

            let started = Instant::now();
            user_interface.draw(
                &mut self.renderer,
                &theme,
                &renderer::Style {
                    text_color: style.text_color,
                },
                self.cursor,
            );
            frame.draw += started.elapsed();

            self.cache = Some(user_interface.into_cache());

            frame.next = match &state {
                user_interface::State::Updated { redraw_request, .. } => *redraw_request,
                user_interface::State::Outdated => window::RedrawRequest::NextFrame,
            };

            self.keep(state, id);
            break;
        }

        self.runtime.broadcast_tagged(
            subscription::Event::Interaction {
                window: self.window,
                event,
                status: core::event::Status::Ignored,
            },
            id,
        );

        self.leftover = messages.into();
        self.frame_owed = !self.leftover.is_empty();

        frame
    }

    /// Takes one batch of the runtime work that arrived since the last one,
    /// applies it, and says what it applied. Meant for the harness.
    ///
    /// The batch is finite: the messages a redraw left for it, then the
    /// runtime events queued when it starts, in order. Task output reaches
    /// `update` (with its ready task output, as in
    /// [`dispatch`](Self::dispatch)), other actions run as they are met, the
    /// events the emulator sends back go through the user interface and the
    /// subscriptions under the dispatch id that caused them, and task ends
    /// are counted down. Anything queued meanwhile waits for the next batch,
    /// so a frame can be drawn between two batches.
    ///
    /// # Panics
    ///
    /// When the [`Emulator`] was not made with [`headless`](Self::headless).
    pub fn drain_batch(&mut self, program: &P) -> Batch {
        let queue = self.queue("drain_batch").clone();

        let mut batch = Batch::default();
        let mut messages: VecDeque<Queued<P::Message>> = std::mem::take(&mut self.leftover).into();
        let mut events = Vec::new();

        for event in queue.take_all() {
            match event {
                Event::Action(Action(Action_::Runtime(runtime::Action::Output(message), id))) => {
                    messages.push_back((message, id, None));
                }
                Event::Action(Action(Action_::Runtime(
                    runtime::Action::Event { window, event },
                    id,
                ))) => {
                    if window == self.window {
                        events.push((event, id));
                    }
                }
                Event::Action(Action(Action_::Runtime(action, id))) => {
                    batch.actions += 1;
                    self.run_actions(program, vec![(action, id)], false);
                }
                Event::Action(Action(Action_::TaskDone(id))) => {
                    batch.markers += 1;

                    if let Some(count) = self.tasks.get_mut(&id) {
                        *count -= 1;

                        if *count == 0 {
                            let _ = self.tasks.remove(&id);
                        }
                    }
                }
                Event::Action(Action(Action_::CountDown)) | Event::Ready | Event::Failed(_) => {}
            }
        }

        for (event, id) in events {
            batch.events += 1;
            messages.extend(self.interact(program, slice::from_ref(&event), id));
        }

        batch.messages = self.apply(program, messages, Vec::new(), false);

        if batch.owes_frame() {
            self.frame_owed = true;
        }

        batch
    }

    /// Pumps the [`Emulator`] until its work has settled, drawing a frame
    /// through `frame` whenever one is owed, before the next batch is
    /// taken. Meant for the harness, as the reference of its own pump.
    ///
    /// Each turn checks the dropped deliveries and the deadline, draws an
    /// owed frame, observes the counters, and takes one
    /// [batch](Self::drain_batch). It returns once a turn observed zero
    /// [outstanding deliveries](Self::outstanding_deliveries), zero
    /// [pending tasks](Self::pending_tasks) for every dispatch in `tasks`,
    /// and then an empty batch, with no frame owed. With no `tasks`, this is
    /// the fence of an input step: every recipe that took its events has
    /// sent what it made of them, and that reached `update`. Naming the
    /// dispatches a negative check covers also waits for their tasks.
    ///
    /// `frame` must draw (with [`redraw`](Self::redraw)), or the fence can
    /// only end at the deadline.
    ///
    /// # Panics
    ///
    /// When the [`Emulator`] was not made with [`headless`](Self::headless).
    pub fn settle(
        &mut self,
        program: &P,
        tasks: &[DispatchId],
        timeout: Duration,
        mut frame: impl FnMut(&mut Self, &P),
    ) -> Result<(), Unsettled> {
        let _ = self.queue("settle");

        let deadline = Instant::now() + timeout;

        loop {
            if self.dropped_deliveries() > 0 {
                return Err(Unsettled::Dropped {
                    outstanding: self.outstanding(tasks),
                });
            }

            if Instant::now() >= deadline {
                return Err(Unsettled::Deadline {
                    timeout,
                    outstanding: self.outstanding(tasks),
                });
            }

            if self.frame_owed {
                frame(self, program);
            }

            let is_quiet = self.outstanding_deliveries() == 0
                && tasks.iter().all(|id| self.pending_tasks(*id) == 0);

            if !self.drain_batch(program).is_empty() {
                continue;
            }

            if is_quiet && !self.frame_owed {
                return Ok(());
            }

            if !is_quiet {
                let _ = self.wait_for_work(POLL);
            }
        }
    }

    /// The deliveries of broadcast events that their recipes are not done
    /// with yet, plus the follow-up events the emulator reserved and has not
    /// queued yet. Meant for the harness.
    ///
    /// A delivery settles once the output its recipe made from it was sent
    /// to the runtime (see [`subscription::Deliveries`]), so after observing
    /// zero here, the next batch holds everything the dispatched events
    /// caused so far.
    pub fn outstanding_deliveries(&self) -> usize {
        self.deliveries.outstanding() + self.queue.as_ref().map_or(0, |queue| queue.reserved())
    }

    /// The events a full listener queue refused: input that was lost. Meant
    /// for the harness.
    pub fn dropped_deliveries(&self) -> usize {
        self.deliveries.dropped()
    }

    /// The tasks started by the given dispatch (and by the messages of those
    /// tasks) that have not ended yet. Meant for the harness.
    ///
    /// A task ends once its final output was applied.
    pub fn pending_tasks(&self, id: DispatchId) -> usize {
        self.tasks.get(&id).copied().unwrap_or(0)
    }

    /// What keeps the [`Emulator`] from settling, with the tasks of the
    /// given dispatches. Meant for the harness's failure messages.
    pub fn outstanding(&self, tasks: &[DispatchId]) -> Outstanding {
        Outstanding {
            deliveries: self.outstanding_deliveries(),
            by_recipe: self.deliveries.outstanding_tagged(),
            follow_ups: self
                .queue
                .as_ref()
                .map(|queue| queue.reserved_by())
                .unwrap_or_default(),
            dropped: self.deliveries.dropped(),
            dropped_by_recipe: self.deliveries.dropped_tagged(),
            tasks: tasks
                .iter()
                .map(|id| (*id, self.pending_tasks(*id)))
                .filter(|(_, count)| *count > 0)
                .collect(),
            frame_owed: self.frame_owed,
        }
    }

    /// Whether work was applied after the last frame, so a frame is owed
    /// before the next batch. Meant for the harness.
    pub fn frame_owed(&self) -> bool {
        self.frame_owed
    }

    /// The redraw the emulated window was asked for and has not drawn yet.
    /// Meant for the harness.
    pub fn redraw_request(&self) -> window::RedrawRequest {
        if self.next_frame {
            window::RedrawRequest::NextFrame
        } else if let Some(at) = self.redraw_at {
            window::RedrawRequest::At(at)
        } else {
            window::RedrawRequest::Wait
        }
    }

    /// The runtime events waiting for the next batch.
    pub fn queued(&self) -> usize {
        self.queue.as_ref().map_or(0, |queue| queue.len())
    }

    /// Waits up to `timeout` for a runtime event to be queued and says
    /// whether one is. Meant for the harness, to wait without spinning.
    pub fn wait_for_work(&self, timeout: Duration) -> bool {
        self.queue.as_ref().is_some_and(|queue| queue.wait(timeout))
    }

    /// Sets how many runtime events may wait for the next batch before the
    /// tasks and subscriptions sending them wait (100 by default, as the
    /// windowed shell's proxy). The emulator's own follow-ups never wait.
    pub fn set_queue_capacity(&mut self, capacity: usize) {
        if let Some(queue) = &self.queue {
            queue.capacity.store(capacity.max(1), Ordering::SeqCst);
        }
    }

    /// The logical size of the emulated window.
    pub fn size(&self) -> Size {
        self.size
    }

    /// The input method the user interface asked for last.
    pub fn input_method(&self) -> &InputMethod {
        &self.input_method
    }

    /// The mouse interaction the user interface reported last.
    pub fn mouse_interaction(&self) -> mouse::Interaction {
        self.mouse_interaction
    }

    fn queue(&self, operation: &str) -> &Arc<Queue<Event<P>>> {
        self.queue.as_ref().unwrap_or_else(|| {
            panic!("`Emulator::{operation}` needs an emulator made with `Emulator::headless`")
        })
    }

    fn next_id(&mut self) -> DispatchId {
        self.next_dispatch += 1;
        self.next_dispatch
    }

    fn request_redraw(&mut self, request: window::RedrawRequest) {
        match request {
            window::RedrawRequest::NextFrame => {
                self.next_frame = true;
                self.redraw_at = None;
            }
            window::RedrawRequest::At(at) => {
                self.redraw_at = Some(at);
            }
            window::RedrawRequest::Wait => {}
        }
    }

    /// Sends input events through the user interface and to the
    /// subscriptions, and returns the published messages.
    fn interact(
        &mut self,
        program: &P,
        events: &[core::Event],
        id: DispatchId,
    ) -> VecDeque<Queued<P::Message>> {
        for event in events {
            match event {
                core::Event::Mouse(mouse::Event::CursorMoved { position }) => {
                    self.cursor = mouse::Cursor::Available(*position);
                }
                core::Event::Mouse(mouse::Event::CursorLeft) => {
                    self.cursor = mouse::Cursor::Unavailable;
                }
                core::Event::Window(window::Event::Resized(size)) => {
                    self.size = *size;
                }
                _ => {}
            }
        }

        let mut messages = shell::Bus::new();

        let mut user_interface = UserInterface::build(
            program.view(&self.state, self.window),
            self.size,
            self.cache.take().expect("Take user interface cache"),
            &mut self.renderer,
        );

        let (state, statuses) = user_interface.update(
            &window::Headless,
            &shell::Waker::noop(),
            events,
            self.cursor,
            &mut self.renderer,
            &mut messages,
        );

        self.cache = Some(user_interface.into_cache());
        self.keep(state, id);

        for (event, status) in events.iter().cloned().zip(statuses) {
            self.runtime.broadcast_tagged(
                subscription::Event::Interaction {
                    window: self.window,
                    event,
                    status,
                },
                id,
            );
        }

        messages
            .drain()
            .map(|(message, receipt)| (message, id, Some(receipt)))
            .collect()
    }

    /// Keeps what the window needs from the state the user interface
    /// returned.
    fn keep(&mut self, state: user_interface::State, id: DispatchId) {
        match state {
            user_interface::State::Updated {
                redraw_request,
                input_method,
                mouse_interaction,
                clipboard,
                ..
            } => {
                self.request_redraw(redraw_request);
                self.input_method = input_method;
                self.mouse_interaction = mouse_interaction;
                self.serve_clipboard(clipboard, id);
            }
            user_interface::State::Outdated => {
                self.request_redraw(window::RedrawRequest::NextFrame);
            }
        }
    }

    /// Serves the clipboard requests the user interface made while handling
    /// the dispatch `id`.
    ///
    /// The emulator has no clipboard: the requests are dropped and no reply
    /// event is sent. A reply must go back through [`Self::reserve`], so the
    /// dispatch stays outstanding until the reply is queued.
    fn serve_clipboard(&mut self, requests: core::Clipboard, id: DispatchId) {
        let _ = (requests, id);
    }

    /// Serves a clipboard action of a task of the dispatch `id`.
    ///
    /// The emulator has no clipboard: the action is dropped, and the task
    /// awaiting its answer sees its channel closed.
    fn serve_clipboard_action(&mut self, action: runtime::clipboard::Action, id: DispatchId) {
        let _ = (action, id);
    }

    /// Reserves a place on the queue for a follow-up of the dispatch `id`
    /// that the emulator sends later: the dispatch counts as outstanding
    /// until the follow-up is queued or the reservation is dropped.
    fn reserve(&self, id: DispatchId) -> Option<Reservation<Event<P>>> {
        Some(Queue::reserve(self.queue.as_ref()?, id))
    }

    /// Queues a follow-up of the dispatch `id` for the next batch, if the
    /// emulator owns its queue.
    fn follow_up(&self, id: DispatchId, action: runtime::Action<P::Message>) -> bool {
        let Some(reservation) = self.reserve(id) else {
            return false;
        };

        reservation.send(runtime_event(action, id));
        true
    }

    /// Applies messages the way the windowed shell does, then runs the
    /// actions their tasks started against the rebuilt interface. Returns
    /// how many messages reached `update`.
    fn apply(
        &mut self,
        program: &P,
        mut messages: VecDeque<Queued<P::Message>>,
        mut actions: Vec<Started<P::Message>>,
        is_redrawing: bool,
    ) -> usize {
        let mut applied = 0;

        while !messages.is_empty() {
            let mut outputs = VecDeque::new();

            for (message, id, receipt) in messages.drain(..) {
                let task = self
                    .runtime
                    .enter(|| program.update(&mut self.state, message));

                drop(receipt);
                applied += 1;

                self.poll_task(task, id, &mut outputs, &mut actions);
            }

            messages = outputs;
        }

        if applied > 0 {
            self.resubscribe(program);

            if !is_redrawing {
                self.request_redraw(window::RedrawRequest::NextFrame);
                self.frame_owed = true;
            }
        }

        self.run_actions(program, actions, is_redrawing);

        applied
    }

    /// Polls a task with a noop waker until it ends or is first pending, as
    /// the windowed shell does, and spawns its pending rest.
    fn poll_task(
        &mut self,
        task: Task<P::Message>,
        id: DispatchId,
        outputs: &mut VecDeque<Queued<P::Message>>,
        actions: &mut Vec<Started<P::Message>>,
    ) {
        let Some(mut stream) = task::into_stream(task) else {
            return;
        };

        let mut context = Context::from_waker(futures_task::noop_waker_ref());

        loop {
            match self.runtime.enter(|| stream.poll_next_unpin(&mut context)) {
                Poll::Ready(Some(runtime::Action::Output(message))) => {
                    outputs.push_back((message, id, None));
                }
                Poll::Ready(Some(action)) => {
                    actions.push((action, id));
                }
                Poll::Ready(None) => {
                    return;
                }
                Poll::Pending => {
                    self.spawn(stream, id);
                    return;
                }
            }
        }
    }

    /// Spawns the rest of a task. Its end is queued after its final output,
    /// so a task counts as pending until that output was applied.
    fn spawn(&mut self, stream: BoxStream<runtime::Action<P::Message>>, id: DispatchId) {
        *self.tasks.entry(id).or_default() += 1;

        self.runtime.run(
            stream
                .map(move |action| runtime_event(action, id))
                .chain(stream::once(async move {
                    Event::Action(Action(Action_::TaskDone(id)))
                }))
                .boxed(),
        );
    }

    fn run_actions(&mut self, program: &P, actions: Vec<Started<P::Message>>, is_redrawing: bool) {
        let mut actions = actions.into_iter().peekable();

        while let Some((action, id)) = actions.next() {
            let runtime::Action::Widget(operation) = action else {
                self.run_action(action, id, is_redrawing);
                continue;
            };

            let mut operations = vec![operation];

            while let Some((runtime::Action::Widget(_), _)) = actions.peek() {
                if let Some((runtime::Action::Widget(operation), _)) = actions.next() {
                    operations.push(operation);
                }
            }

            self.operate(program, operations);
        }
    }

    /// Runs any action but a widget operation for a headless emulator.
    fn run_action(
        &mut self,
        action: runtime::Action<P::Message>,
        id: DispatchId,
        is_redrawing: bool,
    ) {
        match action {
            runtime::Action::Output(message) => {
                self.leftover.push((message, id, None));
            }
            runtime::Action::Widget(_operation) => {
                unreachable!("Widget operations run against the interface");
            }
            runtime::Action::Window(action) if is_redrawing => {
                let _ = self.follow_up(id, runtime::Action::Window(action));
            }
            runtime::Action::Window(action) => {
                self.window_action(action, id);
            }
            runtime::Action::Event { window, event } => {
                let _ = self.follow_up(id, runtime::Action::Event { window, event });
            }
            runtime::Action::Clipboard(action) => {
                self.serve_clipboard_action(action, id);
            }
            runtime::Action::Font(action) => {
                font_action(action);
            }
            runtime::Action::System(_)
            | runtime::Action::Image(_)
            | runtime::Action::Backend(_)
            | runtime::Action::Tick
            | runtime::Action::Exit
            | runtime::Action::Reload => {}
        }
    }

    fn operate(&mut self, program: &P, operations: Vec<Box<dyn widget::Operation>>) {
        let mut user_interface = UserInterface::build(
            program.view(&self.state, self.window),
            self.size,
            self.cache.take().expect("Take user interface cache"),
            &mut self.renderer,
        );

        for operation in operations {
            let mut operation = Some(operation);

            while let Some(mut current) = operation.take() {
                user_interface.operate(&self.renderer, &mut current);

                match current.finish() {
                    widget::operation::Outcome::None => {}
                    widget::operation::Outcome::Some(()) => {}
                    widget::operation::Outcome::Chain(next) => {
                        operation = Some(next);
                    }
                }
            }
        }

        self.cache = Some(user_interface.into_cache());

        self.request_redraw(window::RedrawRequest::NextFrame);
        self.frame_owed = true;
    }

    fn window_action(&mut self, action: runtime::window::Action, id: DispatchId) {
        use crate::runtime::window;

        match action {
            window::Action::Open(id, _settings, sender) => {
                self.window = id;

                let _ = sender.send(self.window);
            }
            window::Action::GetOldest(sender) | window::Action::GetLatest(sender) => {
                let _ = sender.send(Some(self.window));
            }
            window::Action::GetSize(id, sender) if id == self.window => {
                let _ = sender.send(self.size);
            }
            window::Action::GetMaximized(id, sender) if id == self.window => {
                let _ = sender.send(false);
            }
            window::Action::GetMinimized(id, sender) if id == self.window => {
                let _ = sender.send(None);
            }
            window::Action::GetPosition(id, sender) if id == self.window => {
                let _ = sender.send(Some(Point::ORIGIN));
            }
            window::Action::GetScaleFactor(id, sender) if id == self.window => {
                let _ = sender.send(1.0);
            }
            window::Action::GetMode(id, sender) if id == self.window => {
                let _ = sender.send(core::window::Mode::Windowed);
            }
            window::Action::Resize(target, size) if target == self.window => {
                // The window reports its new size with an event, as a real one does.
                let is_queued = self.follow_up(
                    id,
                    runtime::Action::Event {
                        window: target,
                        event: core::Event::Window(core::window::Event::Resized(size)),
                    },
                );

                if !is_queued {
                    self.size = size;
                }
            }
            _ => {
                // Ignored
            }
        }
    }

    /// Returns the current view of the [`Emulator`].
    pub fn view(&self, program: &P) -> impl Widget<P::Message, P::Theme, P::Renderer> + '_ {
        program.view(&self.state, self.window)
    }

    /// Returns the current theme of the [`Emulator`].
    pub fn theme(&self, program: &P) -> Option<P::Theme> {
        program.theme(&self.state, self.window)
    }

    /// Takes a [`window::Screenshot`] of the current state of the [`Emulator`].
    pub fn screenshot(
        &mut self,
        program: &P,
        theme: &P::Theme,
        scale_factor: f32,
    ) -> window::Screenshot {
        use core::renderer::Headless;

        let style = program.style(&self.state, theme);

        let mut user_interface = UserInterface::build(
            program.view(&self.state, self.window),
            self.size,
            self.cache.take().unwrap(),
            &mut self.renderer,
        );

        // TODO: Nested redraws!
        let _ = user_interface.update(
            &window::Headless,
            &shell::Waker::noop(),
            &[core::Event::Window(window::Event::RedrawRequested(
                Instant::now(),
            ))],
            mouse::Cursor::Unavailable,
            &mut self.renderer,
            &mut shell::Bus::new(),
        );

        user_interface.draw(
            &mut self.renderer,
            theme,
            &renderer::Style {
                text_color: style.text_color,
            },
            mouse::Cursor::Unavailable,
        );

        self.cache = Some(user_interface.into_cache());

        let physical_size = Size::new(
            (self.size.width * scale_factor).round() as u32,
            (self.size.height * scale_factor).round() as u32,
        );

        let rgba = self
            .renderer
            .screenshot(physical_size, scale_factor, style.background_color);

        window::Screenshot {
            rgba: Bytes::from(rgba),
            size: physical_size,
            scale_factor,
        }
    }

    /// Returns a reference to the state of the [`Emulator`].
    pub fn state(&self) -> &P::State {
        &self.state
    }

    /// Turns the [`Emulator`] into its internal state.
    pub fn into_state(self) -> (P::State, core::window::Id) {
        (self.state, self.window)
    }
}

/// The strategy used by an [`Emulator`] when waiting for tasks to finish.
///
/// A [`Mode`] can be used to make an [`Emulator`] wait for side effects to finish before
/// continuing execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Mode {
    /// Waits for all tasks spawned by an [`Instruction`], as well as all tasks indirectly
    /// spawned by the the results of those tasks.
    ///
    /// This is the default.
    #[default]
    Zen,
    /// Waits only for the tasks directly spawned by an [`Instruction`].
    Patient,
    /// Never waits for any tasks to finish.
    Immediate,
}

impl Mode {
    /// A list of all the available modes.
    pub const ALL: &[Self] = &[Self::Zen, Self::Patient, Self::Immediate];
}

impl fmt::Display for Mode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Zen => "Zen",
            Self::Patient => "Patient",
            Self::Immediate => "Immediate",
        })
    }
}

/// Where the runtime of an [`Emulator`] sends its events: the caller's
/// channel, or the queue of a headless emulator.
enum Outbox<T> {
    Caller(mpsc::Sender<T>),
    Owned(Arc<Queue<T>>),
}

impl<T> Clone for Outbox<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Caller(sender) => Self::Caller(sender.clone()),
            Self::Owned(queue) => Self::Owned(queue.clone()),
        }
    }
}

impl<T> Sink<T> for Outbox<T> {
    type Error = mpsc::SendError;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match self.get_mut() {
            Self::Caller(sender) => Pin::new(sender).poll_ready(cx),
            Self::Owned(queue) => queue.poll_ready(cx).map(Ok),
        }
    }

    fn start_send(self: Pin<&mut Self>, item: T) -> Result<(), Self::Error> {
        match self.get_mut() {
            Self::Caller(sender) => Pin::new(sender).start_send(item),
            Self::Owned(queue) => {
                queue.push(item);
                Ok(())
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match self.get_mut() {
            Self::Caller(sender) => Pin::new(sender).poll_flush(cx),
            Self::Owned(_) => Poll::Ready(Ok(())),
        }
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match self.get_mut() {
            Self::Caller(sender) => Pin::new(sender).poll_close(cx),
            Self::Owned(_) => Poll::Ready(Ok(())),
        }
    }
}

/// The runtime events of a headless [`Emulator`], in the order they were
/// sent, and the follow-ups it reserved.
struct Queue<T> {
    state: Mutex<QueueState<T>>,
    arrived: Condvar,
    capacity: AtomicUsize,
}

struct QueueState<T> {
    items: VecDeque<T>,
    senders: Vec<Waker>,
    reserved: HashMap<DispatchId, usize>,
}

impl<T> Queue<T> {
    fn new(capacity: usize) -> Self {
        Self {
            state: Mutex::new(QueueState {
                items: VecDeque::new(),
                senders: Vec::new(),
                reserved: HashMap::new(),
            }),
            arrived: Condvar::new(),
            capacity: AtomicUsize::new(capacity),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, QueueState<T>> {
        self.state.lock().expect("Lock emulator queue")
    }

    /// Whether a sender may queue now. A sender that may not waits until a
    /// batch is taken. The capacity is a soft bound: senders that were ready
    /// together may all queue.
    fn poll_ready(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.lock();

        if state.items.len() < self.capacity.load(Ordering::SeqCst) {
            Poll::Ready(())
        } else {
            state.senders.push(cx.waker().clone());
            Poll::Pending
        }
    }

    fn push(&self, item: T) {
        self.lock().items.push_back(item);
        self.arrived.notify_all();
    }

    fn take_all(&self) -> VecDeque<T> {
        let (items, senders) = {
            let mut state = self.lock();

            (
                std::mem::take(&mut state.items),
                std::mem::take(&mut state.senders),
            )
        };

        for sender in senders {
            sender.wake();
        }

        items
    }

    fn len(&self) -> usize {
        self.lock().items.len()
    }

    fn wait(&self, timeout: Duration) -> bool {
        let state = self.lock();

        if !state.items.is_empty() {
            return true;
        }

        let (state, _timeout) = self
            .arrived
            .wait_timeout(state, timeout)
            .expect("Wait for emulator queue");

        !state.items.is_empty()
    }

    fn reserve(queue: &Arc<Self>, id: DispatchId) -> Reservation<T> {
        *queue.lock().reserved.entry(id).or_default() += 1;

        Reservation {
            queue: queue.clone(),
            id,
            is_sent: false,
        }
    }

    fn unreserve(&self, id: DispatchId) {
        let mut state = self.lock();

        if let Some(count) = state.reserved.get_mut(&id) {
            *count -= 1;

            if *count == 0 {
                let _ = state.reserved.remove(&id);
            }
        }
    }

    fn reserved(&self) -> usize {
        self.lock().reserved.values().sum()
    }

    fn reserved_by(&self) -> Vec<(DispatchId, usize)> {
        let mut reserved: Vec<_> = self
            .lock()
            .reserved
            .iter()
            .map(|(id, count)| (*id, *count))
            .collect();

        reserved.sort_unstable();
        reserved
    }
}

/// A place on the queue of a headless [`Emulator`], reserved for a follow-up
/// of a dispatch. Until it is sent or dropped, the dispatch counts as
/// outstanding.
struct Reservation<T> {
    queue: Arc<Queue<T>>,
    id: DispatchId,
    is_sent: bool,
}

impl<T> Reservation<T> {
    /// Queues the follow-up, then gives the reservation back, so the
    /// dispatch is never seen settled before its follow-up is queued.
    fn send(mut self, item: T) {
        self.queue.push(item);
        self.is_sent = true;
        self.queue.unreserve(self.id);
    }
}

impl<T> Drop for Reservation<T> {
    fn drop(&mut self) {
        if !self.is_sent {
            self.queue.unreserve(self.id);
        }
    }
}

fn font_action(action: runtime::font::Action) {
    use crate::runtime::font;

    match action {
        font::Action::Load { bytes, channel } => {
            let result = load_font(bytes);
            let _ = channel.send(result);
        }
        _ => {
            // TODO
            dbg!(action);
        }
    }
}

fn load_font(font: Cow<'static, [u8]>) -> Result<(), font::Error> {
    crate::renderer::graphics::text::font_system()
        .write()
        .expect("Write to font system")
        .load_font(font);

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reservation_holds_its_dispatch_until_its_follow_up_is_queued() {
        let queue = Arc::new(Queue::new(QUEUE_CAPACITY));

        let reservation = Queue::reserve(&queue, 7);
        assert_eq!(queue.reserved_by(), [(7, 1)]);
        assert_eq!(queue.len(), 0);

        reservation.send("follow-up");
        assert_eq!(queue.reserved(), 0);
        assert_eq!(queue.take_all(), ["follow-up"]);
    }

    #[test]
    fn a_dropped_reservation_gives_its_dispatch_back() {
        let queue: Arc<Queue<&str>> = Arc::new(Queue::new(QUEUE_CAPACITY));

        let reservation = Queue::reserve(&queue, 7);
        let moved = std::thread::spawn(move || drop(reservation));
        moved
            .join()
            .expect("Drop the reservation on another thread");

        assert_eq!(queue.reserved(), 0);
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn a_batch_takes_only_what_was_queued_when_it_starts() {
        let queue = Queue::new(QUEUE_CAPACITY);

        queue.push(1);
        queue.push(2);

        let batch = queue.take_all();
        queue.push(3);

        assert_eq!(batch, [1, 2]);
        assert_eq!(queue.take_all(), [3]);
    }
}
